//! Dip arbitrage on Polymarket's short-duration crypto UP/DOWN markets.
//!
//! # The trade
//!
//! Every 5 or 15 minutes Polymarket opens a round on "will BTC close above the
//! price it opened at?". Two outcome tokens, UP and DOWN; exactly one settles
//! to \$1. So *any* pair of UP+DOWN bought for a combined total under \$1 is a
//! settlement-guaranteed profit, identical in kind to the binary arb in
//! [`crate::prediction`] - the difference is how you get filled at that total.
//!
//! You rarely see UP+DOWN < \$1 on the touch simultaneously. What you do see,
//! in a market this short and this thin, is a **panic leg**: an emotional
//! seller dumps one side and its ask collapses 15% in a couple of seconds. So
//! the position is built in two legs:
//!
//!   * **Leg 1** - buy the side that just cratered (the "dip"), at its
//!     temporarily-cheap ask.
//!   * **Leg 2** - wait for the *other* side to be cheap enough that
//!     `leg1 + leg2 <= sum_target` (default 0.92, i.e. >=8% locked), then buy it
//!     and hold a hedged set.
//!
//! Once both legs are held, the set is merged on-chain back into \$1 of
//! collateral - the profit is realized immediately rather than waiting for the
//! round to resolve.
//!
//! # Why the sliding window is the whole strategy
//!
//! The dip threshold is measured over a **3-second window**, not since the
//! round opened. That distinction is the edge:
//!
//!   * -15% in 3 seconds is a liquidity event; the price usually snaps back.
//!   * -15% over 5 minutes is the market correctly repricing because the
//!     underlying moved. Buying that is not arbitrage, it's catching a falling
//!     knife - and the hedge leg will only get more expensive.
//!
//! A poll-based feed cannot see the former, which is why this strategy is
//! driven off [`crate::exchanges::polymarket_ws`] rather than REST.
//!
//! # The risk being managed
//!
//! Between leg 1 and leg 2 the position is **naked directional**. If the
//! hedge never gets cheap enough, [`DipArbConfig::leg2_timeout_seconds`]
//! expires the round and the runner exits leg 1 at market rather than riding an
//! unhedged bet into resolution. That exit is a real, expected loss - it is the
//! cost of the strategy, and it is why the detector is deliberately strict
//! about what counts as a dip.
//!
//! The engine here is pure and clock-injected; the runner
//! ([`spawn_dip_arb`]) wires it to the live feed. Paper by default: execution
//! needs the operator credential set, `POLYMARKET_LIVE_ENABLED`, **and**
//! `POLYMARKET_DIPARB_LIVE_ENABLED`.

use std::collections::HashMap;
use std::time::Duration;

use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use serde::{Deserialize, Serialize};
use tokio::sync::watch;
use tracing::{info, warn};

use crate::database::PgClient;
use crate::exchanges::polymarket_data::{PolymarketDataApi, Underlying, UpDownMarket};
use crate::exchanges::polymarket_ws::{LiveEvent, LiveFeed, Subscription};
use crate::polymarket_risk::{RiskConfig, RiskManager};

/// Which side of an UP/DOWN market.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "UPPERCASE")]
pub enum DipSide {
    Up,
    Down,
}

impl DipSide {
    pub fn opposite(self) -> Self {
        match self {
            DipSide::Up => DipSide::Down,
            DipSide::Down => DipSide::Up,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            DipSide::Up => "UP",
            DipSide::Down => "DOWN",
        }
    }
}

/// What triggered a leg-1 entry.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SignalSource {
    /// This side collapsed within the sliding window - buy it.
    Dip,
    /// The *other* side spiked within the window - buy this one, expecting
    /// mean reversion.
    Surge,
    /// The underlying's distance from the price-to-beat implies a win
    /// probability well above what this side costs.
    Mispricing,
}

impl SignalSource {
    pub fn as_str(self) -> &'static str {
        match self {
            SignalSource::Dip => "dip",
            SignalSource::Surge => "surge",
            SignalSource::Mispricing => "mispricing",
        }
    }
}

/// Detector thresholds. Defaults mirror the reference bot's tuned values.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct DipArbConfig {
    /// Shares per leg. Both legs must match exactly or the hedge is unbalanced.
    pub shares: Decimal,
    /// Maximum combined cost of both legs. 0.92 => >=8% gross on the set.
    pub sum_target: Decimal,
    /// Fractional drop within the sliding window that counts as a dip.
    pub dip_threshold: Decimal,
    /// Fractional rise within the window that counts as a surge.
    pub surge_threshold: Decimal,
    pub enable_surge: bool,
    /// Whether to also enter on a win-probability/price divergence.
    pub enable_mispricing: bool,
    /// Length of the instantaneous-move window. The core parameter: widen it
    /// and you stop trading liquidity events and start trading trends.
    pub sliding_window_ms: i64,
    /// Only take leg 1 within this many minutes of a round opening - later in
    /// a round the hedge has less time to come to us.
    pub window_minutes: i64,
    /// Price padding on the limit order, as a fraction.
    pub max_slippage: Decimal,
    /// Abandon (and exit) an unhedged leg 1 after this long.
    pub leg2_timeout_seconds: i64,
    /// Minimum gap between executions.
    pub execution_cooldown_ms: i64,
    /// Merge the completed set back to collateral instead of holding it to
    /// resolution.
    pub auto_merge: bool,
    /// Rotate to the next round's market when one ends.
    pub auto_rotate: bool,
    /// Underlyings to trade.
    pub underlyings: Vec<String>,
    /// Preferred round length in minutes (5 or 15).
    pub duration_minutes: u32,
    /// Refuse any leg whose notional is below this - Polymarket rejects orders
    /// under \$1, so a position under this bound could not be exited.
    pub min_trade_value_usd: Decimal,
}

impl Default for DipArbConfig {
    fn default() -> Self {
        Self {
            shares: dec!(20),
            sum_target: dec!(0.92),
            dip_threshold: dec!(0.15),
            surge_threshold: dec!(0.15),
            enable_surge: true,
            enable_mispricing: true,
            sliding_window_ms: 3_000,
            window_minutes: 2,
            max_slippage: dec!(0.02),
            leg2_timeout_seconds: 180,
            execution_cooldown_ms: 3_000,
            auto_merge: true,
            auto_rotate: true,
            underlyings: vec!["BTC".into(), "ETH".into(), "SOL".into()],
            duration_minutes: 15,
            min_trade_value_usd: dec!(1.5),
        }
    }
}

impl DipArbConfig {
    pub fn from_env() -> Self {
        let base = Self::default();
        let dec_env = |key: &str, fallback: Decimal| -> Decimal {
            std::env::var(key)
                .ok()
                .and_then(|v| v.parse::<Decimal>().ok())
                .unwrap_or(fallback)
        };
        let i64_env = |key: &str, fallback: i64| -> i64 {
            std::env::var(key)
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(fallback)
        };
        let bool_env = |key: &str, fallback: bool| -> bool {
            std::env::var(key)
                .ok()
                .map(|v| matches!(v.trim().to_ascii_lowercase().as_str(), "1" | "true" | "yes"))
                .unwrap_or(fallback)
        };
        Self {
            shares: dec_env("POLYMARKET_DIPARB_SHARES", base.shares),
            sum_target: dec_env("POLYMARKET_DIPARB_SUM_TARGET", base.sum_target),
            dip_threshold: dec_env("POLYMARKET_DIPARB_DIP_THRESHOLD", base.dip_threshold),
            surge_threshold: dec_env("POLYMARKET_DIPARB_SURGE_THRESHOLD", base.surge_threshold),
            enable_surge: bool_env("POLYMARKET_DIPARB_ENABLE_SURGE", base.enable_surge),
            enable_mispricing: bool_env(
                "POLYMARKET_DIPARB_ENABLE_MISPRICING",
                base.enable_mispricing,
            ),
            sliding_window_ms: i64_env("POLYMARKET_DIPARB_WINDOW_MS", base.sliding_window_ms),
            window_minutes: i64_env("POLYMARKET_DIPARB_ENTRY_MINUTES", base.window_minutes),
            max_slippage: dec_env("POLYMARKET_DIPARB_MAX_SLIPPAGE", base.max_slippage),
            leg2_timeout_seconds: i64_env(
                "POLYMARKET_DIPARB_LEG2_TIMEOUT_SECS",
                base.leg2_timeout_seconds,
            ),
            auto_merge: bool_env("POLYMARKET_DIPARB_AUTO_MERGE", base.auto_merge),
            auto_rotate: bool_env("POLYMARKET_DIPARB_AUTO_ROTATE", base.auto_rotate),
            underlyings: std::env::var("POLYMARKET_DIPARB_UNDERLYINGS")
                .ok()
                .map(|v| {
                    v.split(',')
                        .map(|s| s.trim().to_ascii_uppercase())
                        .filter(|s| !s.is_empty())
                        .collect()
                })
                .unwrap_or(base.underlyings),
            duration_minutes: std::env::var("POLYMARKET_DIPARB_DURATION_MINUTES")
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(base.duration_minutes),
            min_trade_value_usd: dec_env(
                "POLYMARKET_DIPARB_MIN_TRADE_USD",
                base.min_trade_value_usd,
            ),
            ..base
        }
    }
}

/// A filled leg-1 position.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FilledLeg {
    pub side: DipSide,
    pub token_id: String,
    pub price: Decimal,
    pub shares: Decimal,
    pub filled_at_ms: i64,
}

/// Where a round is in its lifecycle.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RoundPhase {
    /// No position yet; hunting for a leg-1 entry.
    Waiting,
    /// Leg 1 held, unhedged - the only phase with directional risk.
    Leg1Filled,
    /// Both legs held (or merged). Done.
    Completed,
    /// Leg 2 never came; leg 1 was (or must be) exited at a loss.
    Expired,
}

/// Live state of one trading round.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RoundState {
    pub round_id: String,
    pub phase: RoundPhase,
    /// Chainlink print the round settles against.
    pub price_to_beat: Decimal,
    pub open_up: Decimal,
    pub open_down: Decimal,
    pub started_ms: i64,
    pub ends_ms: i64,
    pub leg1: Option<FilledLeg>,
}

impl RoundState {
    pub fn new(
        round_id: String,
        price_to_beat: Decimal,
        open_up: Decimal,
        open_down: Decimal,
        started_ms: i64,
        duration_minutes: u32,
    ) -> Self {
        Self {
            round_id,
            phase: RoundPhase::Waiting,
            price_to_beat,
            open_up,
            open_down,
            started_ms,
            ends_ms: started_ms + i64::from(duration_minutes) * 60_000,
            leg1: None,
        }
    }
}

/// A leg-1 entry the detector wants to take.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Leg1Signal {
    pub round_id: String,
    pub side: DipSide,
    pub token_id: String,
    /// Current best ask on the side we're buying.
    pub current_price: Decimal,
    /// The window-ago price the move is measured against.
    pub reference_price: Decimal,
    /// Fractional move that triggered the signal.
    pub move_pct: Decimal,
    /// Limit price after slippage padding.
    pub target_price: Decimal,
    pub shares: Decimal,
    /// Best ask on the hedge side right now - leg 2's likely cost.
    pub opposite_ask: Decimal,
    /// `target_price + opposite_ask` if we had to hedge immediately.
    pub estimated_total_cost: Decimal,
    pub source: SignalSource,
}

/// The hedge that completes a set.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Leg2Signal {
    pub round_id: String,
    pub side: DipSide,
    pub token_id: String,
    pub current_price: Decimal,
    pub target_price: Decimal,
    /// Combined cost of both legs - must be <= `sum_target`.
    pub total_cost: Decimal,
    pub expected_profit_rate: Decimal,
    /// Always equals leg 1's fill size; a mismatch is an unhedged remainder.
    pub shares: Decimal,
}

/// What the detector wants to do this tick.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "signal", rename_all = "snake_case")]
pub enum DipArbSignal {
    Leg1(Leg1Signal),
    Leg2(Leg2Signal),
    /// Leg 2 never arrived - dump leg 1 at market rather than hold an
    /// unhedged bet into resolution.
    ExitLeg1 {
        round_id: String,
        leg: FilledLeg,
    },
}

/// Profit rate on a completed set: \$1 payout against `total_cost` paid.
/// Zero when the set costs \$1 or more (no edge to book).
pub fn set_profit_rate(total_cost: Decimal) -> Decimal {
    if total_cost <= Decimal::ZERO || total_cost >= Decimal::ONE {
        return Decimal::ZERO;
    }
    (Decimal::ONE - total_cost) / total_cost
}

/// Rough probability that UP wins, from how far the underlying sits above the
/// price-to-beat.
///
/// This is a *heuristic*, not a model: it maps the relative distance onto a
/// bounded ramp. It is only ever used to spot gross divergence (a side priced
/// at 0.30 when the underlying says ~0.70), never to price a trade - which is
/// why `enable_mispricing` is separable and the threshold reuses the same
/// large `dip_threshold`.
pub fn estimate_up_win_rate(current_price: Decimal, price_to_beat: Decimal) -> Decimal {
    if price_to_beat <= Decimal::ZERO {
        return dec!(0.5);
    }
    let relative = (current_price - price_to_beat) / price_to_beat;
    // +/-1% from the strike saturates the estimate at 0.95/0.05 - over a 15
    // minute round that is roughly where the outcome stops being in doubt.
    let scaled = dec!(0.5) + relative * dec!(45);
    scaled.clamp(dec!(0.05), dec!(0.95))
}

/// How underpriced a token is against its estimated win rate, as a fraction of
/// that win rate. Zero when the token is at or above fair value.
pub fn detect_mispricing(token_price: Decimal, estimated_win_rate: Decimal) -> Decimal {
    if estimated_win_rate <= Decimal::ZERO || token_price <= Decimal::ZERO {
        return Decimal::ZERO;
    }
    ((estimated_win_rate - token_price) / estimated_win_rate).max(Decimal::ZERO)
}

/// Bounded ring of recent top-of-book prints, used to answer "what was the ask
/// N milliseconds ago?".
#[derive(Debug, Clone, Default)]
pub struct PriceHistory {
    samples: Vec<PriceSample>,
    capacity: usize,
}

#[derive(Debug, Clone, Copy)]
struct PriceSample {
    timestamp_ms: i64,
    up_ask: Decimal,
    down_ask: Decimal,
}

impl PriceHistory {
    pub fn new() -> Self {
        Self {
            samples: Vec::new(),
            // ~10 updates/sec on an active market; 200 covers a 20s lookback,
            // far more than the 3s window needs.
            capacity: 200,
        }
    }

    pub fn record(&mut self, timestamp_ms: i64, up_ask: Decimal, down_ask: Decimal) {
        self.samples.push(PriceSample {
            timestamp_ms,
            up_ask,
            down_ask,
        });
        if self.samples.len() > self.capacity {
            let excess = self.samples.len() - self.capacity;
            self.samples.drain(0..excess);
        }
    }

    /// Clear between rounds - a move measured across a round boundary is
    /// meaningless (each round reprices from scratch).
    pub fn clear(&mut self) {
        self.samples.clear();
    }

    pub fn len(&self) -> usize {
        self.samples.len()
    }

    pub fn is_empty(&self) -> bool {
        self.samples.is_empty()
    }

    /// The most recent sample at least `window_ms` old - the baseline the
    /// instantaneous move is measured against.
    ///
    /// Returns `None` when history doesn't span the window yet. That matters:
    /// treating "no baseline" as "no move" would be fine, but treating the
    /// oldest available sample as the baseline would manufacture a 15% drop
    /// out of a 200ms window right after a reconnect.
    pub fn price_at(&self, side: DipSide, now_ms: i64, window_ms: i64) -> Option<Decimal> {
        let cutoff = now_ms - window_ms;
        let sample = self
            .samples
            .iter()
            .rev()
            .find(|sample| sample.timestamp_ms <= cutoff)?;
        Some(match side {
            DipSide::Up => sample.up_ask,
            DipSide::Down => sample.down_ask,
        })
    }
}

/// Top of book for both sides of an UP/DOWN market.
#[derive(Debug, Clone, Copy)]
pub struct BookTouch {
    pub up_ask: Decimal,
    pub down_ask: Decimal,
}

/// The pure detector. Holds config + per-round state; every decision is a
/// function of (config, round, history, touch, now).
#[derive(Debug, Clone)]
pub struct DipArbEngine {
    pub config: DipArbConfig,
    pub history: PriceHistory,
    pub round: Option<RoundState>,
    /// Underlying's latest Chainlink print, for the mispricing pattern.
    pub underlying_price: Decimal,
    last_signal_ms: i64,
}

impl DipArbEngine {
    pub fn new(config: DipArbConfig) -> Self {
        Self {
            config,
            history: PriceHistory::new(),
            round: None,
            underlying_price: Decimal::ZERO,
            last_signal_ms: 0,
        }
    }

    /// Open a new round. Clears price history so no cross-round move can fire.
    pub fn start_round(
        &mut self,
        round_id: String,
        price_to_beat: Decimal,
        touch: BookTouch,
        now_ms: i64,
        duration_minutes: u32,
    ) {
        self.history.clear();
        self.round = Some(RoundState::new(
            round_id,
            price_to_beat,
            touch.up_ask,
            touch.down_ask,
            now_ms,
            duration_minutes,
        ));
    }

    /// Feed a book update and get back whatever the detector wants to do.
    pub fn on_book(&mut self, touch: BookTouch, now_ms: i64) -> Option<DipArbSignal> {
        self.history.record(now_ms, touch.up_ask, touch.down_ask);

        // Cooldown applies to *acting*, not to recording - history must stay
        // continuous or the window baseline develops holes.
        if now_ms - self.last_signal_ms < self.config.execution_cooldown_ms {
            return None;
        }

        let phase = self.round.as_ref()?.phase;
        let signal = match phase {
            RoundPhase::Waiting => self.detect_leg1(touch, now_ms).map(DipArbSignal::Leg1),
            RoundPhase::Leg1Filled => self.detect_leg2_or_timeout(touch, now_ms),
            RoundPhase::Completed | RoundPhase::Expired => None,
        };
        if signal.is_some() {
            self.last_signal_ms = now_ms;
        }
        signal
    }

    /// Leg-1 patterns, in priority order: instantaneous dip, then surge on the
    /// other side, then win-rate divergence.
    fn detect_leg1(&self, touch: BookTouch, now_ms: i64) -> Option<Leg1Signal> {
        let round = self.round.as_ref()?;

        // Entry window: late in a round the hedge has less time to come to us.
        if now_ms - round.started_ms > self.config.window_minutes * 60_000 {
            return None;
        }
        // A side quoted at or above $1 is untradeable (and would imply a
        // non-positive edge on the set by itself).
        if !is_tradeable(touch.up_ask) || !is_tradeable(touch.down_ask) {
            return None;
        }

        let up_ago = self
            .history
            .price_at(DipSide::Up, now_ms, self.config.sliding_window_ms);
        let down_ago = self
            .history
            .price_at(DipSide::Down, now_ms, self.config.sliding_window_ms);

        // Pattern 1 - instantaneous dip: buy the side that just collapsed.
        for (side, current, ago) in [
            (DipSide::Up, touch.up_ask, up_ago),
            (DipSide::Down, touch.down_ask, down_ago),
        ] {
            if let Some(reference) = ago.filter(|r| *r > Decimal::ZERO) {
                let drop = (reference - current) / reference;
                if drop >= self.config.dip_threshold {
                    return self.build_leg1(side, touch, SignalSource::Dip, drop, reference);
                }
            }
        }

        // Pattern 2 - surge on the other side: buy this one, expecting the
        // spike to revert. The reference price is *this* side's window-ago
        // price, so the recorded move stays comparable across sources.
        if self.config.enable_surge {
            for (spiked, buy_side, spiked_current, spiked_ago, buy_ago) in [
                (DipSide::Up, DipSide::Down, touch.up_ask, up_ago, down_ago),
                (DipSide::Down, DipSide::Up, touch.down_ask, down_ago, up_ago),
            ] {
                let _ = spiked;
                if let Some(reference) = spiked_ago.filter(|r| *r > Decimal::ZERO) {
                    let rise = (spiked_current - reference) / reference;
                    if rise >= self.config.surge_threshold {
                        let buy_reference = buy_ago.unwrap_or(match buy_side {
                            DipSide::Up => round.open_up,
                            DipSide::Down => round.open_down,
                        });
                        return self.build_leg1(
                            buy_side,
                            touch,
                            SignalSource::Surge,
                            rise,
                            buy_reference,
                        );
                    }
                }
            }
        }

        // Pattern 3 - win-rate divergence against the underlying.
        if self.config.enable_mispricing
            && round.price_to_beat > Decimal::ZERO
            && self.underlying_price > Decimal::ZERO
        {
            let up_win = estimate_up_win_rate(self.underlying_price, round.price_to_beat);
            for (side, price, win_rate) in [
                (DipSide::Up, touch.up_ask, up_win),
                (DipSide::Down, touch.down_ask, Decimal::ONE - up_win),
            ] {
                let mispricing = detect_mispricing(price, win_rate);
                if mispricing >= self.config.dip_threshold {
                    return self.build_leg1(
                        side,
                        touch,
                        SignalSource::Mispricing,
                        mispricing,
                        win_rate,
                    );
                }
            }
        }

        None
    }

    fn build_leg1(
        &self,
        side: DipSide,
        touch: BookTouch,
        source: SignalSource,
        move_pct: Decimal,
        reference_price: Decimal,
    ) -> Option<Leg1Signal> {
        let round = self.round.as_ref()?;
        let (current_price, opposite_ask) = match side {
            DipSide::Up => (touch.up_ask, touch.down_ask),
            DipSide::Down => (touch.down_ask, touch.up_ask),
        };
        if !is_tradeable(current_price) {
            return None;
        }
        let target_price = current_price * (Decimal::ONE + self.config.max_slippage);
        // Refuse a leg we could not exit: Polymarket rejects orders under $1,
        // so a sub-minimum position is a position we'd be stuck with.
        if target_price * self.config.shares < self.config.min_trade_value_usd {
            return None;
        }
        Some(Leg1Signal {
            round_id: round.round_id.clone(),
            side,
            token_id: String::new(), // filled in by the runner, which knows the market
            current_price,
            reference_price,
            move_pct,
            target_price,
            shares: self.config.shares,
            opposite_ask,
            estimated_total_cost: target_price + opposite_ask,
            source,
        })
    }

    /// Either the hedge is now cheap enough, or leg 1 has been naked too long.
    fn detect_leg2_or_timeout(&self, touch: BookTouch, now_ms: i64) -> Option<DipArbSignal> {
        let round = self.round.as_ref()?;
        let leg1 = round.leg1.as_ref()?;

        // Timeout check first: an expired round must exit even if the hedge
        // happens to look attractive this tick, because "attractive" here
        // means we've been holding directional risk for minutes.
        let held_ms = now_ms - leg1.filled_at_ms;
        if held_ms > self.config.leg2_timeout_seconds * 1000 {
            return Some(DipArbSignal::ExitLeg1 {
                round_id: round.round_id.clone(),
                leg: leg1.clone(),
            });
        }

        let hedge_side = leg1.side.opposite();
        let current_price = match hedge_side {
            DipSide::Up => touch.up_ask,
            DipSide::Down => touch.down_ask,
        };
        if !is_tradeable(current_price) {
            return None;
        }
        let target_price = current_price * (Decimal::ONE + self.config.max_slippage);
        let total_cost = leg1.price + target_price;
        if total_cost > self.config.sum_target {
            return None;
        }
        Some(DipArbSignal::Leg2(Leg2Signal {
            round_id: round.round_id.clone(),
            side: hedge_side,
            token_id: String::new(),
            current_price,
            target_price,
            total_cost,
            expected_profit_rate: set_profit_rate(total_cost),
            // Must match leg 1 exactly: any difference is an unhedged tail.
            shares: leg1.shares,
        }))
    }

    /// Record a leg-1 fill and move the round into its risky phase.
    pub fn on_leg1_filled(&mut self, leg: FilledLeg) {
        if let Some(round) = self.round.as_mut() {
            round.leg1 = Some(leg);
            round.phase = RoundPhase::Leg1Filled;
        }
    }

    /// Record a leg-2 fill; the set is complete.
    pub fn on_leg2_filled(&mut self) {
        if let Some(round) = self.round.as_mut() {
            round.phase = RoundPhase::Completed;
        }
    }

    /// Mark the round expired after an exit.
    pub fn on_expired(&mut self) {
        if let Some(round) = self.round.as_mut() {
            round.phase = RoundPhase::Expired;
        }
    }
}

/// A price at or above \$1 offers no edge and is usually a stale/empty book.
fn is_tradeable(price: Decimal) -> bool {
    price > Decimal::ZERO && price < Decimal::ONE
}

/// Rolling counters for the API/dashboard.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct DipArbStats {
    pub rounds_monitored: u64,
    pub signals_detected: u64,
    pub leg1_filled: u64,
    pub leg2_filled: u64,
    pub rounds_expired: u64,
    pub merges: u64,
    pub realized_profit_usd: Decimal,
}

/// Background dip-arb runner.
///
/// Opt-in via `POLYMARKET_DIPARB_ENABLED`. Detection-only unless the operator
/// credential set is present **and** both `POLYMARKET_LIVE_ENABLED` and
/// `POLYMARKET_DIPARB_LIVE_ENABLED` are set - the extra per-strategy switch
/// exists so enabling live arb execution doesn't silently enable this, which
/// carries directional risk the pure arb path does not.
pub fn spawn_dip_arb(pg: PgClient, mut shutdown: watch::Receiver<bool>) {
    if !env_flag("POLYMARKET_DIPARB_ENABLED") {
        info!("polymarket dip-arb disabled (POLYMARKET_DIPARB_ENABLED)");
        return;
    }
    let config = DipArbConfig::from_env();
    let live = crate::exchanges::polymarket_exec::PolymarketLiveConfig::from_env()
        .filter(|cfg| cfg.live_enabled && env_flag("POLYMARKET_DIPARB_LIVE_ENABLED"));

    tokio::spawn(async move {
        let data = PolymarketDataApi::new();
        // Only for its configured CLOB base URL, which POLYMARKET_CLOB_BASE may
        // point at a staging venue.
        let exchange = crate::exchanges::PolymarketExchange::new();
        let feed = LiveFeed::connect();
        let mut risk = RiskManager::new(RiskConfig::from_env(), now_ms());
        let mut engine = DipArbEngine::new(config.clone());
        let mut stats = DipArbStats::default();
        let mut market: Option<UpDownMarket> = None;
        let mut events = feed.events();
        let mut touch = BookTouch {
            up_ask: Decimal::ONE,
            down_ask: Decimal::ONE,
        };
        let mut chainlink: HashMap<String, Decimal> = HashMap::new();

        info!(
            live = live.is_some(),
            sliding_window_ms = config.sliding_window_ms,
            sum_target = %config.sum_target,
            "polymarket dip-arb started{}",
            if live.is_some() { " (LIVE)" } else { " (paper - no orders placed)" }
        );

        // Rotate markets on a timer; trade off the push feed in between.
        let mut rotate = tokio::time::interval(Duration::from_secs(30));
        rotate.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

        loop {
            tokio::select! {
                changed = shutdown.changed() => {
                    if changed.is_err() || *shutdown.borrow() {
                        feed.shutdown();
                        info!("polymarket dip-arb shutting down");
                        return;
                    }
                }
                _ = rotate.tick() => {
                    let needs_market = match (&market, &engine.round) {
                        (None, _) => true,
                        // Only rotate between rounds - never out from under an
                        // unhedged leg 1.
                        (Some(m), Some(round)) => {
                            config.auto_rotate
                                && now_ms() >= m.end_time_ms
                                && !matches!(round.phase, RoundPhase::Leg1Filled)
                        }
                        (Some(m), None) => now_ms() >= m.end_time_ms,
                    };
                    if needs_market {
                        match pick_market(&data, &config).await {
                            Ok(Some(next)) => {
                                info!(slug = %next.slug, "dip-arb tracking market");
                                feed.subscribe(Subscription::agg_orderbook(&[
                                    next.up_token_id.clone(),
                                    next.down_token_id.clone(),
                                ]));
                                feed.subscribe(Subscription::chainlink_price(
                                    next.underlying.chainlink_symbol(),
                                ));
                                let price_to_beat = chainlink
                                    .get(next.underlying.chainlink_symbol())
                                    .copied()
                                    .unwrap_or(Decimal::ZERO);
                                engine.start_round(
                                    format!("{}-{}", next.slug, now_ms()),
                                    price_to_beat,
                                    touch,
                                    now_ms(),
                                    next.duration_minutes,
                                );
                                stats.rounds_monitored += 1;
                                market = Some(next);
                            }
                            Ok(None) => warn!("dip-arb: no matching UP/DOWN market open"),
                            Err(error) => warn!(?error, "dip-arb: market discovery failed"),
                        }
                    }
                }
                event = events.recv() => {
                    let Ok(event) = event else { continue };
                    let Some(active) = market.as_ref() else { continue };
                    match event {
                        LiveEvent::Price { symbol, value, .. } => {
                            chainlink.insert(symbol, value);
                            if let Some(price) = chainlink
                                .get(active.underlying.chainlink_symbol())
                                .copied()
                            {
                                engine.underlying_price = price;
                            }
                            continue;
                        }
                        LiveEvent::Book { token_id, book } => {
                            let ask = book.asks.first().map(|level| level.0);
                            let Some(ask) = ask else { continue };
                            if token_id == active.up_token_id {
                                touch.up_ask = ask;
                            } else if token_id == active.down_token_id {
                                touch.down_ask = ask;
                            } else {
                                continue;
                            }
                        }
                        LiveEvent::Trade(_) => continue,
                    }

                    let now = now_ms();
                    let Some(signal) = engine.on_book(touch, now) else { continue };
                    stats.signals_detected += 1;
                    handle_signal(
                        &pg, exchange.clob_base(), &live, active, &config, &mut engine,
                        &mut risk, &mut stats, signal, now,
                    )
                    .await;
                }
            }
        }
    });
}

/// Act on one detector signal: gate it on risk, execute (or paper-log), and
/// advance the round's phase.
#[allow(clippy::too_many_arguments)]
async fn handle_signal(
    pg: &PgClient,
    clob_base: &str,
    live: &Option<crate::exchanges::polymarket_exec::PolymarketLiveConfig>,
    market: &UpDownMarket,
    config: &DipArbConfig,
    engine: &mut DipArbEngine,
    risk: &mut RiskManager,
    stats: &mut DipArbStats,
    signal: DipArbSignal,
    now_ms: i64,
) {
    use crate::exchanges::polymarket_exec::submit_clob_order;
    use crate::exchanges::polymarket_sign::ClobSide;

    let token_for = |side: DipSide| match side {
        DipSide::Up => market.up_token_id.clone(),
        DipSide::Down => market.down_token_id.clone(),
    };

    match signal {
        DipArbSignal::Leg1(mut leg1) => {
            // Only leg 1 opens new risk, so it is the only leg the risk gate
            // may block - blocking leg 2 would strand an unhedged position.
            let gate = risk.can_trade(now_ms);
            if !gate.is_allowed() {
                warn!(gate = gate.label(), "dip-arb: leg1 blocked by risk gate");
                return;
            }
            leg1.token_id = token_for(leg1.side);
            let notional = leg1.target_price * leg1.shares;
            if let Err(error) = pg
                .record_dip_arb_event(
                    "leg1_signal",
                    market,
                    &serde_json::json!(&leg1),
                    live.is_none(),
                )
                .await
            {
                warn!(?error, "dip-arb: failed to record leg1 signal");
            }
            info!(
                side = leg1.side.as_str(),
                source = leg1.source.as_str(),
                price = %leg1.current_price,
                move_pct = %(leg1.move_pct * dec!(100)).round_dp(1),
                "dip-arb leg1 signal"
            );

            let Some(cfg) = live else { return }; // paper: detection only
            match submit_clob_order(
                clob_base,
                cfg,
                &leg1.token_id,
                ClobSide::Buy,
                leg1.target_price,
                leg1.shares,
                market.neg_risk,
                "FOK",
            )
            .await
            {
                Ok(fill) if fill.matched => {
                    stats.leg1_filled += 1;
                    risk.add_exposure(notional);
                    engine.on_leg1_filled(FilledLeg {
                        side: leg1.side,
                        token_id: leg1.token_id.clone(),
                        price: leg1.target_price,
                        shares: leg1.shares,
                        filled_at_ms: now_ms,
                    });
                }
                // A killed FOK left us flat - stay in Waiting and keep hunting.
                Ok(_) => info!("dip-arb: leg1 FOK unfilled, staying flat"),
                Err(error) => warn!(?error, "dip-arb: leg1 order failed"),
            }
        }

        DipArbSignal::Leg2(mut leg2) => {
            leg2.token_id = token_for(leg2.side);
            info!(
                side = leg2.side.as_str(),
                total_cost = %leg2.total_cost,
                profit_rate = %(leg2.expected_profit_rate * dec!(100)).round_dp(2),
                "dip-arb leg2 signal"
            );
            if let Err(error) = pg
                .record_dip_arb_event(
                    "leg2_signal",
                    market,
                    &serde_json::json!(&leg2),
                    live.is_none(),
                )
                .await
            {
                warn!(?error, "dip-arb: failed to record leg2 signal");
            }

            let Some(cfg) = live else { return };
            match submit_clob_order(
                clob_base,
                cfg,
                &leg2.token_id,
                ClobSide::Buy,
                leg2.target_price,
                leg2.shares,
                market.neg_risk,
                "FOK",
            )
            .await
            {
                Ok(fill) if fill.matched => {
                    stats.leg2_filled += 1;
                    let profit = (Decimal::ONE - leg2.total_cost) * leg2.shares;
                    risk.record_trade(profit);
                    risk.release_exposure(leg2.total_cost * leg2.shares);
                    stats.realized_profit_usd += profit;
                    engine.on_leg2_filled();

                    // Merge the completed set straight back to collateral -
                    // the whole point is not to wait for resolution.
                    if config.auto_merge {
                        let onchain = crate::exchanges::polymarket_onchain::PolymarketOnchain::new(
                            cfg.clone(),
                        );
                        match onchain
                            .merge_paired(
                                &market.condition_id,
                                &market.up_token_id,
                                &market.down_token_id,
                                dec!(0.01),
                            )
                            .await
                        {
                            Ok(Some((hash, shares))) => {
                                stats.merges += 1;
                                info!(%hash, %shares, "dip-arb: merged set back to USDC");
                            }
                            Ok(None) => {}
                            Err(error) => warn!(?error, "dip-arb: merge failed"),
                        }
                    }
                }
                Ok(_) => info!("dip-arb: leg2 FOK unfilled - still unhedged, will retry"),
                Err(error) => warn!(?error, "dip-arb: leg2 order failed"),
            }
        }

        DipArbSignal::ExitLeg1 { leg, .. } => {
            warn!(
                side = leg.side.as_str(),
                held_secs = (now_ms - leg.filled_at_ms) / 1000,
                "dip-arb: leg2 timed out - exiting unhedged leg1"
            );
            stats.rounds_expired += 1;
            if let Err(error) = pg
                .record_dip_arb_event(
                    "leg1_exit",
                    market,
                    &serde_json::json!(&leg),
                    live.is_none(),
                )
                .await
            {
                warn!(?error, "dip-arb: failed to record leg1 exit");
            }
            if let Some(cfg) = live {
                // Sell into the bid with slippage room - getting flat matters
                // more than the last basis point here.
                let exit_price = (leg.price * (Decimal::ONE - config.max_slippage)).max(dec!(0.01));
                match submit_clob_order(
                    clob_base,
                    cfg,
                    &leg.token_id,
                    ClobSide::Sell,
                    exit_price,
                    leg.shares,
                    market.neg_risk,
                    "FOK",
                )
                .await
                {
                    Ok(fill) if fill.matched => {
                        let loss = (exit_price - leg.price) * leg.shares;
                        risk.record_trade(loss);
                        risk.release_exposure(leg.price * leg.shares);
                        stats.realized_profit_usd += loss;
                    }
                    Ok(_) => {
                        warn!("dip-arb: exit FOK unfilled - leg1 still open, holding to resolution")
                    }
                    Err(error) => warn!(?error, "dip-arb: exit order failed"),
                }
            }
            engine.on_expired();
        }
    }
}

/// Pick the round to trade: the *soonest-ending* open round that still has
/// room to enter and hedge in.
///
/// Soonest-ending, not latest: rounds are sequential and the venue lists
/// future ones, so the latest-ending market is typically a round that has not
/// opened yet and has no book. We also skip a round with less than the entry
/// window plus a minute left, since there'd be no time to build the second leg.
async fn pick_market(
    data: &PolymarketDataApi,
    config: &DipArbConfig,
) -> anyhow::Result<Option<UpDownMarket>> {
    let markets = data
        .updown_markets(300)
        .await
        .map_err(|e| anyhow::anyhow!("updown discovery failed: {e}"))?;
    let wanted: Vec<Underlying> = config
        .underlyings
        .iter()
        .filter_map(|u| Underlying::parse(u))
        .collect();
    let now = now_ms();
    let min_remaining_ms = (config.window_minutes + 1) * 60_000;
    Ok(markets
        .into_iter()
        .filter(|m| wanted.contains(&m.underlying))
        .filter(|m| m.duration_minutes == config.duration_minutes)
        .filter(|m| m.end_time_ms - now >= min_remaining_ms)
        .min_by_key(|m| m.end_time_ms))
}

fn env_flag(key: &str) -> bool {
    std::env::var(key)
        .map(|v| matches!(v.trim().to_ascii_lowercase().as_str(), "1" | "true" | "yes"))
        .unwrap_or(false)
}

fn now_ms() -> i64 {
    chrono::Utc::now().timestamp_millis()
}

#[cfg(test)]
mod tests {
    use super::*;

    const T0: i64 = 1_700_000_000_000;

    fn engine() -> DipArbEngine {
        let mut engine = DipArbEngine::new(DipArbConfig {
            // Cooldown off by default in tests so successive ticks can signal.
            execution_cooldown_ms: 0,
            ..Default::default()
        });
        engine.start_round(
            "round-1".into(),
            dec!(95000),
            BookTouch {
                up_ask: dec!(0.50),
                down_ask: dec!(0.50),
            },
            T0,
            15,
        );
        engine
    }

    fn touch(up: Decimal, down: Decimal) -> BookTouch {
        BookTouch {
            up_ask: up,
            down_ask: down,
        }
    }

    #[test]
    fn instant_dip_fires_leg1_on_the_collapsed_side() {
        let mut e = engine();
        // Seed the window baseline, then collapse UP 20% inside 3 seconds.
        e.on_book(touch(dec!(0.50), dec!(0.50)), T0);
        let signal = e.on_book(touch(dec!(0.40), dec!(0.50)), T0 + 3_500);
        let Some(DipArbSignal::Leg1(leg1)) = signal else {
            panic!("expected a leg1 signal, got {signal:?}");
        };
        assert_eq!(leg1.side, DipSide::Up, "we buy the side that cratered");
        assert_eq!(leg1.source, SignalSource::Dip);
        assert_eq!(leg1.reference_price, dec!(0.50));
        assert_eq!(leg1.move_pct, dec!(0.20));
        assert_eq!(leg1.shares, dec!(20));
    }

    #[test]
    fn slow_decline_over_minutes_does_not_fire() {
        // THE core distinction: the same 20% drop, spread over 5 minutes, is
        // the market repricing - not a liquidity event. It must not trigger.
        let mut e = engine();
        let mut price = dec!(0.50);
        let mut t = T0;
        for _ in 0..60 {
            e.on_book(touch(price, dec!(0.50)), t);
            price -= dec!(0.0017); // ~20% over 5 minutes
            t += 5_000;
        }
        // Also confirm the window baseline exists (so this isn't a vacuous pass).
        assert!(
            e.history
                .price_at(DipSide::Up, t, e.config.sliding_window_ms)
                .is_some()
        );
        assert!(
            e.on_book(touch(price, dec!(0.50)), t).is_none(),
            "a gradual repricing is not a dip"
        );
    }

    #[test]
    fn no_baseline_yet_means_no_signal() {
        // Right after a (re)connect, history doesn't span the window. Using
        // the oldest available sample instead would manufacture a fake dip.
        let mut e = engine();
        e.on_book(touch(dec!(0.50), dec!(0.50)), T0);
        assert!(e.on_book(touch(dec!(0.20), dec!(0.50)), T0 + 200).is_none());
    }

    #[test]
    fn history_clears_between_rounds_so_no_cross_round_dip() {
        let mut e = engine();
        e.on_book(touch(dec!(0.90), dec!(0.10)), T0);
        // New round reprices from scratch; the 0.90 -> 0.40 "drop" spans a
        // round boundary and is meaningless.
        e.start_round(
            "round-2".into(),
            dec!(95000),
            touch(dec!(0.40), dec!(0.60)),
            T0 + 900_000,
            15,
        );
        assert!(e.history.is_empty());
        e.on_book(touch(dec!(0.40), dec!(0.60)), T0 + 900_000);
        assert!(
            e.on_book(touch(dec!(0.40), dec!(0.60)), T0 + 903_500)
                .is_none()
        );
    }

    #[test]
    fn surge_on_one_side_buys_the_other() {
        let mut e = engine();
        e.on_book(touch(dec!(0.50), dec!(0.50)), T0);
        // UP spikes 30%; nothing dipped, so the surge pattern buys DOWN.
        let signal = e.on_book(touch(dec!(0.65), dec!(0.50)), T0 + 3_500);
        let Some(DipArbSignal::Leg1(leg1)) = signal else {
            panic!("expected a surge leg1, got {signal:?}");
        };
        assert_eq!(leg1.side, DipSide::Down);
        assert_eq!(leg1.source, SignalSource::Surge);
    }

    #[test]
    fn surge_can_be_disabled() {
        let mut e = DipArbEngine::new(DipArbConfig {
            enable_surge: false,
            enable_mispricing: false,
            execution_cooldown_ms: 0,
            ..Default::default()
        });
        e.start_round("r".into(), dec!(0), touch(dec!(0.5), dec!(0.5)), T0, 15);
        e.on_book(touch(dec!(0.50), dec!(0.50)), T0);
        assert!(
            e.on_book(touch(dec!(0.65), dec!(0.50)), T0 + 3_500)
                .is_none()
        );
    }

    #[test]
    fn entry_window_closes_after_the_configured_minutes() {
        let mut e = engine();
        // A textbook dip, but 3 minutes into a round with a 2-minute window.
        e.on_book(touch(dec!(0.50), dec!(0.50)), T0 + 180_000);
        assert!(
            e.on_book(touch(dec!(0.40), dec!(0.50)), T0 + 183_500)
                .is_none(),
            "late entries leave no time to hedge"
        );
    }

    #[test]
    fn leg2_waits_until_the_set_clears_sum_target() {
        let mut e = engine();
        e.on_leg1_filled(FilledLeg {
            side: DipSide::Up,
            token_id: "up".into(),
            price: dec!(0.45),
            shares: dec!(20),
            filled_at_ms: T0,
        });
        // Hedge at 0.50 -> padded 0.51 -> total 0.96 > 0.92 target: wait.
        assert!(
            e.on_book(touch(dec!(0.45), dec!(0.50)), T0 + 1_000)
                .is_none()
        );

        // Hedge falls to 0.45 -> padded 0.459 -> total 0.909 <= 0.92: hedge now.
        let signal = e.on_book(touch(dec!(0.45), dec!(0.45)), T0 + 2_000);
        let Some(DipArbSignal::Leg2(leg2)) = signal else {
            panic!("expected leg2, got {signal:?}");
        };
        assert_eq!(leg2.side, DipSide::Down, "hedge is the opposite side");
        assert_eq!(leg2.shares, dec!(20), "hedge size must match leg1 exactly");
        assert!(leg2.total_cost <= dec!(0.92));
        assert!(leg2.expected_profit_rate > dec!(0.09));
    }

    #[test]
    fn leg2_timeout_exits_the_unhedged_leg() {
        let mut e = engine();
        e.on_leg1_filled(FilledLeg {
            side: DipSide::Up,
            token_id: "up".into(),
            price: dec!(0.45),
            shares: dec!(20),
            filled_at_ms: T0,
        });
        // 181s later with the hedge still expensive -> exit, don't ride it.
        let signal = e.on_book(touch(dec!(0.45), dec!(0.60)), T0 + 181_000);
        assert!(
            matches!(signal, Some(DipArbSignal::ExitLeg1 { .. })),
            "got {signal:?}"
        );
    }

    #[test]
    fn timeout_wins_over_a_late_attractive_hedge() {
        // If we've been naked past the timeout, get flat - an attractive
        // hedge this tick doesn't undo minutes of directional exposure.
        let mut e = engine();
        e.on_leg1_filled(FilledLeg {
            side: DipSide::Up,
            token_id: "up".into(),
            price: dec!(0.45),
            shares: dec!(20),
            filled_at_ms: T0,
        });
        let signal = e.on_book(touch(dec!(0.45), dec!(0.40)), T0 + 200_000);
        assert!(matches!(signal, Some(DipArbSignal::ExitLeg1 { .. })));
    }

    #[test]
    fn cooldown_suppresses_repeat_signals_but_not_history() {
        let mut e = DipArbEngine::new(DipArbConfig {
            execution_cooldown_ms: 10_000,
            ..Default::default()
        });
        e.start_round("r".into(), dec!(0), touch(dec!(0.5), dec!(0.5)), T0, 15);
        e.on_book(touch(dec!(0.50), dec!(0.50)), T0);
        assert!(
            e.on_book(touch(dec!(0.40), dec!(0.50)), T0 + 3_500)
                .is_some()
        );
        let before = e.history.len();
        // Second dip inside the cooldown: no signal, but the sample is kept so
        // the window baseline stays continuous.
        assert!(
            e.on_book(touch(dec!(0.30), dec!(0.50)), T0 + 5_000)
                .is_none()
        );
        assert_eq!(e.history.len(), before + 1);
    }

    #[test]
    fn sub_minimum_leg_is_refused() {
        let mut e = DipArbEngine::new(DipArbConfig {
            shares: dec!(1),
            min_trade_value_usd: dec!(1.5),
            execution_cooldown_ms: 0,
            ..Default::default()
        });
        e.start_round("r".into(), dec!(0), touch(dec!(0.5), dec!(0.5)), T0, 15);
        e.on_book(touch(dec!(0.50), dec!(0.50)), T0);
        // 1 share @ ~0.41 = $0.41 - under the $1.50 floor, so no entry: a
        // position that small could not be exited.
        assert!(
            e.on_book(touch(dec!(0.40), dec!(0.50)), T0 + 3_500)
                .is_none()
        );
    }

    #[test]
    fn phase_advances_through_the_round_lifecycle() {
        let mut e = engine();
        assert_eq!(e.round.as_ref().unwrap().phase, RoundPhase::Waiting);
        e.on_leg1_filled(FilledLeg {
            side: DipSide::Up,
            token_id: "up".into(),
            price: dec!(0.45),
            shares: dec!(20),
            filled_at_ms: T0,
        });
        assert_eq!(e.round.as_ref().unwrap().phase, RoundPhase::Leg1Filled);
        e.on_leg2_filled();
        assert_eq!(e.round.as_ref().unwrap().phase, RoundPhase::Completed);
        // A completed round stops signalling entirely.
        assert!(
            e.on_book(touch(dec!(0.10), dec!(0.10)), T0 + 10_000)
                .is_none()
        );
    }

    #[test]
    fn profit_rate_matches_the_dollar_payout() {
        // $0.92 in, $1.00 out => 8.7% on cost.
        assert_eq!(set_profit_rate(dec!(0.92)).round_dp(4), dec!(0.0870));
        assert_eq!(set_profit_rate(dec!(1)), Decimal::ZERO, "no edge at par");
        assert_eq!(set_profit_rate(dec!(1.05)), Decimal::ZERO, "never negative");
        assert_eq!(set_profit_rate(Decimal::ZERO), Decimal::ZERO);
    }

    #[test]
    fn win_rate_estimate_is_bounded_and_monotone() {
        assert_eq!(estimate_up_win_rate(dec!(100), dec!(100)), dec!(0.5));
        let above = estimate_up_win_rate(dec!(100.5), dec!(100));
        let far_above = estimate_up_win_rate(dec!(105), dec!(100));
        assert!(above > dec!(0.5) && above < far_above);
        assert_eq!(far_above, dec!(0.95), "saturates, never certain");
        assert_eq!(estimate_up_win_rate(dec!(50), dec!(100)), dec!(0.05));
        // A missing price-to-beat must read as a coin flip, not as an edge.
        assert_eq!(estimate_up_win_rate(dec!(100), Decimal::ZERO), dec!(0.5));
    }

    #[test]
    fn mispricing_is_zero_when_fairly_or_over_priced() {
        assert_eq!(detect_mispricing(dec!(0.70), dec!(0.70)), Decimal::ZERO);
        assert_eq!(detect_mispricing(dec!(0.80), dec!(0.70)), Decimal::ZERO);
        // 0.35 against a 0.70 win rate is 50% underpriced.
        assert_eq!(detect_mispricing(dec!(0.35), dec!(0.70)), dec!(0.5));
    }

    #[test]
    fn mispricing_pattern_fires_without_any_price_move() {
        let mut e = DipArbEngine::new(DipArbConfig {
            enable_surge: false,
            execution_cooldown_ms: 0,
            ..Default::default()
        });
        e.start_round("r".into(), dec!(100), touch(dec!(0.3), dec!(0.7)), T0, 15);
        // Underlying is 1% above the strike => UP win rate saturates at 0.95,
        // yet UP is quoted at 0.30. Flat book, no dip - divergence alone.
        e.underlying_price = dec!(101);
        e.on_book(touch(dec!(0.30), dec!(0.70)), T0);
        let signal = e.on_book(touch(dec!(0.30), dec!(0.70)), T0 + 3_500);
        let Some(DipArbSignal::Leg1(leg1)) = signal else {
            panic!("expected a mispricing leg1, got {signal:?}");
        };
        assert_eq!(leg1.source, SignalSource::Mispricing);
        assert_eq!(leg1.side, DipSide::Up);
    }

    #[test]
    fn untradeable_book_is_ignored() {
        let mut e = engine();
        e.on_book(touch(dec!(0.50), dec!(0.50)), T0);
        // An empty/stale book quoting $1 must not be read as a 50% dip.
        assert!(e.on_book(touch(dec!(1), dec!(0.50)), T0 + 3_500).is_none());
        assert!(
            e.on_book(touch(dec!(0.40), Decimal::ZERO), T0 + 4_000)
                .is_none()
        );
    }

    #[test]
    fn history_is_bounded() {
        let mut history = PriceHistory::new();
        for i in 0..1_000 {
            history.record(T0 + i, dec!(0.5), dec!(0.5));
        }
        assert_eq!(history.len(), 200, "ring stays bounded under a fast feed");
        // And the newest sample survives the trim.
        assert!(history.price_at(DipSide::Up, T0 + 1_000, 0).is_some());
    }
}
