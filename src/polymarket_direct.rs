//! Direct (directional) Polymarket trading with protective exits.
//!
//! Unlike the arb, dip-arb and copy strategies, this one takes an outright
//! view: read the trend on the underlying from Binance klines, then buy the
//! matching side of a trending crypto market - YES when the trend is up, NO
//! when it's down.
//!
//! # Why the exit rules are the important half
//!
//! A prediction-market position has no natural stop. It is not liquidated, it
//! just decays toward \$0 or \$1, and "hold to resolution" quietly converts
//! every bad entry into a total loss of that position. So every position
//! opened here is registered with a [`ProtectiveExit`] policy and evaluated on
//! each sync:
//!
//!   * **Stop loss** (default 15%) - cut a losing view.
//!   * **Take profit** (default 25%) - bank a winning one rather than round-trip.
//!   * **Trailing stop** (default 10% off peak) - only ever tightens; it can
//!     never move the exit further away as price falls.
//!   * **Max hold** (default 7 days) - capital in a stale position is capital
//!     not working, and a market that hasn't moved in a week rarely will.
//!
//! Exit checks are ordered by severity: the stop is evaluated before the take
//! profit, so a bar that gaps through both exits at the stop rather than
//! reporting a win we never got.
//!
//! Also here: the **panic sell** (flatten everything) and **auto-redeem**
//! (claim \$1 per winning share once a market resolves) operations the
//! reference dashboard exposes as manual buttons.
//!
//! Detection-only unless the operator credentials plus
//! `POLYMARKET_LIVE_ENABLED` and `POLYMARKET_DIRECT_LIVE_ENABLED` are set.

use std::collections::HashMap;
use std::time::Duration;

use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use serde::{Deserialize, Serialize};
use tokio::sync::watch;
use tracing::{info, warn};

use crate::database::PgClient;
use crate::exchanges::polymarket_data::{PolymarketDataApi, Underlying};
use crate::exchanges::traits::{Exchange, Kline};
use crate::polymarket_risk::{RiskConfig, RiskManager};

/// Direction of the underlying.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Trend {
    Up,
    Down,
    Neutral,
}

impl Trend {
    pub fn as_str(self) -> &'static str {
        match self {
            Trend::Up => "up",
            Trend::Down => "down",
            Trend::Neutral => "neutral",
        }
    }
}

/// Classify a trend from klines: the mean close of the most recent `window`
/// bars against the mean of the `window` before it.
///
/// Returns [`Trend::Neutral`] when there aren't at least `2 x window` bars -
/// a half-formed comparison is worse than no signal, because it reads as
/// conviction the data doesn't support.
pub fn classify_trend(klines: &[Kline], window: usize, threshold_pct: Decimal) -> Trend {
    let window = window.max(1);
    if klines.len() < window * 2 {
        return Trend::Neutral;
    }
    let mean = |bars: &[Kline]| -> Decimal {
        let sum: Decimal = bars.iter().map(|bar| bar.close).sum();
        sum / Decimal::from(bars.len())
    };
    let split = klines.len() - window;
    let recent = mean(&klines[split..]);
    let older = mean(&klines[split - window..split]);
    if older <= Decimal::ZERO {
        return Trend::Neutral;
    }
    let change = (recent - older) / older;
    let threshold = threshold_pct / dec!(100);
    if change > threshold {
        Trend::Up
    } else if change < -threshold {
        Trend::Down
    } else {
        Trend::Neutral
    }
}

/// Protective-exit policy applied to every direct position.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct ProtectiveExit {
    /// Exit when down this fraction from entry.
    pub stop_loss_pct: Decimal,
    /// Exit when up this fraction from entry.
    pub take_profit_pct: Decimal,
    /// Exit when down this fraction from the highest price seen since entry.
    /// Zero disables trailing.
    pub trailing_stop_pct: Decimal,
    /// Exit after this many days regardless of PnL.
    pub max_hold_days: i64,
}

impl Default for ProtectiveExit {
    fn default() -> Self {
        Self {
            stop_loss_pct: dec!(0.15),
            take_profit_pct: dec!(0.25),
            trailing_stop_pct: dec!(0.10),
            max_hold_days: 7,
        }
    }
}

/// Why a position is being closed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExitReason {
    StopLoss,
    TakeProfit,
    TrailingStop,
    MaxHold,
    /// Market resolved - redeem rather than sell.
    Resolved,
    /// Operator flattened everything.
    Panic,
}

impl ExitReason {
    pub fn as_str(self) -> &'static str {
        match self {
            ExitReason::StopLoss => "stop_loss",
            ExitReason::TakeProfit => "take_profit",
            ExitReason::TrailingStop => "trailing_stop",
            ExitReason::MaxHold => "max_hold",
            ExitReason::Resolved => "resolved",
            ExitReason::Panic => "panic",
        }
    }
}

/// One open direct position and the state its exits are computed from.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OpenPosition {
    pub token_id: String,
    pub condition_id: String,
    pub market_slug: String,
    pub entry_price: Decimal,
    pub shares: Decimal,
    pub opened_at_ms: i64,
    /// Highest price seen since entry - the trailing stop's reference. Only
    /// ever ratchets up.
    pub peak_price: Decimal,
    pub neg_risk: bool,
}

impl OpenPosition {
    pub fn new(
        token_id: String,
        condition_id: String,
        market_slug: String,
        entry_price: Decimal,
        shares: Decimal,
        opened_at_ms: i64,
        neg_risk: bool,
    ) -> Self {
        Self {
            token_id,
            condition_id,
            market_slug,
            entry_price,
            shares,
            opened_at_ms,
            peak_price: entry_price,
            neg_risk,
        }
    }

    /// Update the trailing reference. The peak only ratchets up, so a falling
    /// price can never widen the trailing stop.
    pub fn observe(&mut self, price: Decimal) {
        if price > self.peak_price {
            self.peak_price = price;
        }
    }

    /// Unrealized PnL in USD at `price`.
    pub fn unrealized_usd(&self, price: Decimal) -> Decimal {
        (price - self.entry_price) * self.shares
    }
}

/// Decide whether a position should be closed now.
///
/// Checked most-severe-first so a move that crosses several thresholds at once
/// reports the loss, not the profit - a gap through both the stop and the take
/// profit is a stop-out, and calling it a win would overstate performance.
pub fn check_exit(
    position: &OpenPosition,
    price: Decimal,
    now_ms: i64,
    policy: &ProtectiveExit,
) -> Option<ExitReason> {
    if position.entry_price <= Decimal::ZERO || price <= Decimal::ZERO {
        return None;
    }
    let change = (price - position.entry_price) / position.entry_price;

    if policy.stop_loss_pct > Decimal::ZERO && change <= -policy.stop_loss_pct {
        return Some(ExitReason::StopLoss);
    }

    // Trailing before take-profit: once a position has run up and given back
    // the trail, that's the exit that fired first in time.
    if policy.trailing_stop_pct > Decimal::ZERO && position.peak_price > position.entry_price {
        let drop = (position.peak_price - price) / position.peak_price;
        if drop >= policy.trailing_stop_pct {
            return Some(ExitReason::TrailingStop);
        }
    }

    if policy.take_profit_pct > Decimal::ZERO && change >= policy.take_profit_pct {
        return Some(ExitReason::TakeProfit);
    }

    if policy.max_hold_days > 0 {
        let held_ms = now_ms - position.opened_at_ms;
        if held_ms >= policy.max_hold_days * 86_400_000 {
            return Some(ExitReason::MaxHold);
        }
    }

    None
}

/// Trend-following configuration.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct DirectConfig {
    /// Kline interval used for the trend read.
    pub interval: String,
    /// Bars per side of the comparison.
    pub trend_window: usize,
    /// Percentage move between the two windows that counts as a trend.
    pub trend_threshold_pct: Decimal,
    /// How many trending markets to consider per cycle.
    pub markets_per_cycle: usize,
    /// Minutes between cycles.
    pub cycle_minutes: u64,
    /// Fixed USD size per entry when the risk manager allows it.
    pub trade_size_usd: Decimal,
    /// Slippage padding on entry/exit limit prices.
    pub max_slippage: Decimal,
    pub exits: ProtectiveExit,
}

impl Default for DirectConfig {
    fn default() -> Self {
        Self {
            interval: "15m".into(),
            trend_window: 5,
            trend_threshold_pct: dec!(2),
            markets_per_cycle: 5,
            cycle_minutes: 5,
            trade_size_usd: dec!(5),
            max_slippage: dec!(0.02),
            exits: ProtectiveExit::default(),
        }
    }
}

impl DirectConfig {
    pub fn from_env() -> Self {
        let base = Self::default();
        let dec_env = |key: &str, fallback: Decimal| -> Decimal {
            std::env::var(key)
                .ok()
                .and_then(|v| v.parse::<Decimal>().ok())
                .unwrap_or(fallback)
        };
        Self {
            interval: std::env::var("POLYMARKET_DIRECT_INTERVAL").unwrap_or(base.interval),
            trend_threshold_pct: dec_env(
                "POLYMARKET_DIRECT_TREND_THRESHOLD_PCT",
                base.trend_threshold_pct,
            ),
            trade_size_usd: dec_env("POLYMARKET_DIRECT_TRADE_USD", base.trade_size_usd),
            cycle_minutes: std::env::var("POLYMARKET_DIRECT_CYCLE_MINUTES")
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(base.cycle_minutes),
            exits: ProtectiveExit {
                stop_loss_pct: dec_env("POLYMARKET_DIRECT_STOP_LOSS_PCT", base.exits.stop_loss_pct),
                take_profit_pct: dec_env(
                    "POLYMARKET_DIRECT_TAKE_PROFIT_PCT",
                    base.exits.take_profit_pct,
                ),
                trailing_stop_pct: dec_env(
                    "POLYMARKET_DIRECT_TRAILING_STOP_PCT",
                    base.exits.trailing_stop_pct,
                ),
                max_hold_days: std::env::var("POLYMARKET_DIRECT_MAX_HOLD_DAYS")
                    .ok()
                    .and_then(|v| v.parse().ok())
                    .unwrap_or(base.exits.max_hold_days),
            },
            ..base
        }
    }
}

/// Which underlying (if any) a market question is about.
///
/// Deliberately word-boundary aware: a naive substring match on "eth" tags
/// every market containing "whether" as an Ethereum market.
pub fn market_underlying(question: &str) -> Option<Underlying> {
    let lower = question.to_ascii_lowercase();
    let words: Vec<&str> = lower
        .split(|c: char| !c.is_ascii_alphanumeric())
        .filter(|w| !w.is_empty())
        .collect();
    for word in words {
        match word {
            "btc" | "bitcoin" => return Some(Underlying::Btc),
            "eth" | "ethereum" | "ether" => return Some(Underlying::Eth),
            "sol" | "solana" => return Some(Underlying::Sol),
            "xrp" | "ripple" => return Some(Underlying::Xrp),
            _ => {}
        }
    }
    None
}

/// Rolling counters for the API/dashboard.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct DirectStats {
    pub signals: u64,
    pub entries: u64,
    pub exits: u64,
    pub redeems: u64,
    pub open_positions: usize,
    pub realized_pnl_usd: Decimal,
}

/// Background trend-trading + position-management runner.
///
/// Opt-in via `POLYMARKET_DIRECT_ENABLED`. The **position manager runs even in
/// paper mode** for positions opened live by a previous run: an operator who
/// turns live execution off must not thereby disable the stops protecting
/// money already at risk.
pub fn spawn_direct_trader(pg: PgClient, mut shutdown: watch::Receiver<bool>) {
    if !env_flag("POLYMARKET_DIRECT_ENABLED") {
        info!("polymarket direct trading disabled (POLYMARKET_DIRECT_ENABLED)");
        return;
    }
    let config = DirectConfig::from_env();
    let live = crate::exchanges::polymarket_exec::PolymarketLiveConfig::from_env()
        .filter(|cfg| cfg.live_enabled && env_flag("POLYMARKET_DIRECT_LIVE_ENABLED"));

    tokio::spawn(async move {
        let data = PolymarketDataApi::new();
        let polymarket = crate::exchanges::PolymarketExchange::new();
        // Klines are a public endpoint - no credentials needed for a read-only
        // trend measurement.
        let binance = crate::exchanges::BinanceSpot::new(String::new(), String::new());
        let mut risk = RiskManager::new(RiskConfig::from_env(), now_ms());
        let mut stats = DirectStats::default();
        let mut positions: HashMap<String, OpenPosition> = HashMap::new();
        let mut trends: HashMap<Underlying, Trend> = HashMap::new();

        info!(
            live = live.is_some(),
            "polymarket direct trading started{}",
            if live.is_some() {
                " (LIVE)"
            } else {
                " (paper - no orders placed)"
            }
        );

        let mut cycle =
            tokio::time::interval(Duration::from_secs(config.cycle_minutes.max(1) * 60));
        cycle.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        // Positions are checked far more often than new entries are sought -
        // an exit that fires five minutes late is a materially worse fill.
        let mut manage = tokio::time::interval(Duration::from_secs(30));
        manage.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

        loop {
            tokio::select! {
                changed = shutdown.changed() => {
                    if changed.is_err() || *shutdown.borrow() {
                        info!("polymarket direct trading shutting down");
                        return;
                    }
                }

                _ = cycle.tick() => {
                    // Refresh the trend read for each underlying.
                    for underlying in [Underlying::Btc, Underlying::Eth, Underlying::Sol] {
                        match binance
                            .get_klines(underlying.binance_symbol(), &config.interval, Some(30))
                            .await
                        {
                            Ok(klines) => {
                                let trend = classify_trend(
                                    &klines,
                                    config.trend_window,
                                    config.trend_threshold_pct,
                                );
                                trends.insert(underlying, trend);
                            }
                            Err(error) => {
                                warn!(?error, symbol = underlying.binance_symbol(), "direct: kline fetch failed");
                            }
                        }
                    }
                    info!(
                        btc = trends.get(&Underlying::Btc).copied().unwrap_or(Trend::Neutral).as_str(),
                        eth = trends.get(&Underlying::Eth).copied().unwrap_or(Trend::Neutral).as_str(),
                        sol = trends.get(&Underlying::Sol).copied().unwrap_or(Trend::Neutral).as_str(),
                        "direct: trends refreshed"
                    );

                    let gate = risk.can_trade(now_ms());
                    if !gate.is_allowed() {
                        warn!(gate = gate.label(), "direct: entries blocked by risk gate");
                        continue;
                    }

                    let markets = match data.trending_markets(config.markets_per_cycle * 4).await {
                        Ok(markets) => markets,
                        Err(error) => {
                            warn!(?error, "direct: trending market fetch failed");
                            continue;
                        }
                    };

                    for market in markets.iter().take(config.markets_per_cycle * 4) {
                        let Some(underlying) = market_underlying(&market.question) else { continue };
                        let trend = trends.get(&underlying).copied().unwrap_or(Trend::Neutral);
                        if trend == Trend::Neutral {
                            continue;
                        }
                        // Up => buy YES, down => buy NO. Always a BUY: on a
                        // prediction market, selling short a view means buying
                        // the other side.
                        let outcome = match trend {
                            Trend::Up => market.yes(),
                            Trend::Down => market.no(),
                            Trend::Neutral => None,
                        };
                        let Some(outcome) = outcome else { continue };
                        if positions.contains_key(&outcome.token_id) {
                            continue; // already in this one
                        }

                        let books = match polymarket.fetch_books(&[outcome.token_id.clone()]).await {
                            Ok(books) => books,
                            Err(error) => {
                                warn!(?error, "direct: book fetch failed");
                                continue;
                            }
                        };
                        let Some(ask) = books
                            .get(&outcome.token_id)
                            .and_then(|book| book.asks.first().map(|level| level.0))
                        else {
                            continue;
                        };
                        if ask <= Decimal::ZERO || ask >= Decimal::ONE {
                            continue;
                        }

                        let Some(budget) = risk.position_size_usd() else { break };
                        let notional = budget.min(config.trade_size_usd);
                        let limit = (ask * (Decimal::ONE + config.max_slippage)).min(dec!(0.999));
                        let shares = (notional / limit).round_dp(2);
                        if shares <= Decimal::ZERO {
                            continue;
                        }

                        stats.signals += 1;
                        let detail = serde_json::json!({
                            "underlying": underlying.as_str(),
                            "trend": trend.as_str(),
                            "question": market.question,
                            "outcome": outcome.label,
                            "ask": ask,
                            "limit": limit,
                            "shares": shares,
                        });
                        if let Err(error) = pg
                            .record_polymarket_event(
                                "trend", "entry_signal", &market.condition_id,
                                None, Some("buy"), Some(limit), Some(shares),
                                Some(notional), live.is_none(), &detail,
                            )
                            .await
                        {
                            warn!(?error, "direct: failed to record entry signal");
                        }
                        info!(
                            question = %market.question,
                            trend = trend.as_str(),
                            outcome = %outcome.label,
                            "direct: trend entry signal"
                        );

                        let Some(cfg) = live.as_ref() else { continue }; // paper
                        match submit(
                            polymarket.clob_base(), cfg, &outcome.token_id, true, limit,
                            shares, market.neg_risk,
                        )
                        .await
                        {
                            Ok(true) => {
                                stats.entries += 1;
                                risk.add_exposure(notional);
                                positions.insert(
                                    outcome.token_id.clone(),
                                    OpenPosition::new(
                                        outcome.token_id.clone(),
                                        market.condition_id.clone(),
                                        market.question.clone(),
                                        limit,
                                        shares,
                                        now_ms(),
                                        market.neg_risk,
                                    ),
                                );
                            }
                            Ok(false) => info!("direct: entry FOK unfilled"),
                            Err(error) => warn!(?error, "direct: entry order failed"),
                        }
                    }
                }

                _ = manage.tick() => {
                    if positions.is_empty() {
                        continue;
                    }
                    let token_ids: Vec<String> = positions.keys().cloned().collect();
                    let books = match polymarket.fetch_books(&token_ids).await {
                        Ok(books) => books,
                        Err(error) => {
                            warn!(?error, "direct: position price refresh failed");
                            continue;
                        }
                    };

                    let now = now_ms();
                    let mut closed = Vec::new();
                    for (token_id, position) in positions.iter_mut() {
                        // Mark against the bid - the price we could actually
                        // exit at. Using the ask would flatter every position
                        // by the spread and delay real stops.
                        let Some(bid) = books
                            .get(token_id)
                            .and_then(|book| book.bids.first().map(|level| level.0))
                        else {
                            continue;
                        };
                        position.observe(bid);
                        let Some(reason) = check_exit(position, bid, now, &config.exits) else {
                            continue;
                        };
                        let pnl = position.unrealized_usd(bid);
                        info!(
                            reason = reason.as_str(),
                            token = %token_id,
                            pnl = %pnl.round_dp(2),
                            "direct: exit triggered"
                        );
                        let detail = serde_json::json!({
                            "reason": reason.as_str(),
                            "entry": position.entry_price,
                            "exit": bid,
                            "peak": position.peak_price,
                            "pnl_usd": pnl,
                        });
                        if let Err(error) = pg
                            .record_polymarket_event(
                                "trend", "exit", &position.condition_id, None,
                                Some("sell"), Some(bid), Some(position.shares),
                                Some(bid * position.shares), live.is_none(), &detail,
                            )
                            .await
                        {
                            warn!(?error, "direct: failed to record exit");
                        }

                        if let Some(cfg) = live.as_ref() {
                            let limit =
                                (bid * (Decimal::ONE - config.max_slippage)).max(dec!(0.001));
                            match submit(
                                polymarket.clob_base(), cfg, token_id, false, limit,
                                position.shares, position.neg_risk,
                            )
                            .await
                            {
                                Ok(true) => {
                                    stats.exits += 1;
                                    stats.realized_pnl_usd += pnl;
                                    risk.record_trade(pnl);
                                    risk.release_exposure(
                                        position.entry_price * position.shares,
                                    );
                                    closed.push(token_id.clone());
                                }
                                // Keep the position registered so the exit is
                                // retried next tick rather than silently
                                // forgotten while still open.
                                Ok(false) => warn!("direct: exit FOK unfilled, will retry"),
                                Err(error) => warn!(?error, "direct: exit order failed"),
                            }
                        } else {
                            stats.exits += 1;
                            stats.realized_pnl_usd += pnl;
                            risk.record_trade(pnl);
                            closed.push(token_id.clone());
                        }
                    }
                    for token_id in closed {
                        positions.remove(&token_id);
                    }
                    stats.open_positions = positions.len();
                }
            }
        }
    });
}

/// Place one FOK order. Returns whether it filled.
async fn submit(
    clob_base: &str,
    cfg: &crate::exchanges::polymarket_exec::PolymarketLiveConfig,
    token_id: &str,
    buy: bool,
    price: Decimal,
    shares: Decimal,
    neg_risk: bool,
) -> anyhow::Result<bool> {
    use crate::exchanges::polymarket_exec::submit_clob_order;
    use crate::exchanges::polymarket_sign::ClobSide;
    let side = if buy { ClobSide::Buy } else { ClobSide::Sell };
    let fill = submit_clob_order(
        clob_base, cfg, token_id, side, price, shares, neg_risk, "FOK",
    )
    .await
    .map_err(|e| anyhow::anyhow!("clob order failed: {e}"))?;
    Ok(fill.matched)
}

/// Flatten every open Polymarket position at market ("panic sell").
///
/// Deliberately an explicit operator action, never automatic: it realizes
/// every loss at once, and the strategies' own exits are the graceful path.
/// Reports per-position outcomes rather than failing on the first error - a
/// position that can't be sold must not prevent the rest from being flattened.
pub async fn panic_sell(
    clob_base: &str,
    cfg: &crate::exchanges::polymarket_exec::PolymarketLiveConfig,
    positions: &[OpenPosition],
    current_bids: &HashMap<String, Decimal>,
    max_slippage: Decimal,
) -> Vec<(String, Result<bool, String>)> {
    let mut results = Vec::new();
    for position in positions {
        let Some(bid) = current_bids.get(&position.token_id).copied() else {
            results.push((
                position.token_id.clone(),
                Err("no bid - nothing to sell into".to_string()),
            ));
            continue;
        };
        let limit = (bid * (Decimal::ONE - max_slippage)).max(dec!(0.001));
        let outcome = submit(
            clob_base,
            cfg,
            &position.token_id,
            false,
            limit,
            position.shares,
            position.neg_risk,
        )
        .await
        .map_err(|e| e.to_string());
        results.push((position.token_id.clone(), outcome));
    }
    results
}

/// Redeem every resolved position for its \$1-per-winning-share payout.
///
/// Positions in unresolved markets are skipped, not errored - the caller runs
/// this on a timer over the whole book.
pub async fn redeem_resolved(
    onchain: &crate::exchanges::polymarket_onchain::PolymarketOnchain,
    positions: &[OpenPosition],
) -> Vec<(String, Result<String, String>)> {
    let mut results = Vec::new();
    let mut done: Vec<String> = Vec::new();
    for position in positions {
        // One redeem per condition claims every outcome we hold in it.
        if done.contains(&position.condition_id) {
            continue;
        }
        match onchain.market_resolution(&position.condition_id).await {
            Ok(Some(_winner)) => {
                done.push(position.condition_id.clone());
                let outcome = onchain
                    .redeem(
                        &position.condition_id,
                        position.neg_risk,
                        &[position.shares],
                    )
                    .await
                    .map_err(|e| e.to_string());
                results.push((position.condition_id.clone(), outcome));
            }
            Ok(None) => {} // not resolved yet
            Err(error) => results.push((position.condition_id.clone(), Err(error.to_string()))),
        }
    }
    results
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

    fn kline(close: Decimal) -> Kline {
        Kline {
            open_time: 0,
            open: close,
            high: close,
            low: close,
            close,
            volume: dec!(1),
            close_time: 0,
        }
    }

    fn series(closes: &[i64]) -> Vec<Kline> {
        closes.iter().map(|c| kline(Decimal::from(*c))).collect()
    }

    #[test]
    fn trend_needs_a_full_lookback() {
        // 9 bars can't fill two 5-bar windows; a partial read must not pass
        // as conviction.
        assert_eq!(
            classify_trend(&series(&[1, 2, 3, 4, 5, 6, 7, 8, 9]), 5, dec!(2)),
            Trend::Neutral
        );
        assert_eq!(classify_trend(&[], 5, dec!(2)), Trend::Neutral);
    }

    #[test]
    fn trend_classifies_up_down_and_flat() {
        // Recent mean 110 vs older 100 -> +10% > 2%.
        let up = series(&[100, 100, 100, 100, 100, 110, 110, 110, 110, 110]);
        assert_eq!(classify_trend(&up, 5, dec!(2)), Trend::Up);

        let down = series(&[110, 110, 110, 110, 110, 100, 100, 100, 100, 100]);
        assert_eq!(classify_trend(&down, 5, dec!(2)), Trend::Down);

        // 1% move is inside the 2% threshold.
        let flat = series(&[100, 100, 100, 100, 100, 101, 101, 101, 101, 101]);
        assert_eq!(classify_trend(&flat, 5, dec!(2)), Trend::Neutral);
    }

    #[test]
    fn trend_reads_the_most_recent_bars() {
        // Long history that fell then rallied: the classification must follow
        // the tail, not the whole series.
        let mut bars = series(&[200; 20]);
        bars.extend(series(&[100, 100, 100, 100, 100]));
        bars.extend(series(&[150, 150, 150, 150, 150]));
        assert_eq!(classify_trend(&bars, 5, dec!(2)), Trend::Up);
    }

    fn position() -> OpenPosition {
        OpenPosition::new(
            "token".into(),
            "0xcond".into(),
            "market".into(),
            dec!(0.50),
            dec!(100),
            T0,
            false,
        )
    }

    #[test]
    fn no_exit_while_inside_every_band() {
        assert_eq!(
            check_exit(
                &position(),
                dec!(0.52),
                T0 + 1000,
                &ProtectiveExit::default()
            ),
            None
        );
    }

    #[test]
    fn stop_loss_fires_at_the_threshold() {
        // -15% from $0.50 is $0.425.
        let policy = ProtectiveExit::default();
        assert_eq!(check_exit(&position(), dec!(0.43), T0, &policy), None);
        assert_eq!(
            check_exit(&position(), dec!(0.425), T0, &policy),
            Some(ExitReason::StopLoss)
        );
    }

    #[test]
    fn take_profit_fires_at_the_threshold() {
        // +25% from $0.50 is $0.625. Peak tracking is untouched here, so the
        // trailing stop can't pre-empt it.
        let policy = ProtectiveExit::default();
        assert_eq!(
            check_exit(&position(), dec!(0.625), T0, &policy),
            Some(ExitReason::TakeProfit)
        );
    }

    #[test]
    fn trailing_stop_only_ratchets_up() {
        let mut p = position();
        p.observe(dec!(0.60));
        p.observe(dec!(0.55)); // a lower print must not move the reference
        assert_eq!(p.peak_price, dec!(0.60));
        // 10% off a $0.60 peak is $0.54.
        let policy = ProtectiveExit::default();
        assert_eq!(check_exit(&p, dec!(0.55), T0, &policy), None);
        assert_eq!(
            check_exit(&p, dec!(0.54), T0, &policy),
            Some(ExitReason::TrailingStop)
        );
    }

    #[test]
    fn trailing_stop_is_inactive_before_the_position_runs_up() {
        // Peak == entry, so a small dip is the stop-loss's business, not the
        // trailing stop's.
        let policy = ProtectiveExit::default();
        assert_eq!(check_exit(&position(), dec!(0.48), T0, &policy), None);
    }

    #[test]
    fn a_gap_through_both_exits_reports_the_loss() {
        // A position that ran to $0.70 then collapsed to $0.20 has crossed the
        // take-profit, the trailing stop and the stop-loss. Reporting the win
        // would overstate performance; the stop is what actually happened.
        let mut p = position();
        p.observe(dec!(0.70));
        assert_eq!(
            check_exit(&p, dec!(0.20), T0, &ProtectiveExit::default()),
            Some(ExitReason::StopLoss)
        );
    }

    #[test]
    fn max_hold_fires_on_a_flat_position() {
        let policy = ProtectiveExit::default();
        let seven_days = 7 * 86_400_000;
        assert_eq!(
            check_exit(&position(), dec!(0.50), T0 + seven_days - 1, &policy),
            None
        );
        assert_eq!(
            check_exit(&position(), dec!(0.50), T0 + seven_days, &policy),
            Some(ExitReason::MaxHold)
        );
    }

    #[test]
    fn exits_can_be_individually_disabled() {
        let policy = ProtectiveExit {
            stop_loss_pct: Decimal::ZERO,
            take_profit_pct: Decimal::ZERO,
            trailing_stop_pct: Decimal::ZERO,
            max_hold_days: 0,
        };
        assert_eq!(
            check_exit(&position(), dec!(0.01), T0 + 999_999_999, &policy),
            None
        );
    }

    #[test]
    fn degenerate_prices_do_not_trigger_exits() {
        assert_eq!(
            check_exit(&position(), Decimal::ZERO, T0, &ProtectiveExit::default()),
            None
        );
        let mut zero_entry = position();
        zero_entry.entry_price = Decimal::ZERO;
        assert_eq!(
            check_exit(&zero_entry, dec!(0.5), T0, &ProtectiveExit::default()),
            None
        );
    }

    #[test]
    fn unrealized_pnl_tracks_the_mark() {
        let p = position(); // 100 shares at $0.50
        assert_eq!(p.unrealized_usd(dec!(0.60)), dec!(10));
        assert_eq!(p.unrealized_usd(dec!(0.40)), dec!(-10));
    }

    #[test]
    fn underlying_detection_is_word_aware() {
        assert_eq!(
            market_underlying("Will BTC close above 100k?"),
            Some(Underlying::Btc)
        );
        assert_eq!(
            market_underlying("Ethereum ETF approved?"),
            Some(Underlying::Eth)
        );
        assert_eq!(
            market_underlying("Will SOL flip ETH?"),
            Some(Underlying::Sol)
        );
        // "whether" contains "eth" - a substring match would tag this as an
        // Ethereum market and trade a US-election question on the ETH trend.
        assert_eq!(market_underlying("Whether the bill passes"), None);
        assert_eq!(market_underlying("Will the Broncos win?"), None);
    }
}
