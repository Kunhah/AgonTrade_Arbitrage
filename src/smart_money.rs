//! Smart-money copy trading: mirror the trades of leaderboard wallets that
//! survive a quality screen.
//!
//! # Why the screen is most of the strategy
//!
//! Copying "the top of the leaderboard" is close to worthless on its own. A
//! prediction-market leaderboard is dominated by survivorship and variance:
//! the wallet at the top of a weekly PnL board is frequently one lucky
//! position, and following it buys the *next* trade, not the one that made the
//! ranking. So the screen ([`TraderScreen`]) refuses a wallet unless its
//! history looks like skill rather than a lottery ticket:
//!
//!   * **Win rate >= 60%** over enough positions to mean anything.
//!   * **Profit factor >= 1.5** - gross wins over gross losses. Catches the
//!     wallet that wins often and loses catastrophically.
//!   * **Consistency >= 70%** on recent positions - catches the wallet that was
//!     good last quarter and is bleeding now.
//!   * **No whale trade** - refuses a wallet whose single biggest result is
//!     more than 30% of its total absolute PnL. This is the one-hit-wonder
//!     filter, and it is the one that removes the most fake talent.
//!
//! A wallet must clear *every* gate; the rejection reasons are recorded so the
//! screen can be audited rather than trusted.
//!
//! # Copy sizing
//!
//! Trades are scaled ([`CopyConfig::size_scale`]), capped per trade, floored at
//! the venue minimum, and padded for slippage in the direction that actually
//! costs us (pay up when buying, accept less when selling). A copy that would
//! land below Polymarket's \$1 minimum is skipped rather than rounded up -
//! rounding up would silently take more risk than configured.
//!
//! Detection is always on; execution needs the operator credentials plus
//! `POLYMARKET_LIVE_ENABLED` **and** `POLYMARKET_COPY_LIVE_ENABLED`.

use std::collections::{HashMap, HashSet};
use std::time::Duration;

use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use serde::{Deserialize, Serialize};
use tokio::sync::watch;
use tracing::{info, warn};

use crate::database::PgClient;
use crate::exchanges::polymarket_data::{
    DataPosition, LeaderboardEntry, LeaderboardPeriod, PolymarketDataApi,
};
use crate::exchanges::polymarket_ws::{LiveEvent, LiveFeed, LiveTrade, Subscription};
use crate::polymarket_risk::{RiskConfig, RiskManager};

/// Quality thresholds a leaderboard wallet must clear to be followed.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct TraderScreen {
    /// Fraction of positions that are profitable.
    pub min_win_rate: Decimal,
    /// Minimum leaderboard PnL, in USD.
    pub min_pnl_usd: Decimal,
    /// Minimum number of positions - below this, win rate is noise.
    pub min_positions: usize,
    /// Gross wins / gross losses.
    pub min_profit_factor: Decimal,
    /// Fraction of the most recent positions that are profitable.
    pub min_consistency: Decimal,
    /// How many recent positions the consistency check looks at.
    pub consistency_window: usize,
    /// Reject if a single position is more than this fraction of total
    /// absolute PnL (the one-hit-wonder filter).
    pub max_single_trade_share: Decimal,
}

impl Default for TraderScreen {
    fn default() -> Self {
        Self {
            min_win_rate: dec!(0.60),
            min_pnl_usd: dec!(500),
            min_positions: 30,
            min_profit_factor: dec!(1.5),
            min_consistency: dec!(0.70),
            consistency_window: 10,
            max_single_trade_share: dec!(0.30),
        }
    }
}

/// Copy-execution parameters.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct CopyConfig {
    /// How many leaderboard wallets to consider (before screening).
    pub top_n: usize,
    /// Leaderboard window to rank on.
    pub period: String,
    /// Fraction of the source trade's size we mirror.
    pub size_scale: Decimal,
    /// Hard cap on one copied trade, in USD.
    pub max_size_per_trade_usd: Decimal,
    /// Ignore source trades smaller than this - small trades from a big wallet
    /// are usually noise or fee farming, not conviction.
    pub min_source_trade_usd: Decimal,
    /// Price padding, as a fraction.
    pub max_slippage: Decimal,
    /// Only copy this side ("BUY"/"SELL"), or both when empty.
    pub side_filter: String,
    /// Wallets followed unconditionally, bypassing the screen. Operator's
    /// explicit choice, so it is not second-guessed.
    pub custom_wallets: Vec<String>,
    /// How often the follow list is rebuilt.
    pub refresh_minutes: u64,
    /// Venue minimum order value.
    pub min_order_usd: Decimal,
}

impl Default for CopyConfig {
    fn default() -> Self {
        Self {
            top_n: 20,
            period: "WEEK".into(),
            size_scale: dec!(0.1),
            max_size_per_trade_usd: dec!(15),
            min_source_trade_usd: dec!(10),
            max_slippage: dec!(0.03),
            side_filter: String::new(),
            custom_wallets: Vec::new(),
            refresh_minutes: 60,
            min_order_usd: dec!(1),
        }
    }
}

impl CopyConfig {
    pub fn from_env() -> Self {
        let base = Self::default();
        let dec_env = |key: &str, fallback: Decimal| -> Decimal {
            std::env::var(key)
                .ok()
                .and_then(|v| v.parse::<Decimal>().ok())
                .unwrap_or(fallback)
        };
        Self {
            top_n: std::env::var("POLYMARKET_COPY_TOP_N")
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(base.top_n),
            period: std::env::var("POLYMARKET_COPY_PERIOD").unwrap_or(base.period),
            size_scale: dec_env("POLYMARKET_COPY_SIZE_SCALE", base.size_scale),
            max_size_per_trade_usd: dec_env(
                "POLYMARKET_COPY_MAX_TRADE_USD",
                base.max_size_per_trade_usd,
            ),
            min_source_trade_usd: dec_env(
                "POLYMARKET_COPY_MIN_SOURCE_USD",
                base.min_source_trade_usd,
            ),
            max_slippage: dec_env("POLYMARKET_COPY_MAX_SLIPPAGE", base.max_slippage),
            side_filter: std::env::var("POLYMARKET_COPY_SIDE")
                .unwrap_or(base.side_filter)
                .to_ascii_uppercase(),
            custom_wallets: std::env::var("POLYMARKET_COPY_WALLETS")
                .ok()
                .map(|v| {
                    v.split(',')
                        .map(|s| s.trim().to_ascii_lowercase())
                        .filter(|s| !s.is_empty())
                        .collect()
                })
                .unwrap_or(base.custom_wallets),
            refresh_minutes: std::env::var("POLYMARKET_COPY_REFRESH_MINUTES")
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(base.refresh_minutes),
            ..base
        }
    }
}

/// Quality metrics computed from a wallet's position history.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TraderStats {
    pub positions: usize,
    pub win_rate: Decimal,
    /// Gross wins / gross losses. `None` when the wallet has no losses at all
    /// - an undefined ratio, not an infinitely good one.
    pub profit_factor: Option<Decimal>,
    pub consistency: Decimal,
    /// Largest single |PnL| as a fraction of total |PnL|.
    pub single_trade_share: Decimal,
    pub total_pnl: Decimal,
}

/// Compute quality metrics from a wallet's positions, newest first.
///
/// The ordering matters: `consistency` reads the *head* of the slice, so a
/// caller that passes oldest-first would score the wallet's ancient history
/// and call it recent form.
///
/// `consistency_window` is how many recent positions the consistency score
/// looks at.
pub fn compute_stats(positions: &[DataPosition], consistency_window: usize) -> TraderStats {
    let count = positions.len();
    if count == 0 {
        return TraderStats {
            positions: 0,
            win_rate: Decimal::ZERO,
            profit_factor: None,
            consistency: Decimal::ZERO,
            single_trade_share: Decimal::ZERO,
            total_pnl: Decimal::ZERO,
        };
    }

    let mut gross_wins = Decimal::ZERO;
    let mut gross_losses = Decimal::ZERO;
    let mut wins = 0usize;
    let mut total_abs = Decimal::ZERO;
    let mut biggest_abs = Decimal::ZERO;
    let mut total_pnl = Decimal::ZERO;

    for position in positions {
        let pnl = position.cash_pnl;
        total_pnl += pnl;
        let abs = pnl.abs();
        total_abs += abs;
        if abs > biggest_abs {
            biggest_abs = abs;
        }
        if pnl > Decimal::ZERO {
            wins += 1;
            gross_wins += abs;
        } else if pnl < Decimal::ZERO {
            gross_losses += abs;
        }
        // Exactly-zero PnL counts as neither a win nor a loss - it is usually
        // an unfilled or dust position, and counting it either way skews a
        // small sample.
    }

    let denominator = Decimal::from(count);
    let win_rate = Decimal::from(wins) / denominator;

    let profit_factor = if gross_losses > Decimal::ZERO {
        Some(gross_wins / gross_losses)
    } else {
        // No losses at all. With a real sample this is implausible enough that
        // treating it as "infinitely good" would be the wrong call, so the
        // metric is undefined and the screen decides.
        None
    };

    let recent = &positions[..consistency_window.max(1).min(positions.len())];
    let recent_wins = recent.iter().filter(|p| p.cash_pnl > Decimal::ZERO).count();
    let consistency = if recent.is_empty() {
        Decimal::ZERO
    } else {
        Decimal::from(recent_wins) / Decimal::from(recent.len())
    };

    let single_trade_share = if total_abs > Decimal::ZERO {
        biggest_abs / total_abs
    } else {
        Decimal::ZERO
    };

    TraderStats {
        positions: count,
        win_rate,
        profit_factor,
        consistency,
        single_trade_share,
        total_pnl,
    }
}

/// Verdict on one candidate wallet.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Qualification {
    pub address: String,
    pub qualified: bool,
    /// Every gate the wallet failed, human-readable. Empty when qualified.
    pub failures: Vec<String>,
    pub stats: TraderStats,
}

/// Apply the screen to one leaderboard entry and its position history.
///
/// Every gate is evaluated (not short-circuited) so the rejection record shows
/// *all* the reasons - a wallet failing one gate is a near miss, one failing
/// four is not, and that difference is only visible if we check them all.
pub fn qualify(
    entry: &LeaderboardEntry,
    positions: &[DataPosition],
    screen: &TraderScreen,
) -> Qualification {
    let stats = compute_stats(positions, screen.consistency_window);
    let mut failures = Vec::new();

    if stats.positions < screen.min_positions {
        failures.push(format!(
            "only {} positions (need {})",
            stats.positions, screen.min_positions
        ));
    }
    if stats.win_rate < screen.min_win_rate {
        failures.push(format!(
            "win rate {}% < {}%",
            (stats.win_rate * dec!(100)).round_dp(0),
            (screen.min_win_rate * dec!(100)).round_dp(0)
        ));
    }
    if entry.pnl < screen.min_pnl_usd {
        failures.push(format!(
            "pnl ${} < ${}",
            entry.pnl.round_dp(0),
            screen.min_pnl_usd
        ));
    }
    match stats.profit_factor {
        Some(factor) if factor >= screen.min_profit_factor => {}
        Some(factor) => failures.push(format!(
            "profit factor {} < {}",
            factor.round_dp(2),
            screen.min_profit_factor
        )),
        // Undefined (no losing positions). With enough positions to have
        // passed the sample gate this is more likely a data artifact than a
        // perfect trader, so it does not pass.
        None => failures.push("profit factor undefined (no losing positions)".into()),
    }
    if stats.consistency < screen.min_consistency {
        failures.push(format!(
            "recent consistency {}% < {}%",
            (stats.consistency * dec!(100)).round_dp(0),
            (screen.min_consistency * dec!(100)).round_dp(0)
        ));
    }
    if stats.single_trade_share > screen.max_single_trade_share {
        failures.push(format!(
            "one-hit wonder: biggest position is {}% of total pnl (max {}%)",
            (stats.single_trade_share * dec!(100)).round_dp(0),
            (screen.max_single_trade_share * dec!(100)).round_dp(0)
        ));
    }

    Qualification {
        address: entry.address.to_ascii_lowercase(),
        qualified: failures.is_empty(),
        failures,
        stats,
    }
}

/// A sized order mirroring someone else's trade.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CopyOrder {
    pub source_trader: String,
    pub token_id: String,
    pub condition_id: String,
    pub side: String,
    /// Shares to trade.
    pub size: Decimal,
    /// Limit price after slippage padding.
    pub limit_price: Decimal,
    /// USD notional at the *source* price (what we're risking).
    pub notional_usd: Decimal,
}

/// Why a trade wasn't copied.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CopySkip {
    NotFollowed,
    /// Source trade too small to be a conviction signal.
    SourceTooSmall,
    WrongSide,
    /// Our share would land under the venue's minimum order.
    BelowVenueMinimum,
    /// The trade payload is unusable (no token, zero price).
    Unusable,
    /// Risk gate refused new exposure.
    RiskBlocked,
}

/// Size a copy of one observed trade, or explain why it was skipped.
///
/// `budget_usd` is the risk manager's allowance for this trade; the copy is
/// capped by it as well as by `max_size_per_trade_usd`.
pub fn size_copy(
    trade: &LiveTrade,
    followed: &HashSet<String>,
    config: &CopyConfig,
    budget_usd: Option<Decimal>,
) -> Result<CopyOrder, CopySkip> {
    if !followed.contains(&trade.trader.to_ascii_lowercase()) {
        return Err(CopySkip::NotFollowed);
    }
    if trade.asset.is_empty() || trade.price <= Decimal::ZERO || trade.size <= Decimal::ZERO {
        return Err(CopySkip::Unusable);
    }
    if !config.side_filter.is_empty() && trade.side != config.side_filter {
        return Err(CopySkip::WrongSide);
    }

    let source_value = trade.size * trade.price;
    if source_value < config.min_source_trade_usd {
        return Err(CopySkip::SourceTooSmall);
    }

    let mut copy_value = (source_value * config.size_scale).min(config.max_size_per_trade_usd);
    if let Some(budget) = budget_usd {
        if budget <= Decimal::ZERO {
            return Err(CopySkip::RiskBlocked);
        }
        copy_value = copy_value.min(budget);
    }
    // Skipping - rather than rounding up to - a sub-minimum copy matters:
    // rounding up would take more risk than the configuration allows.
    if copy_value < config.min_order_usd {
        return Err(CopySkip::BelowVenueMinimum);
    }

    // Pad in the direction that costs us: pay up to buy, accept less to sell.
    let limit_price = if trade.side == "SELL" {
        (trade.price * (Decimal::ONE - config.max_slippage)).max(dec!(0.001))
    } else {
        (trade.price * (Decimal::ONE + config.max_slippage)).min(dec!(0.999))
    };

    Ok(CopyOrder {
        source_trader: trade.trader.clone(),
        token_id: trade.asset.clone(),
        condition_id: trade.condition_id.clone(),
        side: trade.side.clone(),
        // Size in shares at the source price, so the notional we risk is the
        // value we budgeted regardless of the padding applied above.
        size: (copy_value / trade.price).round_dp(2),
        limit_price,
        notional_usd: copy_value,
    })
}

/// Rolling counters for the API/dashboard.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct CopyStats {
    pub followed_wallets: usize,
    pub screened: u64,
    pub rejected: u64,
    pub trades_seen: u64,
    pub trades_copied: u64,
    pub trades_skipped: u64,
    pub trades_failed: u64,
    pub notional_usd: Decimal,
}

/// Build the follow list: custom wallets (unconditional) plus every
/// leaderboard wallet that clears the screen.
pub async fn build_follow_list(
    data: &PolymarketDataApi,
    config: &CopyConfig,
    screen: &TraderScreen,
) -> anyhow::Result<(HashSet<String>, Vec<Qualification>)> {
    let mut followed: HashSet<String> = config
        .custom_wallets
        .iter()
        .map(|w| w.to_ascii_lowercase())
        .collect();

    // Pull twice `top_n` so the screen has room to reject without leaving us
    // following nobody.
    let entries = data
        .leaderboard(
            LeaderboardPeriod::parse(&config.period),
            config.top_n.saturating_mul(2).max(10),
            false,
        )
        .await
        .map_err(|e| anyhow::anyhow!("leaderboard fetch failed: {e}"))?;

    let mut verdicts = Vec::new();
    for entry in entries {
        if followed.contains(&entry.address) {
            continue;
        }
        let positions = match data.positions(&entry.address, 200).await {
            Ok(positions) => positions,
            // A wallet we can't read is one we can't screen - skip it rather
            // than follow it unscreened.
            Err(error) => {
                warn!(address = %entry.address, ?error, "copy: position fetch failed, skipping");
                continue;
            }
        };
        let verdict = qualify(&entry, &positions, screen);
        if verdict.qualified {
            followed.insert(verdict.address.clone());
        }
        verdicts.push(verdict);
        if followed.len() >= config.top_n + config.custom_wallets.len() {
            break;
        }
        // Be polite to the public API; it throttles aggressively.
        tokio::time::sleep(Duration::from_millis(200)).await;
    }

    Ok((followed, verdicts))
}

/// Background copy-trading runner.
///
/// Opt-in via `POLYMARKET_COPY_ENABLED`. Detection-only unless the operator
/// credentials plus `POLYMARKET_LIVE_ENABLED` and `POLYMARKET_COPY_LIVE_ENABLED`
/// are all present.
pub fn spawn_copy_trader(pg: PgClient, mut shutdown: watch::Receiver<bool>) {
    if !env_flag("POLYMARKET_COPY_ENABLED") {
        info!("polymarket copy trading disabled (POLYMARKET_COPY_ENABLED)");
        return;
    }
    let config = CopyConfig::from_env();
    let screen = TraderScreen::default();
    let live = crate::exchanges::polymarket_exec::PolymarketLiveConfig::from_env()
        .filter(|cfg| cfg.live_enabled && env_flag("POLYMARKET_COPY_LIVE_ENABLED"));

    tokio::spawn(async move {
        let data = PolymarketDataApi::new();
        // Only for its configured CLOB base URL.
        let exchange = crate::exchanges::PolymarketExchange::new();
        let feed = LiveFeed::connect();
        feed.subscribe(Subscription::all_trades());
        let mut events = feed.events();
        let mut risk = RiskManager::new(RiskConfig::from_env(), now_ms());
        let mut stats = CopyStats::default();
        let mut followed: HashSet<String> = HashSet::new();
        // Don't re-copy the same source fill if the feed repeats it.
        let mut seen: HashMap<String, i64> = HashMap::new();

        info!(
            live = live.is_some(),
            "polymarket copy trading started{}",
            if live.is_some() {
                " (LIVE)"
            } else {
                " (paper - no orders placed)"
            }
        );

        let mut refresh =
            tokio::time::interval(Duration::from_secs(config.refresh_minutes.max(5) * 60));
        refresh.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

        loop {
            tokio::select! {
                changed = shutdown.changed() => {
                    if changed.is_err() || *shutdown.borrow() {
                        feed.shutdown();
                        info!("polymarket copy trading shutting down");
                        return;
                    }
                }
                _ = refresh.tick() => {
                    match build_follow_list(&data, &config, &screen).await {
                        Ok((list, verdicts)) => {
                            stats.screened += verdicts.len() as u64;
                            stats.rejected +=
                                verdicts.iter().filter(|v| !v.qualified).count() as u64;
                            for verdict in verdicts.iter().filter(|v| !v.qualified) {
                                info!(
                                    address = %verdict.address,
                                    reasons = %verdict.failures.join(", "),
                                    "copy: wallet rejected by screen"
                                );
                            }
                            info!(count = list.len(), "copy: follow list refreshed");
                            stats.followed_wallets = list.len();
                            followed = list;
                        }
                        Err(error) => warn!(?error, "copy: follow list refresh failed"),
                    }
                }
                event = events.recv() => {
                    let Ok(LiveEvent::Trade(trade)) = event else { continue };
                    stats.trades_seen += 1;

                    // Drop repeats of the same fill (same wallet+token+ts).
                    let key = format!("{}:{}:{}", trade.trader, trade.asset, trade.timestamp_ms);
                    let now = now_ms();
                    if seen.contains_key(&key) {
                        continue;
                    }
                    seen.insert(key, now);
                    if seen.len() > 5_000 {
                        seen.retain(|_, ts| now - *ts < 3_600_000);
                    }

                    let gate = risk.can_trade(now);
                    let budget = if gate.is_allowed() {
                        risk.position_size_usd()
                    } else {
                        None
                    };

                    match size_copy(&trade, &followed, &config, budget) {
                        Ok(order) => {
                            info!(
                                source = %order.source_trader,
                                side = %order.side,
                                size = %order.size,
                                notional = %order.notional_usd,
                                "copy: mirroring trade"
                            );
                            if let Err(error) = pg
                                .record_polymarket_event(
                                    "smart_money",
                                    "copy_trade",
                                    &order.condition_id,
                                    trade.slug.as_deref(),
                                    Some(&order.side),
                                    Some(order.limit_price),
                                    Some(order.size),
                                    Some(order.notional_usd),
                                    live.is_none(),
                                    &serde_json::json!(&order),
                                )
                                .await
                            {
                                warn!(?error, "copy: failed to record event");
                            }

                            let Some(cfg) = live.as_ref() else {
                                stats.trades_copied += 1;
                                stats.notional_usd += order.notional_usd;
                                continue; // paper
                            };
                            match execute_copy(exchange.clob_base(), cfg, &order).await {
                                Ok(true) => {
                                    stats.trades_copied += 1;
                                    stats.notional_usd += order.notional_usd;
                                    risk.add_exposure(order.notional_usd);
                                }
                                Ok(false) => {
                                    stats.trades_skipped += 1;
                                    info!("copy: FOK unfilled");
                                }
                                Err(error) => {
                                    stats.trades_failed += 1;
                                    warn!(?error, "copy: order failed");
                                }
                            }
                        }
                        Err(CopySkip::NotFollowed) => {}
                        Err(reason) => {
                            stats.trades_skipped += 1;
                            tracing::debug!(?reason, "copy: trade skipped");
                        }
                    }
                }
            }
        }
    });
}

/// Place one copied order. Returns whether it filled.
async fn execute_copy(
    clob_base: &str,
    cfg: &crate::exchanges::polymarket_exec::PolymarketLiveConfig,
    order: &CopyOrder,
) -> anyhow::Result<bool> {
    use crate::exchanges::polymarket_exec::submit_clob_order;
    use crate::exchanges::polymarket_sign::ClobSide;

    let side = if order.side == "SELL" {
        ClobSide::Sell
    } else {
        ClobSide::Buy
    };
    let fill = submit_clob_order(
        clob_base,
        cfg,
        &order.token_id,
        side,
        order.limit_price,
        order.size,
        // Copy orders come off the public feed, which doesn't tell us whether
        // the market is neg-risk. Binary is the overwhelmingly common case;
        // a neg-risk market signed against the binary domain is rejected by
        // the venue rather than mis-filled.
        false,
        "FOK",
    )
    .await
    .map_err(|e| anyhow::anyhow!("copy order failed: {e}"))?;
    Ok(fill.matched)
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

    fn position(pnl: Decimal) -> DataPosition {
        DataPosition {
            condition_id: "0xabc".into(),
            asset: "111".into(),
            outcome: "Yes".into(),
            size: dec!(10),
            avg_price: dec!(0.5),
            current_price: dec!(0.5),
            cash_pnl: pnl,
            initial_value: dec!(5),
            current_value: dec!(5),
            redeemable: false,
            title: "t".into(),
            slug: "s".into(),
        }
    }

    /// `wins` winners of `win_size`, then `losses` losers of `loss_size`.
    fn history(
        wins: usize,
        win_size: Decimal,
        losses: usize,
        loss_size: Decimal,
    ) -> Vec<DataPosition> {
        let mut out: Vec<DataPosition> = (0..wins).map(|_| position(win_size)).collect();
        out.extend((0..losses).map(|_| position(-loss_size)));
        out
    }

    fn entry(pnl: Decimal) -> LeaderboardEntry {
        LeaderboardEntry {
            address: "0xTrader".into(),
            name: None,
            rank: 1,
            pnl,
            volume: dec!(10000),
            trade_count: 100,
        }
    }

    #[test]
    fn stats_on_an_empty_history_are_zero_not_perfect() {
        let stats = compute_stats(&[], 10);
        assert_eq!(stats.win_rate, Decimal::ZERO);
        assert_eq!(stats.profit_factor, None);
        assert_eq!(stats.positions, 0);
    }

    #[test]
    fn stats_compute_win_rate_and_profit_factor() {
        // 30 winners of $10, 10 losers of $10 -> 75% WR, PF 3.0.
        let stats = compute_stats(&history(30, dec!(10), 10, dec!(10)), 10);
        assert_eq!(stats.win_rate, dec!(0.75));
        assert_eq!(stats.profit_factor, Some(dec!(3)));
        assert_eq!(stats.total_pnl, dec!(200));
    }

    #[test]
    fn profit_factor_is_undefined_without_losses() {
        // Not "infinitely good" - undefined, so the screen can reject it.
        let stats = compute_stats(&history(40, dec!(10), 0, dec!(0)), 10);
        assert_eq!(stats.profit_factor, None);
        let verdict = qualify(
            &entry(dec!(5000)),
            &history(40, dec!(10), 0, dec!(0)),
            &TraderScreen::default(),
        );
        assert!(!verdict.qualified);
        assert!(
            verdict.failures.iter().any(|f| f.contains("undefined")),
            "got {:?}",
            verdict.failures
        );
    }

    #[test]
    fn zero_pnl_positions_count_as_neither_win_nor_loss() {
        let mut positions = history(3, dec!(10), 1, dec!(10));
        positions.push(position(Decimal::ZERO));
        let stats = compute_stats(&positions, 10);
        // 3 wins out of 5 positions - the flat one dilutes the rate but does
        // not add to gross wins or losses.
        assert_eq!(stats.win_rate, dec!(0.6));
        assert_eq!(stats.profit_factor, Some(dec!(3)));
    }

    #[test]
    fn quality_trader_passes_every_gate() {
        // 32 winners of $10, 8 losers of $5 -> WR 80%, PF 8.0, recent 10 all
        // winners, no single trade dominating.
        let positions = history(32, dec!(10), 8, dec!(5));
        let verdict = qualify(&entry(dec!(5000)), &positions, &TraderScreen::default());
        assert!(verdict.qualified, "rejected for: {:?}", verdict.failures);
        assert_eq!(verdict.address, "0xtrader", "address normalizes");
    }

    #[test]
    fn one_hit_wonder_is_rejected_despite_a_great_win_rate() {
        // 39 small winners + one enormous one: win rate is perfect-looking,
        // but 90% of the PnL came from a single position.
        let mut positions = history(39, dec!(1), 1, dec!(1));
        positions[0] = position(dec!(500));
        let verdict = qualify(&entry(dec!(5000)), &positions, &TraderScreen::default());
        assert!(!verdict.qualified);
        assert!(
            verdict
                .failures
                .iter()
                .any(|f| f.contains("one-hit wonder")),
            "got {:?}",
            verdict.failures
        );
    }

    #[test]
    fn recent_losing_form_is_rejected_even_with_good_lifetime_stats() {
        // Lifetime: 30 wins / 10 losses (75% WR, PF 3). But the *most recent*
        // 10 positions are all losses - the wallet is currently bleeding.
        let mut positions: Vec<DataPosition> = (0..10).map(|_| position(dec!(-5))).collect();
        positions.extend((0..30).map(|_| position(dec!(10))));
        let verdict = qualify(&entry(dec!(5000)), &positions, &TraderScreen::default());
        assert!(!verdict.qualified);
        assert!(
            verdict.failures.iter().any(|f| f.contains("consistency")),
            "got {:?}",
            verdict.failures
        );
    }

    #[test]
    fn thin_history_is_rejected_however_good_it_looks() {
        // 5 perfect trades is a coin flip, not an edge.
        let positions = history(5, dec!(100), 0, dec!(0));
        let verdict = qualify(&entry(dec!(5000)), &positions, &TraderScreen::default());
        assert!(!verdict.qualified);
        assert!(verdict.failures.iter().any(|f| f.contains("positions")));
    }

    #[test]
    fn small_leaderboard_pnl_is_rejected() {
        let positions = history(32, dec!(10), 8, dec!(5));
        let verdict = qualify(&entry(dec!(100)), &positions, &TraderScreen::default());
        assert!(!verdict.qualified);
        assert!(verdict.failures.iter().any(|f| f.contains("pnl")));
    }

    #[test]
    fn all_failures_are_reported_not_just_the_first() {
        // Thin history, bad win rate, tiny pnl, all at once.
        let positions = history(1, dec!(1), 9, dec!(10));
        let verdict = qualify(&entry(dec!(10)), &positions, &TraderScreen::default());
        assert!(!verdict.qualified);
        assert!(
            verdict.failures.len() >= 4,
            "expected every gate to be reported, got {:?}",
            verdict.failures
        );
    }

    // --- copy sizing -------------------------------------------------------

    fn trade(trader: &str, side: &str, size: Decimal, price: Decimal) -> LiveTrade {
        LiveTrade {
            trader: trader.into(),
            condition_id: "0xcond".into(),
            asset: "token-1".into(),
            outcome: "Yes".into(),
            side: side.into(),
            size,
            price,
            timestamp_ms: 1_700_000_000_000,
            slug: Some("market".into()),
        }
    }

    fn followed() -> HashSet<String> {
        HashSet::from(["0xwhale".to_string()])
    }

    #[test]
    fn copies_a_followed_trade_scaled_down() {
        let config = CopyConfig::default();
        // $100 of source flow x 0.1 scale = $10 of ours.
        let order = size_copy(
            &trade("0xwhale", "BUY", dec!(200), dec!(0.5)),
            &followed(),
            &config,
            None,
        )
        .expect("copies");
        assert_eq!(order.notional_usd, dec!(10));
        assert_eq!(order.size, dec!(20), "$10 at $0.50 = 20 shares");
        assert_eq!(
            order.limit_price,
            dec!(0.515),
            "3% slippage paid up on a buy"
        );
    }

    #[test]
    fn sell_slippage_pads_downward() {
        let order = size_copy(
            &trade("0xwhale", "SELL", dec!(200), dec!(0.5)),
            &followed(),
            &CopyConfig::default(),
            None,
        )
        .expect("copies");
        assert_eq!(order.limit_price, dec!(0.485), "accept less when selling");
    }

    #[test]
    fn unfollowed_wallets_are_ignored() {
        assert_eq!(
            size_copy(
                &trade("0xrandom", "BUY", dec!(200), dec!(0.5)),
                &followed(),
                &CopyConfig::default(),
                None
            ),
            Err(CopySkip::NotFollowed)
        );
    }

    #[test]
    fn trader_address_case_does_not_matter() {
        assert!(
            size_copy(
                &trade("0xWHALE", "BUY", dec!(200), dec!(0.5)),
                &followed(),
                &CopyConfig::default(),
                None
            )
            .is_ok()
        );
    }

    #[test]
    fn tiny_source_trades_are_not_conviction() {
        // $2.50 of source flow, below the $10 floor.
        assert_eq!(
            size_copy(
                &trade("0xwhale", "BUY", dec!(5), dec!(0.5)),
                &followed(),
                &CopyConfig::default(),
                None
            ),
            Err(CopySkip::SourceTooSmall)
        );
    }

    #[test]
    fn per_trade_cap_bounds_a_whale_sized_copy() {
        // $10,000 source x 0.1 = $1,000, capped at $15.
        let order = size_copy(
            &trade("0xwhale", "BUY", dec!(20000), dec!(0.5)),
            &followed(),
            &CopyConfig::default(),
            None,
        )
        .expect("copies");
        assert_eq!(order.notional_usd, dec!(15));
    }

    #[test]
    fn risk_budget_caps_the_copy_below_the_per_trade_cap() {
        let order = size_copy(
            &trade("0xwhale", "BUY", dec!(20000), dec!(0.5)),
            &followed(),
            &CopyConfig::default(),
            Some(dec!(4)),
        )
        .expect("copies");
        assert_eq!(order.notional_usd, dec!(4), "risk budget wins");
    }

    #[test]
    fn a_blocked_risk_gate_stops_the_copy() {
        assert_eq!(
            size_copy(
                &trade("0xwhale", "BUY", dec!(20000), dec!(0.5)),
                &followed(),
                &CopyConfig::default(),
                Some(Decimal::ZERO)
            ),
            Err(CopySkip::RiskBlocked)
        );
    }

    #[test]
    fn sub_minimum_copies_are_skipped_not_rounded_up() {
        // Rounding a $0.50 copy up to the $1 venue minimum would take twice
        // the intended risk.
        let config = CopyConfig {
            size_scale: dec!(0.001),
            min_source_trade_usd: dec!(1),
            ..Default::default()
        };
        assert_eq!(
            size_copy(
                &trade("0xwhale", "BUY", dec!(200), dec!(0.5)),
                &followed(),
                &config,
                None
            ),
            Err(CopySkip::BelowVenueMinimum)
        );
    }

    #[test]
    fn side_filter_is_respected() {
        let config = CopyConfig {
            side_filter: "BUY".into(),
            ..Default::default()
        };
        assert_eq!(
            size_copy(
                &trade("0xwhale", "SELL", dec!(200), dec!(0.5)),
                &followed(),
                &config,
                None
            ),
            Err(CopySkip::WrongSide)
        );
    }

    #[test]
    fn unusable_trade_payloads_are_rejected() {
        let mut no_token = trade("0xwhale", "BUY", dec!(200), dec!(0.5));
        no_token.asset = String::new();
        assert_eq!(
            size_copy(&no_token, &followed(), &CopyConfig::default(), None),
            Err(CopySkip::Unusable)
        );
        assert_eq!(
            size_copy(
                &trade("0xwhale", "BUY", dec!(200), Decimal::ZERO),
                &followed(),
                &CopyConfig::default(),
                None
            ),
            Err(CopySkip::Unusable)
        );
    }

    #[test]
    fn limit_price_stays_inside_the_zero_one_band() {
        // A trade at $0.99 padded 3% would exceed $1 - impossible on a
        // prediction market and an instant venue rejection.
        let order = size_copy(
            &trade("0xwhale", "BUY", dec!(200), dec!(0.99)),
            &followed(),
            &CopyConfig::default(),
            None,
        )
        .expect("copies");
        assert!(
            order.limit_price < Decimal::ONE,
            "got {}",
            order.limit_price
        );
    }
}
