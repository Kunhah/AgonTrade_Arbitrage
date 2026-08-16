//! Pure policy helpers for the same-venue stablecoin grid strategy.
//!
//! Keeping the calculations here makes the scanner, executor and tests use
//! the same definitions. None of these helpers claims a depeg is risk-free.

use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use serde::{Deserialize, Serialize};

use crate::domain::{BookLevel, OrderBookSnapshot};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DailyBar {
    pub timestamp_ms: i64,
    pub high: Decimal,
    pub low: Decimal,
    pub close: Decimal,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct HistoricalGridAssessment {
    pub history_days: usize,
    pub average_daily_range_bps: Decimal,
    /// Maker entry fee + taker exit fee + safety margin for one grid cycle.
    /// Echoed so the operator can see which cost the range was judged against.
    pub round_trip_cost_bps: Decimal,
    /// Average daily range left after one round trip is paid for. A pair that
    /// moves less than it costs to trade is not tradeable however stable it is.
    pub net_daily_range_bps: Decimal,
    /// Peg-breach run that is still open on the most recent bar. This is the
    /// abandonment rule: a pair currently sitting off peg.
    pub consecutive_below_peg_days: usize,
    pub consecutive_above_peg_days: usize,
    /// Worst breach run anywhere in the audited window. A pair that recovered
    /// from a three-week depeg still failed the peg discipline test once.
    pub max_consecutive_below_peg_days: usize,
    pub max_consecutive_above_peg_days: usize,
    pub support_levels: Vec<HistoricalSupport>,
    /// Days of history the support scan actually covered. Smaller than
    /// `history_days` because stale levels do not tell you where to bid today.
    pub support_window_days: usize,
    pub eligible: bool,
    pub rejection_reasons: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct HistoricalSupport {
    pub price: Decimal,
    pub touches: usize,
    /// Most recent bar that traded down into this level.
    pub last_touch_ms: i64,
}

/// Objective gates for the historical half of the strategy. Grouped so the
/// scanner, the executor and the tests cannot drift apart on argument order.
#[derive(Debug, Clone, Copy)]
pub struct HistoryGates {
    pub min_history_days: usize,
    pub min_daily_range_bps: Decimal,
    pub peg_floor: Decimal,
    pub peg_ceiling: Decimal,
    pub max_peg_breach_days: usize,
    pub min_support_levels: usize,
    /// Trailing window the support scan uses. The peg and range audits still
    /// read the whole series.
    pub support_lookback_days: usize,
    pub support_tolerance_bps: Decimal,
    pub min_support_touches: usize,
    /// Maker entry + taker exit + safety margin, in basis points.
    pub round_trip_cost_bps: Decimal,
    /// How much daily range must survive that cost.
    pub min_net_daily_range_bps: Decimal,
}

impl Default for HistoryGates {
    fn default() -> Self {
        Self {
            min_history_days: 365,
            min_daily_range_bps: dec!(25),
            peg_floor: dec!(0.99),
            peg_ceiling: dec!(1.01),
            max_peg_breach_days: 5,
            min_support_levels: 2,
            support_lookback_days: 90,
            support_tolerance_bps: dec!(10),
            min_support_touches: 2,
            round_trip_cost_bps: Decimal::ZERO,
            min_net_daily_range_bps: Decimal::ZERO,
        }
    }
}

/// Maximum support regions the scan reports. The method divides capital across
/// the levels it draws, and beyond four buckets each order is too small to
/// clear a venue's minimum notional.
const MAX_SUPPORT_LEVELS: usize = 4;

/// Evaluate the objective historical gates described by the strategy: enough
/// history, enough daily movement to clear the round-trip cost, repeated
/// support regions to bid into, and no persistent peg break.
pub fn assess_history(bars: &[DailyBar], gates: &HistoryGates) -> HistoricalGridAssessment {
    // Venues disagree on candle ordering and occasionally repeat a bar across
    // pages. Normalize once here so every downstream measurement (trailing peg
    // run, support recency) reads a real chronological series.
    let mut usable: Vec<&DailyBar> = bars
        .iter()
        .filter(|bar| bar.high > Decimal::ZERO && bar.low > Decimal::ZERO && bar.high >= bar.low)
        .collect();
    usable.sort_by_key(|bar| bar.timestamp_ms);
    usable.dedup_by_key(|bar| bar.timestamp_ms);

    let range_sum = usable.iter().fold(Decimal::ZERO, |sum, bar| {
        let midpoint = (bar.high + bar.low) / dec!(2);
        sum + (bar.high - bar.low) / midpoint * dec!(10_000)
    });
    let average_daily_range_bps = if usable.is_empty() {
        Decimal::ZERO
    } else {
        (range_sum / Decimal::from(usable.len() as u64)).round_dp(2)
    };
    let net_daily_range_bps = (average_daily_range_bps - gates.round_trip_cost_bps).round_dp(2);
    let consecutive_below_peg_days = trailing_days(&usable, |bar| bar.close < gates.peg_floor);
    let consecutive_above_peg_days = trailing_days(&usable, |bar| bar.close > gates.peg_ceiling);
    let max_consecutive_below_peg_days = longest_run(&usable, |bar| bar.close < gates.peg_floor);
    let max_consecutive_above_peg_days = longest_run(&usable, |bar| bar.close > gates.peg_ceiling);

    let support_window = gates.support_lookback_days.max(1).min(usable.len());
    let support_slice = &usable[usable.len() - support_window..];
    let support_levels = repeated_supports(
        support_slice,
        gates.support_tolerance_bps,
        gates.min_support_touches.max(2),
        MAX_SUPPORT_LEVELS,
    );

    let mut rejection_reasons = Vec::new();
    if usable.len() < gates.min_history_days {
        rejection_reasons.push(format!(
            "history_too_short:{}<{}",
            usable.len(),
            gates.min_history_days
        ));
    }
    if average_daily_range_bps < gates.min_daily_range_bps {
        rejection_reasons.push(format!(
            "daily_range_too_low:{}<{}bps",
            average_daily_range_bps, gates.min_daily_range_bps
        ));
    }
    if net_daily_range_bps < gates.min_net_daily_range_bps {
        rejection_reasons.push(format!(
            "daily_range_below_trading_cost:{}<{}bps_after_{}bps_round_trip",
            net_daily_range_bps, gates.min_net_daily_range_bps, gates.round_trip_cost_bps
        ));
    }
    if max_consecutive_below_peg_days > gates.max_peg_breach_days {
        rejection_reasons.push(format!(
            "peg_below_floor_for_{}_days",
            max_consecutive_below_peg_days
        ));
    }
    if max_consecutive_above_peg_days > gates.max_peg_breach_days {
        rejection_reasons.push(format!(
            "peg_above_ceiling_for_{}_days",
            max_consecutive_above_peg_days
        ));
    }
    if support_levels.len() < gates.min_support_levels {
        rejection_reasons.push(format!(
            "insufficient_repeated_supports:{}<{}",
            support_levels.len(),
            gates.min_support_levels
        ));
    }
    HistoricalGridAssessment {
        history_days: usable.len(),
        average_daily_range_bps,
        round_trip_cost_bps: gates.round_trip_cost_bps,
        net_daily_range_bps,
        consecutive_below_peg_days,
        consecutive_above_peg_days,
        max_consecutive_below_peg_days,
        max_consecutive_above_peg_days,
        support_levels,
        support_window_days: support_slice.len(),
        eligible: rejection_reasons.is_empty(),
        rejection_reasons,
    }
}

/// Group daily lows into price regions the market repeatedly defended. Sorting
/// first makes the clustering independent of the order candles arrived in: a
/// cluster is a run of lows within `tolerance_bps` of its own floor.
fn repeated_supports(
    bars: &[&DailyBar],
    tolerance_bps: Decimal,
    min_touches: usize,
    max_levels: usize,
) -> Vec<HistoricalSupport> {
    let mut lows: Vec<(Decimal, i64)> = bars
        .iter()
        .filter(|bar| bar.low > Decimal::ZERO)
        .map(|bar| (bar.low, bar.timestamp_ms))
        .collect();
    lows.sort_by_key(|(low, _)| *low);

    struct Cluster {
        floor: Decimal,
        sum: Decimal,
        touches: usize,
        last_touch_ms: i64,
    }
    let mut clusters: Vec<Cluster> = Vec::new();
    for (low, timestamp_ms) in lows {
        match clusters.last_mut() {
            Some(cluster)
                if (low - cluster.floor) / cluster.floor * dec!(10_000) <= tolerance_bps =>
            {
                cluster.sum += low;
                cluster.touches += 1;
                cluster.last_touch_ms = cluster.last_touch_ms.max(timestamp_ms);
            }
            _ => clusters.push(Cluster {
                floor: low,
                sum: low,
                touches: 1,
                last_touch_ms: timestamp_ms,
            }),
        }
    }
    clusters.retain(|cluster| cluster.touches >= min_touches);
    // Strongest regions first for the budget, then presented peg-downwards so
    // the operator reads them the way they would be laid out on a chart.
    clusters.sort_by(|a, b| b.touches.cmp(&a.touches).then_with(|| b.floor.cmp(&a.floor)));
    clusters.truncate(max_levels);
    let mut levels = clusters
        .into_iter()
        .map(|cluster| HistoricalSupport {
            price: (cluster.sum / Decimal::from(cluster.touches as u64)).round_dp(8),
            touches: cluster.touches,
            last_touch_ms: cluster.last_touch_ms,
        })
        .collect::<Vec<_>>();
    levels.sort_by_key(|level| std::cmp::Reverse(level.price));
    levels
}

fn trailing_days<F>(bars: &[&DailyBar], predicate: F) -> usize
where
    F: Fn(&DailyBar) -> bool,
{
    bars.iter().rev().take_while(|bar| predicate(bar)).count()
}

fn longest_run<F>(bars: &[&DailyBar], predicate: F) -> usize
where
    F: Fn(&DailyBar) -> bool,
{
    let mut longest = 0;
    let mut current = 0;
    for bar in bars {
        if predicate(bar) {
            current += 1;
            longest = longest.max(current);
        } else {
            current = 0;
        }
    }
    longest
}

#[derive(Debug, Clone, PartialEq)]
pub struct LiveGridPrices {
    /// Post-only bid one tick in front of the selected buy wall.
    pub entry_price: Decimal,
    /// Exit one tick before the selected sell wall.
    pub exit_price: Decimal,
    pub buy_wall_price: Decimal,
    pub sell_wall_price: Decimal,
}

/// Find exceptional notional walls relative to the median level. The entry is
/// one tick above a bid wall and the exit is one tick below an ask wall. A wall
/// is not accepted unless both prices remain passive and the exit clears fees.
///
/// `bucket` is how many grid levels are already holding inventory. Each new
/// level steps down to the next wall below, which is what makes this a grid
/// rather than the same order posted repeatedly at the best wall: capital is
/// spread across distinct supports so one of them can be working while another
/// waits. When the book has no further qualifying wall, no order is placed -
/// doubling up on a level that is already filled is not a second entry.
pub fn select_live_grid_prices(
    book: &OrderBookSnapshot,
    tick: Decimal,
    wall_multiple: Decimal,
    min_wall_notional: Decimal,
    min_round_trip_edge_bps: Decimal,
    bucket: usize,
) -> Option<LiveGridPrices> {
    if tick <= Decimal::ZERO || book.bids.is_empty() || book.asks.is_empty() {
        return None;
    }
    let bid_median = median_notional(&book.bids)?;
    let ask_median = median_notional(&book.asks)?;
    let bid_threshold = (bid_median * wall_multiple).max(min_wall_notional);
    let ask_threshold = (ask_median * wall_multiple).max(min_wall_notional);
    let best_ask = book.best_ask()?;

    let buy_wall = book
        .bids
        .iter()
        .filter(|level| level.price * level.quantity >= bid_threshold)
        .filter(|level| level.price + tick < best_ask)
        .nth(bucket)?;
    let entry_price = buy_wall.price + tick;
    let required_exit = entry_price * (Decimal::ONE + min_round_trip_edge_bps / dec!(10_000));
    let sell_wall = book
        .asks
        .iter()
        .filter(|level| level.price * level.quantity >= ask_threshold)
        .find(|level| level.price - tick > required_exit)?;
    Some(LiveGridPrices {
        entry_price,
        exit_price: sell_wall.price - tick,
        buy_wall_price: buy_wall.price,
        sell_wall_price: sell_wall.price,
    })
}

fn median_notional(levels: &[BookLevel]) -> Option<Decimal> {
    let mut notionals: Vec<Decimal> = levels
        .iter()
        .filter(|level| level.price > Decimal::ZERO && level.quantity > Decimal::ZERO)
        .map(|level| level.price * level.quantity)
        .collect();
    if notionals.is_empty() {
        return None;
    }
    notionals.sort_unstable();
    Some(notionals[notionals.len() / 2])
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::domain::{ExchangeId, Symbol};
    use std::time::Instant;

    const DAY_MS: i64 = 86_400_000;

    fn gates() -> HistoryGates {
        HistoryGates::default()
    }

    /// A bar that swings ~50 bps around the peg, i.e. the movement the method
    /// is looking for, with the daily low parked on `support`.
    fn moving_bar(day: i64, support: Decimal, close: Decimal) -> DailyBar {
        DailyBar {
            timestamp_ms: day * DAY_MS,
            high: support + dec!(0.005),
            low: support,
            close,
        }
    }

    fn healthy_year() -> Vec<DailyBar> {
        (0..365)
            .map(|day| {
                let support = match day % 3 {
                    0 => dec!(0.995),
                    1 => dec!(0.997),
                    _ => dec!(0.999),
                };
                moving_bar(day, support, dec!(1))
            })
            .collect()
    }

    #[test]
    fn healthy_year_passes_every_gate() {
        let result = assess_history(&healthy_year(), &gates());
        assert!(result.eligible, "{:?}", result.rejection_reasons);
        assert_eq!(result.history_days, 365);
        assert_eq!(result.support_window_days, 90);
        assert_eq!(result.support_levels.len(), 3);
        // Reported peg-downwards, so the shallowest support reads first.
        assert_eq!(result.support_levels[0].price, dec!(0.999));
    }

    #[test]
    fn history_rejects_six_day_depeg_and_quiet_market() {
        let bars = (0..365)
            .map(|day| DailyBar {
                timestamp_ms: day * DAY_MS,
                high: dec!(1.0001),
                low: dec!(0.9999),
                close: if day >= 359 { dec!(0.98) } else { dec!(1) },
            })
            .collect::<Vec<_>>();
        let result = assess_history(&bars, &gates());
        assert!(!result.eligible);
        assert_eq!(result.consecutive_below_peg_days, 6);
        assert_eq!(result.max_consecutive_below_peg_days, 6);
        assert!(result.rejection_reasons.iter().any(|r| r.starts_with("daily_range_too_low")));
    }

    #[test]
    fn a_recovered_depeg_still_fails_the_peg_discipline_gate() {
        // Twenty days under 0.99 six months ago, back on peg ever since. The
        // trailing run is clean, so only the whole-window audit can catch it.
        let mut bars = healthy_year();
        for bar in bars.iter_mut().skip(180).take(20) {
            bar.close = dec!(0.95);
        }
        let result = assess_history(&bars, &gates());
        assert_eq!(result.consecutive_below_peg_days, 0);
        assert_eq!(result.max_consecutive_below_peg_days, 20);
        assert!(!result.eligible);
        assert!(
            result
                .rejection_reasons
                .iter()
                .any(|reason| reason == "peg_below_floor_for_20_days")
        );
    }

    #[test]
    fn movement_that_does_not_clear_the_round_trip_cost_is_rejected() {
        // ~50 bps of daily range is plenty in the abstract, but not against a
        // venue charging 30 bps per side.
        let mut costly = gates();
        costly.round_trip_cost_bps = dec!(60);
        costly.min_net_daily_range_bps = dec!(10);
        let result = assess_history(&healthy_year(), &costly);
        assert!(!result.eligible);
        assert!(result.net_daily_range_bps < Decimal::ZERO);
        assert!(
            result
                .rejection_reasons
                .iter()
                .any(|reason| reason.starts_with("daily_range_below_trading_cost"))
        );
    }

    #[test]
    fn supports_come_from_the_recent_window_not_last_years_regime() {
        // Old regime sat at 0.95; the pair has traded 0.99-1.00 for a quarter.
        let mut bars = healthy_year();
        for bar in bars.iter_mut().take(200) {
            bar.low = dec!(0.95);
            bar.high = dec!(0.955);
        }
        let result = assess_history(&bars, &gates());
        assert!(
            result
                .support_levels
                .iter()
                .all(|support| support.price > dec!(0.99)),
            "stale 0.95 regime leaked into today's levels: {:?}",
            result.support_levels
        );
    }

    #[test]
    fn out_of_order_and_duplicated_candles_are_normalized() {
        let mut bars = healthy_year();
        bars.reverse();
        bars.push(bars[0].clone());
        let result = assess_history(&bars, &gates());
        assert_eq!(result.history_days, 365);
        assert!(result.eligible, "{:?}", result.rejection_reasons);
    }

    #[test]
    fn selects_prices_in_front_of_real_walls() {
        let book = OrderBookSnapshot {
            exchange: ExchangeId::new("venue"),
            symbol: Symbol::new("PYUSD/USDT"),
            bids: vec![
                BookLevel { price: dec!(0.9970), quantity: dec!(100) },
                BookLevel { price: dec!(0.9960), quantity: dec!(100) },
                BookLevel { price: dec!(0.9950), quantity: dec!(10000) },
            ],
            asks: vec![
                BookLevel { price: dec!(0.9972), quantity: dec!(100) },
                BookLevel { price: dec!(0.9980), quantity: dec!(100) },
                BookLevel { price: dec!(0.9990), quantity: dec!(10000) },
            ],
            observed_at: Instant::now(),
        };
        let prices =
            select_live_grid_prices(&book, dec!(0.0001), dec!(3), dec!(1000), dec!(10), 0).unwrap();
        assert_eq!(prices.entry_price, dec!(0.9951));
        assert_eq!(prices.exit_price, dec!(0.9989));
    }

    #[test]
    fn each_filled_bucket_steps_down_to_the_next_support() {
        let book = OrderBookSnapshot {
            exchange: ExchangeId::new("venue"),
            symbol: Symbol::new("PYUSD/USDT"),
            bids: vec![
                BookLevel { price: dec!(0.9970), quantity: dec!(100) },
                BookLevel { price: dec!(0.9968), quantity: dec!(100) },
                BookLevel { price: dec!(0.9966), quantity: dec!(100) },
                BookLevel { price: dec!(0.9960), quantity: dec!(10000) },
                BookLevel { price: dec!(0.9950), quantity: dec!(10000) },
            ],
            asks: vec![
                BookLevel { price: dec!(0.9972), quantity: dec!(100) },
                BookLevel { price: dec!(0.9974), quantity: dec!(100) },
                BookLevel { price: dec!(0.9976), quantity: dec!(100) },
                BookLevel { price: dec!(0.9990), quantity: dec!(10000) },
            ],
            observed_at: Instant::now(),
        };
        let at = |bucket| {
            select_live_grid_prices(&book, dec!(0.0001), dec!(3), dec!(1000), dec!(10), bucket)
        };
        assert_eq!(at(0).unwrap().entry_price, dec!(0.9961));
        assert_eq!(at(1).unwrap().entry_price, dec!(0.9951));
        // Only two walls exist, so a third bucket does not double up on one.
        assert!(at(2).is_none());
    }
}
