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
    /// Largest low-to-*later*-high move in the recent window, in bps of the
    /// low. Reported, not gated: the best swing in a quarter is an anecdote.
    /// See [`max_forward_swing_bps`].
    pub max_forward_swing_bps: Decimal,
    /// The swing available on a *typical* bar within the hold horizon. This is
    /// the statistic the movement gates actually judge, and the one plain
    /// high-minus-low cannot express - see [`typical_forward_swing_bps`].
    pub typical_forward_swing_bps: Decimal,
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
    /// Minimum *typical* forward swing, in bps. Zero disables the gate. See
    /// [`typical_forward_swing_bps`] for why this is a different question from
    /// average daily range: a coin that slid 200 bps once and stopped has a fat
    /// average range and nothing to sell into.
    pub min_forward_swing_bps: Decimal,
    /// How many bars forward the typical swing may look for its exit. This is
    /// the hold horizon expressed in bars - three days by default, matching
    /// `DelayedExitConfig::stablecoin_max_hold_secs` - so the audit asks the
    /// same question the executor will: can I sell this before I give up on it?
    pub forward_swing_horizon_days: usize,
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
            min_forward_swing_bps: Decimal::ZERO,
            forward_swing_horizon_days: 3,
        }
    }
}

/// The largest low-to-*later*-high move contained in a chronological series of
/// `(high, low)` observations, in bps of the low it starts from.
///
/// This exists because plain high-minus-low answers the wrong question, and
/// answering the wrong question is what kept the grid out of markets it should
/// have traded and inside markets it should not have.
///
/// A grid earns the distance between where it bought and where it later sold.
/// High-minus-low cannot tell those apart from their opposite: a stablecoin that
/// slid 40 bps and stayed there reports exactly the same 40 bps "range" as one
/// that swung 40 bps ten times, and the dead one usually looks *better* because
/// its book is calmer. Scanning newest-to-oldest and carrying the highest high
/// seen *at or after* each observation asks the question the strategy depends
/// on instead: from this low, did the market subsequently trade back up, and how
/// far? A one-way slide scores only its own intra-observation ranges, because
/// every high after its low is beneath it. An oscillation scores the full swing.
///
/// The same-observation high counts. Over a daily bar the ordering inside the
/// day is unknowable, and a stablecoin printing a 40 bps high-low on one day is
/// oscillating by any honest reading; over a live sampling bucket the two ends
/// are both prices the venue really quoted within the bucket.
///
/// Denominated in the low because the low is what a grid buys at, so the figure
/// is the gain on capital actually deployed rather than a fraction of a price
/// the strategy never pays.
pub fn max_forward_swing_bps(series: &[(Decimal, Decimal)]) -> Decimal {
    let mut best = Decimal::ZERO;
    // Highest high at or after the observation currently being examined.
    let mut peak = Decimal::ZERO;
    for (high, low) in series.iter().rev() {
        if *high > peak {
            peak = *high;
        }
        if *low > Decimal::ZERO && peak > *low {
            best = best.max((peak - *low) / *low * dec!(10_000));
        }
    }
    best
}

/// The forward swing available on a *typical* bar, in bps: for each
/// observation, how far above its low the market traded within the next
/// `horizon` observations, taken as the median across the series.
///
/// [`max_forward_swing_bps`] says how big the best round trip in the window
/// was. That is the right number to *report* and the wrong one to gate on, and
/// the difference is not academic. Over ninety days Binance's USDC/USDT - the
/// tightest, least tradeable stablecoin market there is - shows a 213 bps
/// maximum forward swing, all of it one anomalous session; its typical
/// three-day swing is 5.9 bps, which is the truth about that market. Gating on
/// the maximum would admit any pair that had one exciting day per quarter.
///
/// The horizon is what makes the statistic answer the strategy's own question.
/// A grid rests a bid, waits, and sells; it is not asking "did this pair ever
/// recover" but "if I buy today's low, can I expect to sell higher before my
/// hold horizon runs out". So the swing is measured forward a bounded number of
/// bars, and the median across bars turns it from an anecdote into a rate. On
/// Bybit's TUSD/USDT that reads 42 bps at a three-day horizon against an
/// average daily range of 23 - the gap between the two is the whole reason this
/// exists, because the mean is dragged down by exactly the flat days a grid
/// spends waiting rather than losing.
pub fn typical_forward_swing_bps(series: &[(Decimal, Decimal)], horizon: usize) -> Decimal {
    if series.is_empty() {
        return Decimal::ZERO;
    }
    let horizon = horizon.max(1);
    let mut swings: Vec<Decimal> = Vec::with_capacity(series.len());
    for (index, (_, low)) in series.iter().enumerate() {
        if *low <= Decimal::ZERO {
            continue;
        }
        let end = (index + horizon).min(series.len());
        let peak = series[index..end]
            .iter()
            .map(|(high, _)| *high)
            .fold(Decimal::ZERO, Decimal::max);
        swings.push(if peak > *low {
            (peak - *low) / *low * dec!(10_000)
        } else {
            Decimal::ZERO
        });
    }
    if swings.is_empty() {
        return Decimal::ZERO;
    }
    swings.sort();
    swings[swings.len() / 2]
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
    // Measured over the same recent window as the supports, and for the same
    // reason: this is a "what can I earn here today" statistic, and a swing the
    // coin made last spring says nothing about where to bid this week.
    let forward_series: Vec<(Decimal, Decimal)> = support_slice
        .iter()
        .map(|bar| (bar.high, bar.low))
        .collect();
    let max_forward_swing_bps = max_forward_swing_bps(&forward_series).round_dp(2);
    let typical_forward_swing_bps =
        typical_forward_swing_bps(&forward_series, gates.forward_swing_horizon_days).round_dp(2);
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
    // Both movement gates ask one question - does this market move far enough
    // to pay for a cycle - and the *mean* daily range answers it badly for the
    // markets a grid is best at. A pair that sits perfectly still for four days
    // and then travels 40 bps has a mean daily range in the low twenties and a
    // capturable move of forty; the mean is dragged down by exactly the quiet
    // days during which a grid is happily waiting with a bid resting. Bybit's
    // TUSD/USDT reads 23 bps average against a 25 bps round trip - "does not
    // clear its own costs" - while its low-to-later-high swing is 60. A grid
    // does not need every day to pay, it needs the swing to exist.
    //
    // So each gate takes the better of the two readings. The swing is not the
    // softer test in general - it is the stricter one on a coin that repriced
    // once and stopped, which is where a fat average range is most misleading -
    // and both numbers are reported either way.
    let tradeable_range_bps = average_daily_range_bps.max(typical_forward_swing_bps);
    let net_tradeable_range_bps = (tradeable_range_bps - gates.round_trip_cost_bps).round_dp(2);
    if tradeable_range_bps < gates.min_daily_range_bps {
        rejection_reasons.push(format!(
            "range_too_low:{}avg/{}swing<{}bps",
            average_daily_range_bps, typical_forward_swing_bps, gates.min_daily_range_bps
        ));
    }
    if net_tradeable_range_bps < gates.min_net_daily_range_bps {
        rejection_reasons.push(format!(
            "range_below_trading_cost:{}<{}bps_after_{}bps_round_trip",
            net_tradeable_range_bps, gates.min_net_daily_range_bps, gates.round_trip_cost_bps
        ));
    }
    // A completed historical depeg is context for the operator, not an open
    // risk. Pause the strategy only while the pair still remains outside the
    // band for too long; otherwise recovered recurring-range markets vanish.
    if consecutive_below_peg_days > gates.max_peg_breach_days {
        rejection_reasons.push(format!(
            "peg_below_floor_for_{}_days",
            consecutive_below_peg_days
        ));
    }
    if consecutive_above_peg_days > gates.max_peg_breach_days {
        rejection_reasons.push(format!(
            "peg_above_ceiling_for_{}_days",
            consecutive_above_peg_days
        ));
    }
    // Average daily range says how much a pair *wobbles*; this says whether the
    // wobble ever came back up. A coin that repriced once and went quiet passes
    // the first and fails this, which is the correct verdict for a grid.
    if typical_forward_swing_bps < gates.min_forward_swing_bps {
        rejection_reasons.push(format!(
            "no_round_trip_swing:{}<{}bps",
            typical_forward_swing_bps, gates.min_forward_swing_bps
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
        max_forward_swing_bps,
        typical_forward_swing_bps,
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
    clusters.sort_by(|a, b| {
        b.touches
            .cmp(&a.touches)
            .then_with(|| b.floor.cmp(&a.floor))
    });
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

/// Why a live book could not arm a grid order, carrying the numbers that
/// distinguish the causes.
///
/// A bare "no wall pair found" is the wrong answer to give an operator asking
/// why a bot has been flat: it cannot separate "this venue's book is too thin to
/// ever hold a wall" from "the walls are there but the range between them does
/// not cover the round trip" from "this level is already filled". Those need
/// three different responses - change venue, change pair, or nothing at all -
/// and telling them apart from the outside took days.
#[derive(Debug, Clone, PartialEq)]
pub enum GridReject {
    /// One or both sides of the book were empty or unusable.
    NoBook,
    /// No bid level carried wall-sized notional at this grid level.
    NoBuyWall {
        /// How many bids qualified - `0` means the book never holds a wall this
        /// big, while `n <= bucket` means the earlier levels are already filled.
        qualifying: usize,
        bucket: usize,
        threshold_notional: Decimal,
    },
    /// Every qualifying support sat further below the reference than the cap.
    BuyWallTooDeep {
        deepest_allowed_bps: Decimal,
        nearest_discount_bps: Decimal,
    },
    /// A support was found but nothing above it clears the round trip. This is
    /// the honest "the range does not pay" answer, and the numbers say by how
    /// much.
    NoSellWall {
        entry_price: Decimal,
        required_exit: Decimal,
        best_wall_price: Option<Decimal>,
        round_trip_bps: Decimal,
        threshold_notional: Decimal,
    },
}

impl std::fmt::Display for GridReject {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NoBook => write!(f, "live L2 book was empty or unusable"),
            Self::NoBuyWall {
                qualifying,
                bucket,
                threshold_notional,
            } if *qualifying == 0 => write!(
                f,
                "no bid level carries the {threshold_notional} wall notional \
                 required (grid level {})",
                bucket + 1
            ),
            Self::NoBuyWall {
                qualifying, bucket, ..
            } => write!(
                f,
                "only {qualifying} support wall(s) in book, and the first {bucket} \
                 already hold inventory (grid level {})",
                bucket + 1
            ),
            Self::BuyWallTooDeep {
                deepest_allowed_bps,
                nearest_discount_bps,
            } => write!(
                f,
                "nearest support sits {nearest_discount_bps} bps under the reference, \
                 past the {deepest_allowed_bps} bps cap (reads as a crash bid)"
            ),
            Self::NoSellWall {
                entry_price,
                required_exit,
                best_wall_price: Some(best),
                round_trip_bps,
                ..
            } => write!(
                f,
                "support at {entry_price} needs resistance above {required_exit} to \
                 clear a {round_trip_bps} bps round trip; best wall is only {best}"
            ),
            Self::NoSellWall {
                entry_price,
                required_exit,
                best_wall_price: None,
                round_trip_bps,
                threshold_notional,
            } => write!(
                f,
                "support at {entry_price} needs resistance above {required_exit} to clear \
                 a {round_trip_bps} bps round trip, but no ask level carries the \
                 {threshold_notional} wall notional required"
            ),
        }
    }
}

/// Everything the live wall selector needs besides the book itself.
///
/// Grouped for the same reason [`HistoryGates`] is: the selector reached ten
/// parameters, seven of them `Decimal`, and three of those seven are prices or
/// notionals that would still typecheck if two were transposed. A caller that
/// swapped `min_round_trip_edge_bps` and `max_reachable_move_bps` would get a
/// bot that silently aimed at the wrong wall, and nothing would say so.
#[derive(Debug, Clone, Copy)]
pub struct LiveGridGates {
    /// The venue's real minimum price increment. A wrong tick puts the order on
    /// the wrong side of the wall it was meant to front.
    pub tick: Decimal,
    /// Multiple of median L2 notional that makes a level "exceptional".
    pub wall_multiple: Decimal,
    /// Configured absolute wall floor, in quote currency. Bounded by
    /// `order_notional` - see [`effective_wall_floor`].
    pub min_wall_notional: Decimal,
    /// What this bucket is about to trade, in quote currency. Zero keeps the
    /// configured floor verbatim.
    pub order_notional: Decimal,
    /// The resistance this pair is aiming at - its own recent high.
    pub entry_reference: Decimal,
    /// How far under the reference a support may sit and still be a grid level
    /// rather than a crash bid. Doubles as the ceiling on what counts as this
    /// market's resistance.
    pub max_entry_discount_bps: Decimal,
    /// Maker entry + taker exit + safety + slippage + the configured minimum
    /// edge: what one cycle must clear before the first cent of profit.
    pub min_round_trip_edge_bps: Decimal,
    /// How far this pair has recently travelled and come back. Selects *among*
    /// profitable resistances rather than gating them; zero takes the highest
    /// profitable wall on the book unconditionally.
    pub max_reachable_move_bps: Decimal,
}

/// Find exceptional notional walls relative to the median level. The entry is
/// one tick above a bid wall and the exit is one tick below an ask wall. A wall
/// is not accepted unless both prices remain passive and the exit clears fees.
///
/// Some otherwise usable stablecoin books are shallow but orderly: their real
/// resistance is a few thousand dollars deep, while a 3x-median test finds no
/// *exceptional* level at all. In that case the caller's absolute
/// `min_wall_notional` is the explicit liquidity policy, so we fall back to a
/// passive, in-band level meeting that floor. This is deliberately not applied
/// to the first strict match: exceptional walls remain preferred. The existing
/// price-band filter keeps parked far-away asks from becoming a fallback wall.
///
/// `bucket` is how many grid levels are already holding inventory. Each new
/// level steps down to the next wall below, which is what makes this a grid
/// rather than the same order posted repeatedly at the best wall: capital is
/// spread across distinct supports so one of them can be working while another
/// waits. When the book has no further qualifying wall, no order is placed -
/// doubling up on a level that is already filled is not a second entry.
///
/// `order_notional` is what this bucket is actually about to trade, in quote
/// currency, and it bounds `min_wall_notional` from above. See
/// [`effective_wall_floor`]: an absolute floor written for one venue silently
/// makes every thinner venue permanently untradeable, which is not a policy
/// anyone chose. Pass zero to keep the configured floor verbatim.
///
/// `max_reachable_move_bps` is how far this pair has recently travelled and
/// come back (see `aggregator::QuoteLevel::observed_range_bps`). It selects
/// *among* profitable resistances rather than gating them: the highest wall
/// inside that reach is chosen, so the grid aims at the biggest move the market
/// has actually demonstrated instead of the smallest one that clears fees. Pass
/// zero to take the highest profitable wall on the book unconditionally.
pub fn select_live_grid_prices(
    book: &OrderBookSnapshot,
    gates: &LiveGridGates,
    bucket: usize,
) -> Result<LiveGridPrices, GridReject> {
    let LiveGridGates {
        tick,
        wall_multiple,
        min_wall_notional,
        order_notional,
        entry_reference,
        max_entry_discount_bps,
        min_round_trip_edge_bps,
        max_reachable_move_bps,
    } = *gates;
    if tick <= Decimal::ZERO || book.bids.is_empty() || book.asks.is_empty() {
        return Err(GridReject::NoBook);
    }
    let min_wall_notional = effective_wall_floor(min_wall_notional, order_notional);
    // Ceiling on what still counts as this market's resistance, mirroring the
    // `max_entry_discount_bps` floor the entry side already applies downward.
    //
    // Without it the ask side has no sanity bound at all, and unlike the bid
    // side it desperately needs one: a wall is measured as price x quantity, so
    // a *high* price inflates the measurement. Real venue books carry parked
    // junk limit orders far above the market - Bybit's TUSD/USDT book has ten
    // units offered at 4999 - and ten units at 4999 scores as a $50k wall while
    // every genuine level near par, capped around $9k, fails the same bar. The
    // selector would then hand back an exit price of 4998.9999 on a dollar
    // stablecoin, reporting 50 million bps of edge. That number is not merely
    // wrong on the dashboard: it becomes the held position's exit target, which
    // floors its breakeven, so the position could never voluntarily sell.
    //
    // A low bid price cannot manufacture a wall the same way (it shrinks the
    // notional), and deep bids are already excluded by the discount cap, which
    // is why only this direction was missing a bound.
    let band_high = if entry_reference > Decimal::ZERO {
        Some(entry_reference * (Decimal::ONE + max_entry_discount_bps / dec!(10_000)))
    } else {
        None
    };
    let in_band_ask = |level: &&BookLevel| band_high.is_none_or(|high| level.price <= high);
    let plausible_asks: Vec<&BookLevel> = book.asks.iter().filter(in_band_ask).collect();
    // Medians are the depth statistic every threshold is scaled from, so the
    // junk has to be gone before they are taken, not merely skipped afterwards.
    let ask_notionals: Vec<BookLevel> = plausible_asks
        .iter()
        .map(|level| (*level).clone())
        .collect();
    let (Some(bid_median), Some(ask_median), Some(best_ask)) = (
        median_notional(&book.bids),
        median_notional(&ask_notionals),
        book.best_ask(),
    ) else {
        return Err(GridReject::NoBook);
    };
    let bid_threshold = (bid_median * wall_multiple).max(min_wall_notional);
    let ask_threshold = (ask_median * wall_multiple).max(min_wall_notional);

    let discount_of = |price: Decimal| {
        if entry_reference <= Decimal::ZERO {
            Decimal::ZERO
        } else {
            ((entry_reference - (price + tick)) / entry_reference) * dec!(10_000)
        }
    };
    let strict_passive_walls: Vec<&BookLevel> = book
        .bids
        .iter()
        .filter(|level| level.price * level.quantity >= bid_threshold)
        .filter(|level| level.price + tick < best_ask)
        .collect();
    let soft_passive_walls: Vec<&BookLevel> = book
        .bids
        .iter()
        .filter(|level| level.price * level.quantity >= min_wall_notional)
        .filter(|level| level.price + tick < best_ask)
        .collect();
    // How far *below* the reference a support may sit and still be a grid level
    // rather than a crash bid. There is deliberately no matching lower bound:
    // requiring a support to be some minimum depth under the reference is a
    // depeg test, and it is what kept this strategy flat. A stablecoin holding
    // 0.9990-1.0005 is the ideal grid pair and never has a wall tens of basis
    // points beneath anything - what makes its support worth bidding is that the
    // resistance above clears the round trip, which the sell-wall search below
    // is what actually decides.
    let strict_in_band: Vec<&BookLevel> = strict_passive_walls
        .iter()
        .copied()
        .filter(|level| discount_of(level.price) <= max_entry_discount_bps)
        .collect();
    let soft_in_band: Vec<&BookLevel> = soft_passive_walls
        .iter()
        .copied()
        .filter(|level| discount_of(level.price) <= max_entry_discount_bps)
        .collect();
    if strict_in_band.is_empty() && soft_in_band.is_empty() && !soft_passive_walls.is_empty() {
        let nearest = soft_passive_walls
            .iter()
            .map(|level| discount_of(level.price))
            .min()
            .unwrap_or_default();
        return Err(GridReject::BuyWallTooDeep {
            deepest_allowed_bps: max_entry_discount_bps,
            nearest_discount_bps: nearest.round_dp(2),
        });
    }
    // Prefer an exceptional wall, but do not make a thin-yet-real book
    // untradeable when it still clears the configured absolute floor.
    let qualifying_buy_walls = if strict_in_band.is_empty() {
        &soft_in_band
    } else {
        &strict_in_band
    };
    let Some(buy_wall) = qualifying_buy_walls.get(bucket).copied() else {
        return Err(GridReject::NoBuyWall {
            qualifying: qualifying_buy_walls.len(),
            bucket,
            threshold_notional: if strict_in_band.is_empty() {
                min_wall_notional.round_dp(2)
            } else {
                bid_threshold.round_dp(2)
            },
        });
    };
    let entry_price = buy_wall.price + tick;
    let required_exit = entry_price * (Decimal::ONE + min_round_trip_edge_bps / dec!(10_000));
    let strict_ask_walls: Vec<&BookLevel> = plausible_asks
        .iter()
        .copied()
        .filter(|level| level.price * level.quantity >= ask_threshold)
        .collect();
    let soft_ask_walls: Vec<&BookLevel> = plausible_asks
        .iter()
        .copied()
        .filter(|level| level.price * level.quantity >= min_wall_notional)
        .collect();
    let qualifying_ask_walls = if strict_ask_walls.is_empty() {
        &soft_ask_walls
    } else {
        &strict_ask_walls
    };
    // Every wall above `required_exit` is a profitable exit; they are not
    // equally good ones, and taking the first was quietly throwing most of the
    // trade away. `find` returns the *lowest* qualifying wall, i.e. the minimum
    // viable profit on the book - on a real MEXC TUSD/USDT book that is a
    // 1 bp exit chosen while an 8 bp one sat four ticks higher behind twenty
    // times the size. That was tolerable only because the old wall floor was so
    // high that the near walls were invisible; lowering it made the wrong
    // preference load-bearing.
    //
    // So: take the *highest* wall the market has actually shown it can reach.
    // `max_reachable_move_bps` is the pair's own recent travel, and bounding by
    // it is what keeps this from becoming "aim at the most distant wall and
    // hope" - the exit stays somewhere the price has genuinely been. When
    // nothing is within reach the nearest profitable wall is still returned, so
    // the caller's range gate produces the same honest refusal it always did
    // rather than this silently deciding not to trade.
    let reachable_exit = |level: &&BookLevel| {
        if max_reachable_move_bps <= Decimal::ZERO {
            return true;
        }
        ((level.price - tick) / entry_price - Decimal::ONE) * dec!(10_000) <= max_reachable_move_bps
    };
    let profitable_walls = qualifying_ask_walls
        .iter()
        .copied()
        .filter(|level| level.price - tick > required_exit);
    let sell_wall = profitable_walls
        .clone()
        .filter(reachable_exit)
        .max_by_key(|level| level.price)
        .or_else(|| profitable_walls.clone().min_by_key(|level| level.price));
    let Some(sell_wall) = sell_wall else {
        return Err(GridReject::NoSellWall {
            entry_price,
            required_exit: required_exit.round_dp(8),
            best_wall_price: qualifying_ask_walls.last().map(|level| level.price),
            round_trip_bps: min_round_trip_edge_bps.round_dp(2),
            threshold_notional: if strict_ask_walls.is_empty() {
                min_wall_notional.round_dp(2)
            } else {
                ask_threshold.round_dp(2)
            },
        });
    };
    Ok(LiveGridPrices {
        entry_price,
        exit_price: sell_wall.price - tick,
        buy_wall_price: buy_wall.price,
        sell_wall_price: sell_wall.price,
    })
}

/// How many times its own notional an order must find standing at a level
/// before that level counts as shelter.
///
/// Three is the same figure `wall_multiple` uses against the median, and it
/// means the same thing in both places: enough that the order is hiding behind
/// real size rather than being the size.
const MIN_WALL_ORDER_MULTIPLE: Decimal = dec!(3);

/// The absolute wall floor this order should actually be judged against.
///
/// The configured `min_wall_notional` is an absolute number of dollars, and an
/// absolute number cannot be right for every venue at once. Shipped at $10,000,
/// it silently deleted whole markets: Bybit's TUSD/USDT book has a median level
/// around $55 and its single largest ask around $1,600, so *no* level on either
/// side could ever clear the bar - while the order the grid wanted to place
/// there was $167. The selector reported "no ask level carries the 10000 wall
/// notional required" on every tick for months, which reads as a market
/// judgement and was really a configuration one. The pair went on to swing 30-40
/// bps repeatedly, in full view, untraded.
///
/// Demanding a $10,000 wall to shelter a $167 order is not caution, it is a
/// category error - the wall exists to stand between our order and the next
/// price, and what makes it adequate is its size relative to *ours*. So the
/// configured floor is capped by what the order needs, never raised by it: a
/// deep venue keeps the operator's absolute bar verbatim (a $50k order still
/// faces the full $10,000, since the cap only binds when it is the smaller of
/// the two), and a thin venue is held to a proportionate one instead of being
/// excluded outright. The relative `wall_multiple * median` test is untouched
/// and still keeps a dust level from passing as a wall on any book.
pub fn effective_wall_floor(min_wall_notional: Decimal, order_notional: Decimal) -> Decimal {
    if order_notional <= Decimal::ZERO {
        return min_wall_notional;
    }
    min_wall_notional
        .min(order_notional * MIN_WALL_ORDER_MULTIPLE)
        .round_dp(2)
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
        assert!(
            result
                .rejection_reasons
                .iter()
                .any(|r| r.starts_with("range_too_low"))
        );
    }

    #[test]
    fn a_recovered_depeg_is_context_not_a_current_peg_discipline_failure() {
        // Twenty days under 0.99 six months ago, back on peg ever since.
        // The trailing run is clean, so the market can qualify again.
        let mut bars = healthy_year();
        for bar in bars.iter_mut().skip(180).take(20) {
            bar.close = dec!(0.95);
        }
        let result = assess_history(&bars, &gates());
        assert_eq!(result.consecutive_below_peg_days, 0);
        assert_eq!(result.max_consecutive_below_peg_days, 20);
        assert!(result.eligible, "{:?}", result.rejection_reasons);
        assert!(
            !result
                .rejection_reasons
                .iter()
                .any(|reason| reason.starts_with("peg_below_floor_for_"))
        );
    }

    #[test]
    fn movement_that_does_not_clear_the_round_trip_cost_is_rejected() {
        // The pair swings ~90 bps between its deepest support and the top of
        // the band, which is plenty in the abstract - but not against a venue
        // charging 50 bps per side.
        let mut costly = gates();
        costly.round_trip_cost_bps = dec!(100);
        costly.min_net_daily_range_bps = dec!(10);
        let result = assess_history(&healthy_year(), &costly);
        assert!(!result.eligible);
        assert!(result.net_daily_range_bps < Decimal::ZERO);
        assert!(
            result
                .rejection_reasons
                .iter()
                .any(|reason| reason.starts_with("range_below_trading_cost")),
            "{:?}",
            result.rejection_reasons
        );
    }

    /// The gate the movement tests are really about, stated directly: the mean
    /// daily range is the wrong reading for a market that is flat for days and
    /// then travels, and taking it literally is what excluded Bybit's TUSD/USDT:
    /// 23 bps average against a 25 bps round trip, reported as "does not clear
    /// its own costs", while a typical day's low was 42 bps below a high reached
    /// within the hold horizon.
    #[test]
    fn a_flat_then_punchy_pair_is_judged_on_the_swing_not_the_mean() {
        // Four still days, then one that travels 50 bps. Repeated for a year.
        let bars: Vec<DailyBar> = (0..365)
            .map(|day| {
                if day % 5 == 4 {
                    DailyBar {
                        timestamp_ms: day * DAY_MS,
                        high: dec!(1.0012),
                        low: dec!(0.9962),
                        close: dec!(0.9975),
                    }
                } else {
                    DailyBar {
                        timestamp_ms: day * DAY_MS,
                        high: dec!(0.9976),
                        low: dec!(0.9974),
                        close: dec!(0.9975),
                    }
                }
            })
            .collect();

        let mut venue = gates();
        venue.round_trip_cost_bps = dec!(25);
        venue.min_daily_range_bps = dec!(25);
        venue.min_net_daily_range_bps = dec!(5);
        let result = assess_history(&bars, &venue);

        assert!(
            result.average_daily_range_bps < dec!(25),
            "the mean is dragged down by the flat days, which is the point: {}",
            result.average_daily_range_bps
        );
        assert!(
            result.typical_forward_swing_bps > dec!(25),
            "a typical day's low is reached from above within the horizon: {}",
            result.typical_forward_swing_bps
        );
        assert!(
            !result
                .rejection_reasons
                .iter()
                .any(|reason| reason.starts_with("range_")),
            "the movement gates must judge the swing, not the mean: {:?}",
            result.rejection_reasons
        );
    }

    /// And the other direction, which is what stops the swing reading from
    /// being a softer gate. Binance's USDC/USDT over a quarter: one anomalous
    /// session gives it a 200+ bps *maximum* forward swing while the typical
    /// day offers about 6 bps. A grid must see the second number.
    #[test]
    fn one_exciting_session_does_not_qualify_an_otherwise_dead_pair() {
        let mut bars: Vec<DailyBar> = (0..365)
            .map(|day| DailyBar {
                timestamp_ms: day * DAY_MS,
                high: dec!(1.00005),
                low: dec!(0.99995),
                close: dec!(1),
            })
            .collect();
        bars[300].low = dec!(0.9800);
        bars[301].high = dec!(1.0010);

        let mut venue = gates();
        venue.round_trip_cost_bps = dec!(25);
        venue.min_daily_range_bps = dec!(25);
        let result = assess_history(&bars, &venue);

        assert!(
            result.max_forward_swing_bps > dec!(200),
            "the anomaly is real and is reported: {}",
            result.max_forward_swing_bps
        );
        assert!(
            result.typical_forward_swing_bps < dec!(5),
            "the typical day is what the market actually offers: {}",
            result.typical_forward_swing_bps
        );
        assert!(
            result
                .rejection_reasons
                .iter()
                .any(|reason| reason.starts_with("range_too_low")),
            "a pair with one good day a year is not a grid market: {:?}",
            result.rejection_reasons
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
                BookLevel {
                    price: dec!(0.9970),
                    quantity: dec!(100),
                },
                BookLevel {
                    price: dec!(0.9960),
                    quantity: dec!(100),
                },
                BookLevel {
                    price: dec!(0.9950),
                    quantity: dec!(10000),
                },
            ],
            asks: vec![
                BookLevel {
                    price: dec!(0.9972),
                    quantity: dec!(100),
                },
                BookLevel {
                    price: dec!(0.9980),
                    quantity: dec!(100),
                },
                BookLevel {
                    price: dec!(0.9990),
                    quantity: dec!(10000),
                },
            ],
            observed_at: Instant::now(),
        };
        let prices = select_live_grid_prices(
            &book,
            &LiveGridGates {
                tick: dec!(0.0001),
                wall_multiple: dec!(3),
                min_wall_notional: dec!(1000),
                order_notional: Decimal::ZERO,
                entry_reference: Decimal::ONE,
                max_entry_discount_bps: dec!(60),
                min_round_trip_edge_bps: dec!(10),
                max_reachable_move_bps: Decimal::ZERO,
            },
            0,
        )
        .unwrap();
        assert_eq!(prices.entry_price, dec!(0.9951));
        assert_eq!(prices.exit_price, dec!(0.9989));
        let too_deep = select_live_grid_prices(
            &book,
            &LiveGridGates {
                tick: dec!(0.0001),
                wall_multiple: dec!(3),
                min_wall_notional: dec!(1000),
                order_notional: Decimal::ZERO,
                entry_reference: Decimal::ONE,
                max_entry_discount_bps: dec!(30),
                min_round_trip_edge_bps: dec!(10),
                max_reachable_move_bps: Decimal::ZERO,
            },
            0,
        )
        .expect_err("a support deeper than the cap is a crash bid, not a grid level");
        // The rejection has to name the measured depth, not just decline.
        assert!(
            matches!(
                too_deep,
                GridReject::BuyWallTooDeep {
                    deepest_allowed_bps,
                    nearest_discount_bps,
                } if deepest_allowed_bps == dec!(30) && nearest_discount_bps == dec!(49)
            ),
            "{too_deep}"
        );
    }

    /// Reproduced from Bybit's live TUSD/USDT book, which parks junk limit
    /// orders far above the market: ten units offered at 4999, one at 50000, one
    /// at 890000. A wall is scored as price x quantity, so those tiny orders
    /// measure as $50k-$890k of "resistance" while every genuine level near par
    /// tops out around $9k and fails the same bar.
    ///
    /// Unbounded, the selector picked 4999 as the exit wall and armed a buy on a
    /// dollar stablecoin with an exit price of 4998.9999 - nominally 50 million
    /// bps of edge. The dashboard number is the least of it: that price becomes
    /// the held position's exit target, which floors its breakeven, so the
    /// position could never voluntarily sell and the capital would be stranded
    /// for as long as the bot ran.
    #[test]
    fn a_junk_print_far_above_the_market_is_not_resistance() {
        let book = OrderBookSnapshot {
            exchange: ExchangeId::new("bybit"),
            symbol: Symbol::new("TUSD/USDT"),
            bids: vec![
                BookLevel {
                    price: dec!(0.9960),
                    quantity: dec!(12930),
                },
                BookLevel {
                    price: dec!(0.9950),
                    quantity: dec!(200),
                },
                BookLevel {
                    price: dec!(0.9940),
                    quantity: dec!(200),
                },
            ],
            asks: vec![
                // The real book near par: sizeable, but short of the wall bar.
                BookLevel {
                    price: dec!(1.0004),
                    quantity: dec!(9403),
                },
                BookLevel {
                    price: dec!(1.0005),
                    quantity: dec!(2020),
                },
                // The junk. Ten units, but priced so absurdly that the notional
                // clears any threshold by orders of magnitude.
                BookLevel {
                    price: dec!(4999),
                    quantity: dec!(10),
                },
                BookLevel {
                    price: dec!(890000),
                    quantity: dec!(1),
                },
            ],
            observed_at: Instant::now(),
        };
        let rejection = select_live_grid_prices(
            &book,
            &LiveGridGates {
                tick: dec!(0.0001),
                wall_multiple: dec!(3),
                min_wall_notional: dec!(10000),
                order_notional: Decimal::ZERO,
                entry_reference: dec!(0.9962),
                max_entry_discount_bps: dec!(150),
                min_round_trip_edge_bps: dec!(25),
                max_reachable_move_bps: Decimal::ZERO,
            },
            0,
        )
        .expect_err("a 4999 print on a dollar stablecoin is not a sell wall");
        assert!(
            matches!(rejection, GridReject::NoSellWall { .. }),
            "expected an honest 'no resistance' answer, got {rejection}"
        );
        // The junk must not have reached the diagnostic either - reporting it as
        // the best available wall would send the operator hunting a real level
        // that does not exist.
        if let GridReject::NoSellWall {
            best_wall_price: Some(best),
            ..
        } = rejection
        {
            assert!(
                best < dec!(1.02),
                "a junk print leaked into the reported resistance: {best}"
            );
        }
    }

    /// The bounded fallback is for the other half of that same Bybit book:
    /// after the absurd prints are discarded, its real near-par ask can be
    /// liquid enough for a small grid while still falling short of a 3x-median
    /// "exceptional" wall. The configured absolute floor is the operator's
    /// authority to trade that thinner book, and must be honoured.
    #[test]
    fn a_real_near_par_tusd_wall_clears_the_absolute_floor() {
        let book = OrderBookSnapshot {
            exchange: ExchangeId::new("bybit"),
            symbol: Symbol::new("TUSD/USDT"),
            bids: vec![
                BookLevel {
                    price: dec!(0.9960),
                    quantity: dec!(12930),
                },
                BookLevel {
                    price: dec!(0.9950),
                    quantity: dec!(200),
                },
                BookLevel {
                    price: dec!(0.9940),
                    quantity: dec!(200),
                },
            ],
            asks: vec![
                // $9.4k near par: below the strict $10k floor used in the
                // regression above, but well above this profile's $1k floor.
                BookLevel {
                    price: dec!(1.0004),
                    quantity: dec!(9403),
                },
                BookLevel {
                    price: dec!(1.0005),
                    quantity: dec!(2020),
                },
                BookLevel {
                    price: dec!(4999),
                    quantity: dec!(10),
                },
            ],
            observed_at: Instant::now(),
        };
        let prices = select_live_grid_prices(
            &book,
            &LiveGridGates {
                tick: dec!(0.0001),
                wall_multiple: dec!(3),
                min_wall_notional: dec!(1000),
                order_notional: Decimal::ZERO,
                entry_reference: dec!(0.9962),
                max_entry_discount_bps: dec!(150),
                min_round_trip_edge_bps: dec!(25),
                max_reachable_move_bps: Decimal::ZERO,
            },
            0,
        )
        .expect("the real 30+ bps TUSD range should not be hidden by junk asks");

        assert_eq!(prices.entry_price, dec!(0.9961));
        // Both near-par asks clear the $1k floor, and with no reach bound the
        // selector takes the higher of them - the point of the grid is the size
        // of the move, not the first one that pays.
        assert_eq!(prices.exit_price, dec!(1.0004));
        assert_eq!(prices.sell_wall_price, dec!(1.0005));
        // The 4999 junk print is still nowhere near the answer.
        assert!(prices.sell_wall_price < dec!(1.01));
    }

    /// Which resistance the grid aims at, when several would pay.
    ///
    /// Taking the first profitable wall books the smallest move on the book,
    /// which is how a pair that swings 30 bps gets harvested 1 bp at a time.
    /// Taking the highest reachable one books the move the market has actually
    /// been making - and "reachable" is what keeps that from turning into a bid
    /// aimed at a wall the price has never come near.
    #[test]
    fn the_exit_aims_at_the_best_wall_the_pair_has_actually_reached() {
        let book = OrderBookSnapshot {
            exchange: ExchangeId::new("bybit"),
            symbol: Symbol::new("TUSD/USDT"),
            bids: vec![BookLevel {
                price: dec!(0.9960),
                quantity: dec!(12930),
            }],
            asks: vec![
                // Pays, barely.
                BookLevel {
                    price: dec!(0.9990),
                    quantity: dec!(3000),
                },
                // Pays far better, and within a 45 bps swing.
                BookLevel {
                    price: dec!(1.0002),
                    quantity: dec!(3000),
                },
                // Pays best of all, but this pair has never been there.
                BookLevel {
                    price: dec!(1.0080),
                    quantity: dec!(3000),
                },
            ],
            observed_at: Instant::now(),
        };
        let select = |reach: Decimal| {
            select_live_grid_prices(
                &book,
                &LiveGridGates {
                    tick: dec!(0.0001),
                    wall_multiple: dec!(3),
                    min_wall_notional: dec!(1000),
                    order_notional: dec!(500),
                    entry_reference: dec!(0.9962),
                    max_entry_discount_bps: dec!(150),
                    min_round_trip_edge_bps: dec!(25),
                    max_reachable_move_bps: reach,
                },
                0,
            )
            .expect("a support and several resistances are on the book")
        };

        // 45 bps of demonstrated travel reaches the 1.0002 wall (a 40 bps move
        // from the entry) and not the parked 1.0080 one, which would need 118.
        assert_eq!(select(dec!(45)).exit_price, dec!(1.0001));

        // A pair that has only crawled gets the modest exit it has earned,
        // rather than a bid resting against a resistance it never reaches.
        assert_eq!(select(dec!(35)).exit_price, dec!(0.9989));
    }

    /// The operator-facing half of the fix: when the grid stays flat, the reason
    /// has to carry the numbers that say *which* thing is wrong, because a bare
    /// "no wall pair" cost two days of guessing once already.
    #[test]
    fn a_range_that_does_not_pay_says_so_with_numbers() {
        let book = OrderBookSnapshot {
            exchange: ExchangeId::new("venue"),
            symbol: Symbol::new("USDC/USDT"),
            bids: vec![
                BookLevel {
                    price: dec!(0.9998),
                    quantity: dec!(100),
                },
                BookLevel {
                    price: dec!(0.9996),
                    quantity: dec!(100),
                },
                BookLevel {
                    price: dec!(0.9994),
                    quantity: dec!(100),
                },
                BookLevel {
                    price: dec!(0.9990),
                    quantity: dec!(10000),
                },
            ],
            // Resistance is real and wall-sized, but sits ~13 bps above the
            // support - a genuine wall pair that simply does not span a 50 bps
            // round trip.
            asks: vec![
                BookLevel {
                    price: dec!(1.0000),
                    quantity: dec!(100),
                },
                BookLevel {
                    price: dec!(1.0002),
                    quantity: dec!(100),
                },
                BookLevel {
                    price: dec!(1.0004),
                    quantity: dec!(10000),
                },
            ],
            observed_at: Instant::now(),
        };
        let rejection = select_live_grid_prices(
            &book,
            &LiveGridGates {
                tick: dec!(0.0001),
                wall_multiple: dec!(3),
                min_wall_notional: dec!(1000),
                order_notional: Decimal::ZERO,
                entry_reference: dec!(1.0005),
                max_entry_discount_bps: dec!(150),
                min_round_trip_edge_bps: dec!(50),
                max_reachable_move_bps: Decimal::ZERO,
            },
            0,
        )
        .expect_err("a 5 bps range cannot cover a 50 bps round trip");
        let GridReject::NoSellWall {
            entry_price,
            round_trip_bps,
            ..
        } = &rejection
        else {
            panic!("expected a resistance rejection, got {rejection}");
        };
        assert_eq!(*entry_price, dec!(0.9991));
        assert_eq!(*round_trip_bps, dec!(50));
        let rendered = rejection.to_string();
        assert!(rendered.contains("0.9991"), "{rendered}");
        assert!(rendered.contains("50 bps round trip"), "{rendered}");
    }

    /// The regression this strategy actually needed: a stablecoin holding its
    /// peg tightly has supports a few basis points under the reference, never
    /// tens of them. Requiring a minimum depth below the reference meant the
    /// pairs the screener qualifies were exactly the pairs that could never arm
    /// an order, and the grid sat flat for days at a time.
    #[test]
    fn a_shallow_support_on_a_tight_peg_still_arms_an_order() {
        let book = OrderBookSnapshot {
            exchange: ExchangeId::new("venue"),
            symbol: Symbol::new("USDC/USDT"),
            bids: vec![
                BookLevel {
                    price: dec!(0.9998),
                    quantity: dec!(100),
                },
                BookLevel {
                    price: dec!(0.9996),
                    quantity: dec!(100),
                },
                BookLevel {
                    price: dec!(0.9994),
                    quantity: dec!(100),
                },
                BookLevel {
                    price: dec!(0.9990),
                    quantity: dec!(10000),
                },
            ],
            asks: vec![
                BookLevel {
                    price: dec!(1.0000),
                    quantity: dec!(100),
                },
                BookLevel {
                    price: dec!(1.0002),
                    quantity: dec!(100),
                },
                BookLevel {
                    price: dec!(1.0004),
                    quantity: dec!(100),
                },
                BookLevel {
                    price: dec!(1.0006),
                    quantity: dec!(10000),
                },
            ],
            observed_at: Instant::now(),
        };
        let prices = select_live_grid_prices(
            &book,
            &LiveGridGates {
                tick: dec!(0.0001),
                wall_multiple: dec!(3),
                min_wall_notional: dec!(1000),
                order_notional: Decimal::ZERO,
                entry_reference: dec!(1.0005),
                max_entry_discount_bps: dec!(150),
                min_round_trip_edge_bps: dec!(10),
                max_reachable_move_bps: Decimal::ZERO,
            },
            0,
        )
        .expect("a tight-peg support with clearing resistance must arm an order");
        assert_eq!(prices.entry_price, dec!(0.9991));
        assert_eq!(prices.exit_price, dec!(1.0005));
        // ~14 bps under the reference: comfortably inside the old 40 bps floor
        // that used to reject it, and still a real round trip once the
        // resistance above is priced in.
        let discount_bps = ((dec!(1.0005) - prices.entry_price) / dec!(1.0005)) * dec!(10_000);
        assert!(discount_bps < dec!(40), "{discount_bps}");
    }

    #[test]
    fn each_filled_bucket_steps_down_to_the_next_support() {
        let book = OrderBookSnapshot {
            exchange: ExchangeId::new("venue"),
            symbol: Symbol::new("PYUSD/USDT"),
            bids: vec![
                BookLevel {
                    price: dec!(0.9970),
                    quantity: dec!(100),
                },
                BookLevel {
                    price: dec!(0.9968),
                    quantity: dec!(100),
                },
                BookLevel {
                    price: dec!(0.9966),
                    quantity: dec!(100),
                },
                BookLevel {
                    price: dec!(0.9960),
                    quantity: dec!(10000),
                },
                BookLevel {
                    price: dec!(0.9950),
                    quantity: dec!(10000),
                },
            ],
            asks: vec![
                BookLevel {
                    price: dec!(0.9972),
                    quantity: dec!(100),
                },
                BookLevel {
                    price: dec!(0.9974),
                    quantity: dec!(100),
                },
                BookLevel {
                    price: dec!(0.9976),
                    quantity: dec!(100),
                },
                BookLevel {
                    price: dec!(0.9990),
                    quantity: dec!(10000),
                },
            ],
            observed_at: Instant::now(),
        };
        let at = |bucket| {
            select_live_grid_prices(
                &book,
                &LiveGridGates {
                    tick: dec!(0.0001),
                    wall_multiple: dec!(3),
                    min_wall_notional: dec!(1000),
                    order_notional: Decimal::ZERO,
                    entry_reference: Decimal::ONE,
                    max_entry_discount_bps: dec!(10_000),
                    min_round_trip_edge_bps: dec!(10),
                    max_reachable_move_bps: Decimal::ZERO,
                },
                bucket,
            )
        };
        assert_eq!(at(0).unwrap().entry_price, dec!(0.9961));
        assert_eq!(at(1).unwrap().entry_price, dec!(0.9951));
        // Only two walls exist, so a third bucket does not double up on one.
        assert!(matches!(
            at(2),
            Err(GridReject::NoBuyWall {
                qualifying: 2,
                bucket: 2,
                ..
            })
        ));
    }
}
