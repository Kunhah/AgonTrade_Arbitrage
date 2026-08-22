//! L2 order-book fill simulator.
//!
//! The honest core of shadow mode and the replay backtester: given a real
//! order-book snapshot, work out what an order would *actually* fill at by
//! walking the book level by level - instead of pretending the whole size
//! clears at the top-of-book price (the lie that makes testnet/paper results
//! look profitable and then bleed money live).
//!
//! A taker order eats successively worse price levels until either the
//! requested quantity is met or the next level would breach the limit price.
//! That naturally produces realistic slippage (the average fill is worse than
//! the touch) and realistic partial fills (you only get what the book holds
//! within your limit). This module is pure and synchronous so it can be unit
//! tested exhaustively and reused unchanged by the backtester.

use crate::domain::{OrderBookSnapshot, Side};
use rust_decimal::Decimal;

/// Outcome of simulating a taker order against an L2 book.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SimulatedFill {
    /// Base-asset quantity actually filled. `< requested` means the book ran
    /// out of depth within the limit price (a partial fill); `0` means the
    /// limit never crossed the book (an IOC miss).
    pub filled_quantity: Decimal,
    /// Volume-weighted average fill price across every level consumed. `0`
    /// when nothing filled. This is the number that captures slippage - for a
    /// buy it is `>=` the best ask, for a sell `<=` the best bid.
    pub avg_price: Decimal,
}

impl SimulatedFill {
    /// A clean zero-fill (IOC miss / empty book).
    pub fn none() -> Self {
        Self {
            filled_quantity: Decimal::ZERO,
            avg_price: Decimal::ZERO,
        }
    }

    pub fn is_empty(&self) -> bool {
        self.filled_quantity <= Decimal::ZERO
    }
}

/// Simulate a taker (immediate-or-cancel style) order of `requested_qty`
/// against `book`, refusing to fill any level worse than `limit_price`.
///
/// - A **buy** consumes the ask side from the best (lowest) ask upward,
///   taking only levels priced `<= limit_price`.
/// - A **sell** consumes the bid side from the best (highest) bid downward,
///   taking only levels priced `>= limit_price`.
///
/// Levels are assumed pre-sorted best-first (as [`OrderBookSnapshot`]
/// documents), so the walk can stop at the first level that breaches the
/// limit. The returned [`SimulatedFill`] carries the filled quantity (which
/// may be partial or zero) and the VWAP of the levels consumed.
pub fn simulate_taker_fill(
    book: &OrderBookSnapshot,
    side: Side,
    requested_qty: Decimal,
    limit_price: Decimal,
) -> SimulatedFill {
    if requested_qty <= Decimal::ZERO {
        return SimulatedFill::none();
    }

    let levels = match side {
        Side::Buy => &book.asks,
        Side::Sell => &book.bids,
    };

    let mut remaining = requested_qty;
    let mut quote_total = Decimal::ZERO; // sum of price*qty across consumed levels

    for level in levels {
        if remaining <= Decimal::ZERO {
            break;
        }
        // Once a level breaches the limit, every later level is worse (the
        // book is sorted best-first), so we can stop walking entirely.
        let crosses = match side {
            Side::Buy => level.price <= limit_price,
            Side::Sell => level.price >= limit_price,
        };
        if !crosses {
            break;
        }

        let take = remaining.min(level.quantity);
        quote_total += take * level.price;
        remaining -= take;
    }

    let filled = requested_qty - remaining;
    if filled <= Decimal::ZERO {
        return SimulatedFill::none();
    }

    SimulatedFill {
        filled_quantity: filled,
        avg_price: quote_total / filled,
    }
}

/// The largest two-leg size a pair of books will bear, with the VWAPs it
/// executes at.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DepthSizedFill {
    /// Base-asset quantity both legs can absorb while still clearing the bar.
    pub quantity: Decimal,
    /// VWAP the buy leg pays walking `quantity` down the ask side.
    pub buy_vwap: Decimal,
    /// VWAP the sell leg receives walking `quantity` up the bid side.
    pub sell_vwap: Decimal,
    /// Net edge (bps) at `quantity`, after `cost_bps`. Always `>= min_net_edge_bps`.
    pub net_edge_bps: Decimal,
}

/// Net edge at exactly `qty`, or `None` when either book lacks the depth to
/// fill it outright. Both legs must fill in full: a partial buy against a full
/// sell is a stranded leg, which is where the losses actually come from.
fn two_leg_edge_at(
    buy_book: &OrderBookSnapshot,
    sell_book: &OrderBookSnapshot,
    qty: Decimal,
    cost_bps: Decimal,
) -> Option<DepthSizedFill> {
    if qty <= Decimal::ZERO {
        return None;
    }
    // No limit price: we are asking what the book *would* charge, and the
    // caller's edge bar is what rejects a walk that got too expensive.
    let buy = simulate_taker_fill(buy_book, Side::Buy, qty, Decimal::MAX);
    let sell = simulate_taker_fill(sell_book, Side::Sell, qty, Decimal::ZERO);
    if buy.filled_quantity < qty || sell.filled_quantity < qty {
        return None;
    }
    if buy.avg_price <= Decimal::ZERO {
        return None;
    }
    let gross_bps = (sell.avg_price - buy.avg_price) / buy.avg_price * Decimal::from(10_000);
    Some(DepthSizedFill {
        quantity: qty,
        buy_vwap: buy.avg_price,
        sell_vwap: sell.avg_price,
        net_edge_bps: gross_bps - cost_bps,
    })
}

/// Largest quantity up to `max_qty` whose *executable* VWAPs on both legs still
/// clear `min_net_edge_bps` after `cost_bps` (fees + gas).
///
/// This is the honest answer to "how much of this dislocation is actually
/// there", and it is deliberately not the top-of-book size. Sizing off the
/// touch caps every fill at whatever happens to rest at the best level and
/// silently discards the depth behind it; sizing off the book takes as much as
/// the edge survives and no more.
///
/// Net edge is monotonically non-increasing in quantity - each additional unit
/// eats a level at least as bad as the last on both sides - so a binary search
/// finds the frontier. Returns `None` when even the smallest meaningful size
/// fails the bar, which is the same verdict the caller's L1 gate would reach.
pub fn max_quantity_within_edge(
    buy_book: &OrderBookSnapshot,
    sell_book: &OrderBookSnapshot,
    max_qty: Decimal,
    cost_bps: Decimal,
    min_net_edge_bps: Decimal,
) -> Option<DepthSizedFill> {
    if max_qty <= Decimal::ZERO {
        return None;
    }
    // The common case is that the allocation envelope binds before the book
    // does - check it first and skip the search entirely.
    if let Some(full) = two_leg_edge_at(buy_book, sell_book, max_qty, cost_bps)
        && full.net_edge_bps >= min_net_edge_bps
    {
        return Some(full);
    }

    // Otherwise the frontier is strictly inside (0, max_qty). Bisect it. 40
    // halvings resolve the interval to ~1e-12 of max_qty, far below any venue's
    // LOT_SIZE, and the caller rounds down to the step anyway.
    let mut low = Decimal::ZERO;
    let mut high = max_qty;
    let mut best: Option<DepthSizedFill> = None;
    for _ in 0..40 {
        let mid = (low + high) / Decimal::TWO;
        if mid <= low || mid >= high {
            break;
        }
        match two_leg_edge_at(buy_book, sell_book, mid, cost_bps) {
            Some(fill) if fill.net_edge_bps >= min_net_edge_bps => {
                best = Some(fill);
                low = mid;
            }
            // Either too expensive at this size or not enough depth to fill it;
            // both mean the answer is smaller.
            _ => high = mid,
        }
    }
    best
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::domain::{BookLevel, ExchangeId, OrderBookSnapshot, Symbol};
    use rust_decimal_macros::dec;
    use std::time::Instant;

    fn book(bids: Vec<(Decimal, Decimal)>, asks: Vec<(Decimal, Decimal)>) -> OrderBookSnapshot {
        OrderBookSnapshot {
            exchange: ExchangeId::new("test"),
            symbol: Symbol::new("BTC/USDT"),
            bids: bids
                .into_iter()
                .map(|(price, quantity)| BookLevel { price, quantity })
                .collect(),
            asks: asks
                .into_iter()
                .map(|(price, quantity)| BookLevel { price, quantity })
                .collect(),
            observed_at: Instant::now(),
        }
    }

    #[test]
    fn buy_fills_within_top_level_at_touch() {
        let b = book(vec![], vec![(dec!(100), dec!(5))]);
        let fill = simulate_taker_fill(&b, Side::Buy, dec!(2), dec!(101));
        assert_eq!(fill.filled_quantity, dec!(2));
        assert_eq!(fill.avg_price, dec!(100));
    }

    #[test]
    fn buy_walks_multiple_levels_and_vwaps() {
        // Want 10 but only 4 @100 and 6 @101 exist within limit -> VWAP.
        let b = book(
            vec![],
            vec![
                (dec!(100), dec!(4)),
                (dec!(101), dec!(6)),
                (dec!(102), dec!(50)),
            ],
        );
        let fill = simulate_taker_fill(&b, Side::Buy, dec!(10), dec!(101));
        assert_eq!(fill.filled_quantity, dec!(10));
        // (4*100 + 6*101) / 10 = (400 + 606)/10 = 100.6
        assert_eq!(fill.avg_price, dec!(100.6));
    }

    #[test]
    fn buy_partial_fill_when_limit_caps_the_walk() {
        // Limit 100 only crosses the first level (4 units); the rest is dearer.
        let b = book(vec![], vec![(dec!(100), dec!(4)), (dec!(101), dec!(6))]);
        let fill = simulate_taker_fill(&b, Side::Buy, dec!(10), dec!(100));
        assert_eq!(fill.filled_quantity, dec!(4));
        assert_eq!(fill.avg_price, dec!(100));
    }

    #[test]
    fn buy_partial_fill_when_book_runs_dry() {
        let b = book(vec![], vec![(dec!(100), dec!(3))]);
        let fill = simulate_taker_fill(&b, Side::Buy, dec!(10), dec!(105));
        assert_eq!(fill.filled_quantity, dec!(3));
        assert_eq!(fill.avg_price, dec!(100));
    }

    #[test]
    fn buy_zero_fill_when_limit_below_book() {
        let b = book(vec![], vec![(dec!(100), dec!(5))]);
        let fill = simulate_taker_fill(&b, Side::Buy, dec!(2), dec!(99));
        assert!(fill.is_empty());
        assert_eq!(fill, SimulatedFill::none());
    }

    #[test]
    fn sell_walks_bids_downward_and_vwaps() {
        let b = book(
            vec![
                (dec!(100), dec!(4)),
                (dec!(99), dec!(6)),
                (dec!(98), dec!(50)),
            ],
            vec![],
        );
        let fill = simulate_taker_fill(&b, Side::Sell, dec!(10), dec!(99));
        assert_eq!(fill.filled_quantity, dec!(10));
        // (4*100 + 6*99)/10 = (400 + 594)/10 = 99.4
        assert_eq!(fill.avg_price, dec!(99.4));
    }

    #[test]
    fn sell_zero_fill_when_limit_above_book() {
        let b = book(vec![(dec!(100), dec!(5))], vec![]);
        let fill = simulate_taker_fill(&b, Side::Sell, dec!(2), dec!(101));
        assert!(fill.is_empty());
    }

    #[test]
    fn empty_book_and_nonpositive_qty_are_zero_fills() {
        let b = book(vec![], vec![]);
        assert!(simulate_taker_fill(&b, Side::Buy, dec!(2), dec!(100)).is_empty());
        let b2 = book(vec![], vec![(dec!(100), dec!(5))]);
        assert!(simulate_taker_fill(&b2, Side::Buy, dec!(0), dec!(100)).is_empty());
    }

    #[test]
    fn depth_sizing_takes_the_whole_envelope_when_the_book_is_deep() {
        // Flat books far wider than the bar: the allocation envelope, not the
        // book, is what should bind.
        let buy = book(vec![], vec![(dec!(100), dec!(50))]);
        let sell = book(vec![(dec!(101), dec!(50))], vec![]);
        let sized =
            max_quantity_within_edge(&buy, &sell, dec!(10), dec!(0), dec!(50)).expect("sizable");
        assert_eq!(sized.quantity, dec!(10));
        assert_eq!(sized.buy_vwap, dec!(100));
        assert_eq!(sized.sell_vwap, dec!(101));
        // 101 vs 100 is 100 bps gross, no fees.
        assert_eq!(sized.net_edge_bps, dec!(100));
    }

    #[test]
    fn depth_sizing_grows_past_the_touch_and_stops_at_the_bar() {
        // The touch is only 1 unit deep on each side but the levels behind it
        // still clear a 50 bps bar. Top-of-book sizing would take 1; the book
        // supports considerably more.
        let buy = book(
            vec![],
            vec![
                (dec!(100), dec!(1)),
                (dec!(100.2), dec!(4)),
                (dec!(105), dec!(50)),
            ],
        );
        let sell = book(
            vec![
                (dec!(101), dec!(1)),
                (dec!(100.9), dec!(4)),
                (dec!(95), dec!(50)),
            ],
            vec![],
        );
        let sized =
            max_quantity_within_edge(&buy, &sell, dec!(100), dec!(0), dec!(50)).expect("sizable");
        // Grew five-fold past the 1-unit touch: top-of-book sizing would have
        // taken 1. It then takes only a sliver of the ruinous third level -
        // that level is 50 deep, and the walk stops as soon as the blended
        // price stops clearing the bar, not when the level runs out.
        assert!(sized.quantity > dec!(5), "got {}", sized.quantity);
        assert!(sized.quantity < dec!(6), "got {}", sized.quantity);
        assert!(sized.net_edge_bps >= dec!(50), "got {}", sized.net_edge_bps);

        // The frontier is real: asking for materially more fails the bar.
        let past = two_leg_edge_at(&buy, &sell, sized.quantity + dec!(0.5), dec!(0))
            .expect("depth exists");
        assert!(past.net_edge_bps < dec!(50), "got {}", past.net_edge_bps);
    }

    #[test]
    fn depth_sizing_charges_fees_against_the_bar() {
        let buy = book(vec![], vec![(dec!(100), dec!(50))]);
        let sell = book(vec![(dec!(101), dec!(50))], vec![]);
        // 100 bps gross - 60 bps of fees = 40 bps net, which misses a 50 bps bar
        // at every size, so there is no size that works.
        assert!(max_quantity_within_edge(&buy, &sell, dec!(10), dec!(60), dec!(50)).is_none());
        // The same books clear a 40 bps bar.
        assert!(max_quantity_within_edge(&buy, &sell, dec!(10), dec!(60), dec!(40)).is_some());
    }

    #[test]
    fn depth_sizing_refuses_when_either_leg_cannot_fill() {
        // Deep asks, but the bid side holds almost nothing: filling the buy
        // would strand the sell, so no size is returned rather than a partial.
        let buy = book(vec![], vec![(dec!(100), dec!(50))]);
        let sell = book(vec![(dec!(101), dec!(0.001))], vec![]);
        let sized = max_quantity_within_edge(&buy, &sell, dec!(10), dec!(0), dec!(50));
        // Whatever comes back must be inside what the thin leg can actually absorb.
        if let Some(fill) = sized {
            assert!(fill.quantity <= dec!(0.001), "got {}", fill.quantity);
        }
    }

    #[test]
    fn depth_sizing_rejects_a_crossed_pair_and_empty_books() {
        // Sell side below buy side: never an arb at any size.
        let buy = book(vec![], vec![(dec!(101), dec!(50))]);
        let sell = book(vec![(dec!(100), dec!(50))], vec![]);
        assert!(max_quantity_within_edge(&buy, &sell, dec!(10), dec!(0), dec!(1)).is_none());

        let empty = book(vec![], vec![]);
        assert!(max_quantity_within_edge(&empty, &empty, dec!(10), dec!(0), dec!(1)).is_none());
        assert!(max_quantity_within_edge(&buy, &sell, dec!(0), dec!(0), dec!(1)).is_none());
    }
}
