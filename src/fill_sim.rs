//! L2 order-book fill simulator.
//!
//! The honest core of shadow mode and the replay backtester: given a real
//! order-book snapshot, work out what an order would *actually* fill at by
//! walking the book level by level — instead of pretending the whole size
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
    /// when nothing filled. This is the number that captures slippage — for a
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
    let mut quote_total = Decimal::ZERO; // Σ price·qty across consumed levels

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
        // Want 10 but only 4 @100 and 6 @101 exist within limit → VWAP.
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
}
