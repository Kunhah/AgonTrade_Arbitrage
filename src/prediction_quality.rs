//! Depth-aware fill quality for prediction-arb opportunities.
//!
//! The detector in [`crate::prediction`] fires on the *touch*: `ask(YES) +
//! ask(NO) < $1` at the top of each book. That number is honest about one
//! thing only - the edge on the **first share**. It says nothing about the
//! edge on a real-sized position, because the touch price holds for whatever
//! size rests at the best level and no further. A market can show a juicy 400
//! bps touch edge on 3 shares and be flat by share 20.
//!
//! This module answers the question that decides whether the strategy is worth
//! any money at all: **walk the book(s) and see how many complete sets you can
//! actually buy while the marginal set still clears $1, and at what real
//! average cost.** The `net_edge_bps` it returns - computed from the *average*
//! fill cost, not the touch - is the number to judge the edge on.
//!
//! It is pure: a total function of the order-book levels, so every fill
//! scenario is unit-tested rather than discovered in production.

use rust_decimal::Decimal;

/// One dollar - the guaranteed redemption value of a full outcome set.
const ONE: Decimal = Decimal::ONE;

/// Basis-point scale (10 000).
fn bps() -> Decimal {
    Decimal::from(10_000u32)
}

/// What a book walk found: the fillable size, the real average price, and the
/// edge on that average.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FillQuality {
    /// Complete sets fillable while the marginal set still clears \$1, capped
    /// by the notional budget. Zero when the touch itself isn't profitable.
    pub sets: Decimal,
    /// Average cost per set across that fill. Always >= the touch cost for a
    /// buy (worse levels drag it up) and <= the touch proceeds for a sell.
    pub avg_price_per_set: Decimal,
    /// Net edge in bps of \$1, using the *average* price, after the winner
    /// fee. The honest edge for a real-sized position: touch edge is what one
    /// share earns, this is what the whole fill earns.
    pub net_edge_bps: Decimal,
}

impl FillQuality {
    /// The empty result - nothing fillable.
    fn none() -> Self {
        Self {
            sets: Decimal::ZERO,
            avg_price_per_set: Decimal::ZERO,
            net_edge_bps: Decimal::ZERO,
        }
    }
}

/// Buy side: walk ascending ask ladders (one per leg) in lockstep and see how
/// many complete sets clear \$1 after `fee_bps`.
///
/// `ladders` must be sorted best-first (ascending price). `max_notional` caps
/// the USD deployed. For a binary market pass two ladders (YES, NO); for a
/// neg-risk basket pass one per outcome.
pub fn buy_fill_quality(
    ladders: &[&[(Decimal, Decimal)]],
    fee_bps: Decimal,
    max_notional: Decimal,
) -> FillQuality {
    walk(ladders, fee_bps, max_notional, Direction::Buy)
}

/// Sell side: walk descending bid ladders in lockstep and see how many sets
/// can be sold for more than \$1 after `fee_bps`.
///
/// `ladders` must be sorted best-first (descending price).
pub fn sell_fill_quality(
    ladders: &[&[(Decimal, Decimal)]],
    fee_bps: Decimal,
    max_notional: Decimal,
) -> FillQuality {
    walk(ladders, fee_bps, max_notional, Direction::Sell)
}

#[derive(Clone, Copy, PartialEq)]
enum Direction {
    Buy,
    Sell,
}

/// Walk N price ladders in lockstep. Each "set" consumes one share from every
/// ladder at its current level; the marginal set price is the sum of those
/// level prices. We keep taking sets while that marginal set is still
/// profitable (< \$1 buying, > \$1 selling) and the notional budget holds.
fn walk(
    ladders: &[&[(Decimal, Decimal)]],
    fee_bps: Decimal,
    max_notional: Decimal,
    direction: Direction,
) -> FillQuality {
    if ladders.is_empty() || max_notional <= Decimal::ZERO {
        return FillQuality::none();
    }

    // Cursor into each ladder + remaining size at the current level.
    let mut level = vec![0usize; ladders.len()];
    let mut remaining: Vec<Decimal> = ladders
        .iter()
        .map(|ladder| {
            ladder
                .first()
                .map(|(_, size)| *size)
                .unwrap_or(Decimal::ZERO)
        })
        .collect();

    let mut sets = Decimal::ZERO;
    let mut total_value = Decimal::ZERO; // cost paid (buy) or proceeds (sell)

    // A depth walk over bounded venue books is short, but guard against a
    // pathological feed so this can never spin.
    for _ in 0..100_000 {
        // Any ladder exhausted -> no more complete sets possible.
        if level.iter().zip(ladders).any(|(i, l)| *i >= l.len()) {
            break;
        }
        let marginal: Decimal = level.iter().zip(ladders).map(|(i, l)| l[*i].0).sum();

        let profitable = match direction {
            Direction::Buy => marginal < ONE,
            Direction::Sell => marginal > ONE,
        };
        if !profitable {
            break;
        }

        // Largest chunk fillable at the current levels: the thinnest leg.
        let mut chunk = remaining[0];
        for r in &remaining[1..] {
            chunk = chunk.min(*r);
        }

        // Clamp to the notional budget. Buying spends `marginal` per set;
        // selling first mints the set for \$1, so the capital at risk is \$1
        // per set either way - budget in $ / $-per-set.
        let per_set_notional = match direction {
            Direction::Buy => marginal,
            Direction::Sell => ONE,
        };
        let spent = match direction {
            Direction::Buy => total_value,
            Direction::Sell => sets * ONE,
        };
        let budget_left = max_notional - spent;
        if budget_left <= Decimal::ZERO {
            break;
        }
        if per_set_notional > Decimal::ZERO {
            chunk = chunk.min(budget_left / per_set_notional);
        }
        if chunk <= Decimal::ZERO {
            break;
        }

        sets += chunk;
        total_value += marginal * chunk;

        // Advance every ladder that this chunk exhausted (at least one will,
        // since chunk == min(remaining)).
        for (k, ladder) in ladders.iter().enumerate() {
            remaining[k] -= chunk;
            if remaining[k] <= Decimal::ZERO {
                level[k] += 1;
                remaining[k] = ladder
                    .get(level[k])
                    .map(|(_, s)| *s)
                    .unwrap_or(Decimal::ZERO);
            }
        }
    }

    if sets <= Decimal::ZERO {
        return FillQuality::none();
    }
    let avg = total_value / sets;
    let gross_bps = match direction {
        Direction::Buy => (ONE - avg) * bps(),
        Direction::Sell => (avg - ONE) * bps(),
    };
    FillQuality {
        sets,
        avg_price_per_set: avg,
        net_edge_bps: gross_bps - fee_bps,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    fn ladder(levels: &[(f64, f64)]) -> Vec<(Decimal, Decimal)> {
        levels
            .iter()
            .map(|(p, s)| {
                (
                    Decimal::try_from(*p).unwrap(),
                    Decimal::try_from(*s).unwrap(),
                )
            })
            .collect()
    }

    #[test]
    fn single_level_each_matches_the_touch() {
        // YES 0.46x100, NO 0.48x80 -> set 0.94, fillable to the thin side (80).
        let yes = ladder(&[(0.46, 100.0)]);
        let no = ladder(&[(0.48, 80.0)]);
        let q = buy_fill_quality(&[&yes, &no], dec!(200), dec!(100000));
        assert_eq!(q.sets, dec!(80));
        assert_eq!(q.avg_price_per_set, dec!(0.94));
        // gross 600 bps - 200 fee = 400 net.
        assert_eq!(q.net_edge_bps, dec!(400));
    }

    #[test]
    fn deeper_levels_drag_the_average_up_and_stop_at_a_dollar() {
        // Touch is a great 0.90, but only 10 sets; the next levels sum to 0.98
        // (still profitable) then 1.02 (stop).
        let yes = ladder(&[(0.45, 10.0), (0.49, 40.0), (0.52, 100.0)]);
        let no = ladder(&[(0.45, 10.0), (0.49, 40.0), (0.50, 100.0)]);
        let q = buy_fill_quality(&[&yes, &no], dec!(0), dec!(100000));
        // Fills 10 @ 0.90 + 40 @ 0.98 = 50 sets; the 0.52+0.50=1.02 level is
        // skipped. avg = (9 + 39.2)/50 = 0.964.
        assert_eq!(q.sets, dec!(50));
        assert_eq!(q.avg_price_per_set, dec!(0.964));
        // Touch edge would have said 1000 bps; the honest depth edge is 360.
        assert_eq!(q.net_edge_bps, dec!(360));
    }

    #[test]
    fn touch_edge_overstates_a_thin_book() {
        // The whole point: a fat touch edge on a thin top level is mostly
        // illusory once you size into it.
        let yes = ladder(&[(0.40, 2.0), (0.55, 1000.0)]);
        let no = ladder(&[(0.40, 2.0), (0.55, 1000.0)]);
        let q = buy_fill_quality(&[&yes, &no], dec!(0), dec!(100000));
        // Only 2 sets clear (0.80); the next level is 1.10 -> stop. So despite a
        // 2000 bps touch, you can realize the edge on just 2 sets.
        assert_eq!(q.sets, dec!(2));
        assert_eq!(q.avg_price_per_set, dec!(0.80));
    }

    #[test]
    fn notional_cap_binds_before_depth() {
        let yes = ladder(&[(0.45, 1000.0)]);
        let no = ladder(&[(0.45, 1000.0)]);
        // Set costs 0.90; a $90 budget buys exactly 100 sets.
        let q = buy_fill_quality(&[&yes, &no], dec!(0), dec!(90));
        assert_eq!(q.sets, dec!(100));
        assert_eq!(q.avg_price_per_set, dec!(0.90));
    }

    #[test]
    fn unprofitable_touch_fills_nothing() {
        let yes = ladder(&[(0.55, 100.0)]);
        let no = ladder(&[(0.55, 100.0)]);
        assert_eq!(
            buy_fill_quality(&[&yes, &no], dec!(0), dec!(100000)),
            FillQuality::none()
        );
    }

    #[test]
    fn empty_or_missing_book_fills_nothing() {
        let yes = ladder(&[(0.45, 100.0)]);
        let empty: Vec<(Decimal, Decimal)> = Vec::new();
        assert_eq!(
            buy_fill_quality(&[&yes, &empty], dec!(0), dec!(100000)),
            FillQuality::none()
        );
        assert_eq!(
            buy_fill_quality(&[], dec!(0), dec!(100000)),
            FillQuality::none()
        );
    }

    #[test]
    fn fee_can_erase_a_real_depth_edge() {
        // 0.97 set -> 300 bps gross. A 350 bps fee makes the honest net edge
        // negative even though the raw sum is under $1.
        let yes = ladder(&[(0.485, 100.0)]);
        let no = ladder(&[(0.485, 100.0)]);
        let q = buy_fill_quality(&[&yes, &no], dec!(350), dec!(100000));
        assert_eq!(q.sets, dec!(100));
        assert_eq!(q.net_edge_bps, dec!(-50));
    }

    #[test]
    fn neg_risk_basket_walks_every_leg() {
        // Three outcomes at 0.30/0.30/0.34 = 0.94, thinnest leg 40.
        let a = ladder(&[(0.30, 40.0)]);
        let b = ladder(&[(0.30, 60.0)]);
        let c = ladder(&[(0.34, 50.0)]);
        let q = buy_fill_quality(&[&a, &b, &c], dec!(200), dec!(100000));
        assert_eq!(q.sets, dec!(40));
        assert_eq!(q.avg_price_per_set, dec!(0.94));
        assert_eq!(q.net_edge_bps, dec!(400));
    }

    #[test]
    fn sell_side_walks_bids_above_a_dollar() {
        // Bids 0.53 + 0.53 = 1.06 -> sell the set for more than $1.
        let yes = ladder(&[(0.53, 50.0)]);
        let no = ladder(&[(0.53, 70.0)]);
        let q = sell_fill_quality(&[&yes, &no], dec!(200), dec!(100000));
        assert_eq!(q.sets, dec!(50));
        assert_eq!(q.avg_price_per_set, dec!(1.06));
        // gross 600 - 200 = 400 net.
        assert_eq!(q.net_edge_bps, dec!(400));
    }

    #[test]
    fn sell_side_stops_when_bids_fall_through_a_dollar() {
        let yes = ladder(&[(0.55, 10.0), (0.48, 100.0)]);
        let no = ladder(&[(0.55, 10.0), (0.48, 100.0)]);
        let q = sell_fill_quality(&[&yes, &no], dec!(0), dec!(100000));
        // Only the 10 @ 1.10 clears; 0.96 is below par -> stop.
        assert_eq!(q.sets, dec!(10));
        assert_eq!(q.avg_price_per_set, dec!(1.10));
    }
}
