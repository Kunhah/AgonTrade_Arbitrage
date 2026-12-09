//! Base-tier fee schedule per venue, in one place for display.
//!
//! Takers come from the same functions the funding screener charges
//! (`market_universe::{perp_taker_bps, spot_taker_bps}`), so a fee shown in
//! the terminal is the fee the screen used. Makers are the venues' published
//! base-tier rates; they are shown for context and not charged by any screen,
//! which all assume taker fills.

use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use serde::Serialize;

use crate::market_universe::{funding_spot_venues, perp_taker_bps, spot_taker_bps, PERP_VENUES, SPOT_VENUES};

#[derive(Debug, Clone, Serialize, PartialEq)]
pub struct VenueFees {
    pub venue: &'static str,
    /// `None` when the venue has no spot market in the universe.
    pub spot_taker_bps: Option<Decimal>,
    pub spot_maker_bps: Option<Decimal>,
    /// `None` when the venue has no perpetuals in the universe.
    pub perp_taker_bps: Option<Decimal>,
    pub perp_maker_bps: Option<Decimal>,
}

/// Published base-tier spot maker fee, bps.
pub fn spot_maker_bps(venue: &str) -> Decimal {
    match venue {
        "okx" => dec!(8),
        "mexc" => dec!(0),
        "htx" => dec!(20),
        "pacifica" => dec!(1.5),
        _ => dec!(10),
    }
}

/// Published base-tier perpetual maker fee, bps.
pub fn perp_maker_bps(venue: &str) -> Decimal {
    match venue {
        "mexc" => dec!(0),
        "hyperliquid" => dec!(1.5),
        "dydx" => dec!(1),
        "aster" => dec!(1),
        "paradex" | "lighter" => dec!(0),
        "pacifica" => dec!(1.5),
        _ => dec!(2),
    }
}

/// Every venue in the funding universe, perps first then spot-only venues.
pub fn all_venues() -> Vec<&'static str> {
    let mut v: Vec<&'static str> = PERP_VENUES.to_vec();
    for s in SPOT_VENUES {
        if !v.contains(s) {
            v.push(s);
        }
    }
    v
}

pub fn venue_fees(venue: &'static str) -> VenueFees {
    let spot = funding_spot_venues().contains(&venue);
    let perp = PERP_VENUES.contains(&venue);
    VenueFees {
        venue,
        spot_taker_bps: spot.then(|| spot_taker_bps(venue)),
        spot_maker_bps: spot.then(|| spot_maker_bps(venue)),
        perp_taker_bps: perp.then(|| perp_taker_bps(venue)),
        perp_maker_bps: perp.then(|| perp_maker_bps(venue)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn takers_match_what_the_screens_charge() {
        for v in all_venues() {
            let f = venue_fees(v);
            if let Some(t) = f.perp_taker_bps {
                assert_eq!(t, perp_taker_bps(v));
            }
            if let Some(t) = f.spot_taker_bps {
                assert_eq!(t, spot_taker_bps(v));
            }
        }
    }

    #[test]
    fn perp_only_venues_have_no_spot_fees() {
        let f = venue_fees("hyperliquid");
        assert!(f.spot_taker_bps.is_none() && f.perp_taker_bps.is_some());
        assert!(all_venues().contains(&"htx"));
    }
}
