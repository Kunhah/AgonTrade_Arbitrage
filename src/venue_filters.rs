//! Per-(venue, symbol) trading filters fetched from each exchange's
//! metadata endpoint at startup. Replaces the hardcoded family-based
//! defaults in [`crate::config::venue_max_quantity_scale`],
//! [`crate::config::venue_max_price_scale`], and
//! [`crate::config::venue_min_notional_quote`] when live filter data is
//! available, falling back to those defaults when the venue doesn't
//! implement filter fetching or the request fails.

use crate::domain::{ExchangeId, Symbol};
use rust_decimal::Decimal;
use std::collections::HashMap;

/// Trading-engine filters for a single (venue, symbol) pair, normalized
/// across venues. Each venue's quirky JSON gets translated into these
/// fields by the adapter.
#[derive(Debug, Clone)]
pub struct SymbolFilters {
    /// Number of decimal places allowed in the order quantity, derived
    /// from `LOT_SIZE.stepSize` (Binance/MEXC) or `lotSz` (OKX). A
    /// `stepSize=1.0` collapses to `0` (whole units only); `0.001` -> `3`.
    pub quantity_scale: u32,
    /// Number of decimal places allowed in the order price, derived from
    /// `PRICE_FILTER.tickSize` or `tickSz`. Same encoding as
    /// `quantity_scale`.
    pub price_scale: u32,
    /// Minimum order notional (price x quantity) in the quote currency.
    /// `None` when the venue doesn't expose a notional filter directly.
    pub min_notional: Option<Decimal>,
    /// Minimum order quantity in the base currency. `None` when the
    /// venue's only floor is notional-based.
    pub min_qty: Option<Decimal>,
}

/// `(exchange_id, canonical_symbol)` -> filters. Built once at startup
/// in [`crate::app`] and then consulted when constructing
/// [`crate::aggregator::Aggregator`]'s runtime config.
pub type VenueFilterMap = HashMap<(ExchangeId, Symbol), SymbolFilters>;

/// Convert a step value like `0.001` into its decimal-place count (`3`).
/// `1.0`, `5.0`, `10.0` all return `0` (integer steps). Returns `None`
/// for non-positive inputs so the caller can fall back to defaults
/// instead of treating a garbled response as "0 decimal places".
pub fn step_to_scale(step: Decimal) -> Option<u32> {
    if step <= Decimal::ZERO {
        return None;
    }
    if step >= Decimal::ONE {
        return Some(0);
    }
    // `normalize()` strips trailing zeros so `"0.10000000"` -> scale 1
    // (not 8). Without normalize the venue's wire format leaks into our
    // rounding logic and we'd over-restrict every price.
    Some(step.normalize().scale())
}

/// Combine per-venue filters for a `symbol` traded across `venues` into
/// the strictest cap that every venue will accept. Returns `None` when
/// no venue in `venues` has reported filters for `symbol` - caller
/// should then fall back to the family-default functions in
/// [`crate::config`].
///
/// Strictness rule:
/// - `quantity_scale` / `price_scale`: take the **minimum** across
///   venues - the coarsest step wins (e.g. Binance USDCUSDT
///   `stepSize=1` beats OKX `lotSz=0.000001`, because a fractional
///   quantity that's legal on OKX still gets rejected by Binance).
/// - `min_notional` / `min_qty`: take the **maximum** across venues -
///   the highest floor wins, since the order has to clear every venue's
///   floor.
pub fn effective_filters_for(
    symbol: &Symbol,
    venues: &[ExchangeId],
    map: &VenueFilterMap,
) -> Option<SymbolFilters> {
    let collected: Vec<&SymbolFilters> = venues
        .iter()
        .filter_map(|venue| map.get(&(venue.clone(), symbol.clone())))
        .collect();
    if collected.is_empty() {
        return None;
    }
    Some(SymbolFilters {
        quantity_scale: collected.iter().map(|f| f.quantity_scale).min().unwrap(),
        price_scale: collected.iter().map(|f| f.price_scale).min().unwrap(),
        min_notional: collected.iter().filter_map(|f| f.min_notional).max(),
        min_qty: collected.iter().filter_map(|f| f.min_qty).max(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    #[test]
    fn step_to_scale_handles_common_shapes() {
        assert_eq!(step_to_scale(dec!(1)), Some(0));
        assert_eq!(step_to_scale(dec!(10)), Some(0));
        assert_eq!(step_to_scale(dec!(0.1)), Some(1));
        assert_eq!(step_to_scale(dec!(0.00001)), Some(5));
        // Trailing-zero wire formats normalize correctly.
        assert_eq!(step_to_scale("0.10000000".parse().unwrap()), Some(1));
        assert_eq!(step_to_scale(dec!(0)), None);
    }

    #[test]
    fn effective_filters_takes_strictest_cap_per_dimension() {
        let mut map: VenueFilterMap = HashMap::new();
        let binance = ExchangeId("binance".into());
        let okx = ExchangeId("okx".into());
        let symbol = Symbol::new("USDC/USDT");
        map.insert(
            (binance.clone(), symbol.clone()),
            SymbolFilters {
                quantity_scale: 0,
                price_scale: 5,
                min_notional: Some(dec!(5)),
                min_qty: Some(dec!(1)),
            },
        );
        map.insert(
            (okx.clone(), symbol.clone()),
            SymbolFilters {
                quantity_scale: 6,
                price_scale: 4,
                min_notional: None,
                min_qty: Some(dec!(1)),
            },
        );
        let merged = effective_filters_for(&symbol, &[binance, okx], &map).unwrap();
        // Min-of-scales: Binance's whole-unit step is the binding constraint.
        assert_eq!(merged.quantity_scale, 0);
        // Min-of-scales: OKX's 4dp tick is stricter than Binance's 5dp.
        assert_eq!(merged.price_scale, 4);
        // Max-of-notional: only Binance reported one, so $5 wins.
        assert_eq!(merged.min_notional, Some(dec!(5)));
        assert_eq!(merged.min_qty, Some(dec!(1)));
    }

    #[test]
    fn effective_filters_returns_none_when_no_venue_reported() {
        let map: VenueFilterMap = HashMap::new();
        let result = effective_filters_for(
            &Symbol::new("BTC/USDT"),
            &[ExchangeId("binance".into())],
            &map,
        );
        assert!(result.is_none());
    }
}
