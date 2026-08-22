//! Run the live half of the stablecoin grid against real venue depth.
//!
//! This is a diagnostic, not a test: it takes order books captured from the
//! venues themselves and asks the production selector the same question the
//! executor asks it - "can you arm an order here, and if not, why not?" Unit
//! tests prove the selector behaves on books we wrote; this proves what it does
//! on the books the venues are actually publishing, which is the only thing that
//! decides whether a pair trades.
//!
//! Usage: `cargo run --example grid_probe -- <book.json> [book.json ...]`
//! where each file is `{"venue","symbol","bids":[[px,qty]],"asks":[[px,qty]]}`.

use std::time::Instant;

use epochalquant_arbitrage::domain::{BookLevel, ExchangeId, OrderBookSnapshot, Symbol};
use epochalquant_arbitrage::stablecoin_grid::{LiveGridGates, select_live_grid_prices};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use serde::Deserialize;

#[derive(Deserialize)]
struct CapturedBook {
    venue: String,
    symbol: String,
    /// Maker + taker + safety + slippage, i.e. what one grid cycle must clear.
    round_trip_bps: Decimal,
    /// How far this pair has recently travelled and come back. Bounds which
    /// resistance the selector aims at; `0` means "no bound, take the best".
    #[serde(default)]
    observed_range_bps: Decimal,
    bids: Vec<(Decimal, Decimal)>,
    asks: Vec<(Decimal, Decimal)>,
}

fn levels(raw: &[(Decimal, Decimal)]) -> Vec<BookLevel> {
    raw.iter()
        .map(|(price, quantity)| BookLevel {
            price: *price,
            quantity: *quantity,
        })
        .collect()
}

/// Same statistic the selector thresholds against, recomputed here so the
/// report can show *why* a wall did or did not qualify.
fn median_notional(levels: &[BookLevel]) -> Decimal {
    let mut notionals: Vec<Decimal> = levels
        .iter()
        .filter(|level| level.price > Decimal::ZERO && level.quantity > Decimal::ZERO)
        .map(|level| level.price * level.quantity)
        .collect();
    if notionals.is_empty() {
        return Decimal::ZERO;
    }
    notionals.sort();
    notionals[notionals.len() / 2]
}

fn main() {
    let paths: Vec<String> = std::env::args().skip(1).collect();
    if paths.is_empty() {
        eprintln!("usage: grid_probe <book.json> [book.json ...]");
        std::process::exit(2);
    }

    // Production defaults, so the report describes the bot as shipped.
    let wall_multiple = dec!(3);
    let min_wall_notional = dec!(10000);
    let max_entry_discount_bps = dec!(150);
    let grid_levels = 3usize;
    // The $500 stablecoin preset notional split across the grid: what one
    // bucket actually posts, which is what the wall bar is judged against.
    let order_notional = dec!(500) / Decimal::from(grid_levels as u64);

    for path in paths {
        let raw = std::fs::read_to_string(&path).expect("read captured book");
        let captured: CapturedBook = serde_json::from_str(&raw).expect("parse captured book");
        let bids = levels(&captured.bids);
        let asks = levels(&captured.asks);
        let book = OrderBookSnapshot {
            exchange: ExchangeId::new(captured.venue.clone()),
            symbol: Symbol::new(captured.symbol.clone()),
            bids: bids.clone(),
            asks: asks.clone(),
            observed_at: Instant::now(),
        };
        // The tick the venue is actually quoting on, taken from the book rather
        // than assumed: a wrong tick moves the order to the wrong side of the
        // wall and would make this whole report fiction.
        let scale = captured
            .bids
            .iter()
            .chain(captured.asks.iter())
            .map(|(price, _)| price.scale())
            .max()
            .unwrap_or(4);
        let tick = Decimal::new(1, scale);

        let bid_median = median_notional(&bids);
        let ask_median = median_notional(&asks);
        let wall_floor =
            epochalquant_arbitrage::stablecoin_grid::effective_wall_floor(min_wall_notional, order_notional);
        let bid_threshold = (bid_median * wall_multiple).max(wall_floor);
        let deepest_bid = bids
            .iter()
            .map(|level| level.price * level.quantity)
            .max()
            .unwrap_or_default();
        let qualifying_bids = bids
            .iter()
            .filter(|level| level.price * level.quantity >= bid_threshold)
            .count();

        println!("\n=== {} {} ===", captured.venue, captured.symbol);
        println!(
            "  book: {} bids / {} asks, touch {} / {}, tick {}",
            bids.len(),
            asks.len(),
            book.best_bid().unwrap_or_default(),
            book.best_ask().unwrap_or_default(),
            tick
        );
        println!(
            "  bid median notional {:.0}, wall bar {:.0} (max of 3x median and {}), \
             deepest bid level {:.0} -> {} qualifying wall(s)",
            bid_median, bid_threshold, wall_floor, deepest_bid, qualifying_bids
        );
        println!("  ask median notional {:.0}", ask_median);

        // The reference the aggregator hands the executor is the pair's own
        // recent high. The best ask is its floor - the lowest value it can take
        // once a single quote has been observed - so using it here is the
        // strictest honest stand-in for a freshly started bot.
        let reference = book.best_ask().unwrap_or_default();
        for bucket in 0..grid_levels {
            match select_live_grid_prices(
                &book,
                &LiveGridGates {
                    tick,
                    wall_multiple,
                    min_wall_notional,
                    order_notional,
                    entry_reference: reference,
                    max_entry_discount_bps,
                    min_round_trip_edge_bps: captured.round_trip_bps,
                    max_reachable_move_bps: captured.observed_range_bps,
                },
                bucket,
            ) {
                Ok(prices) => {
                    let gross =
                        ((prices.exit_price / prices.entry_price) - Decimal::ONE) * dec!(10_000);
                    println!(
                        "  bucket {}: ARMS - buy {} (ahead of {} wall), sell {} (ahead of {} wall), \
                         gross {:.2} bps, net {:.2} bps",
                        bucket,
                        prices.entry_price,
                        prices.buy_wall_price,
                        prices.exit_price,
                        prices.sell_wall_price,
                        gross,
                        gross - captured.round_trip_bps
                    );
                }
                Err(rejection) => println!("  bucket {bucket}: no order - {rejection}"),
            }
        }
    }
}
