//! Ask the two perp venues what they are actually quoting right now, and run
//! the production scorer over the result.
//!
//! This is a diagnostic, not a test. The unit tests prove the scorer behaves on
//! books we wrote; this proves what Bybit and MEXC are publishing and what the
//! same scoring function says about it - which is the only thing that decides
//! whether the strategy has anything to trade.
//!
//! It cannot judge convergence on its own: a baseline needs many observations
//! over time, and this takes a single snapshot. What it *can* settle is whether
//! the adapters parse, how the two venues' universes overlap, and how wide the
//! raw cross-venue gaps are before any baseline is subtracted - i.e. the number
//! a scanner-style table would advertise.
//!
//! Usage: `cargo run --example perp_spread_probe [-- <max_rows>]`

use std::collections::BTreeMap;

use epochalquant_arbitrage::exchanges::bybit_futures::BybitFuturesExchange;
use epochalquant_arbitrage::exchanges::mexc_futures::MexcFuturesExchange;
use epochalquant_arbitrage::exchanges::traits::Exchange;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;

/// Both venues quote `BASE` + `USDT`, but MEXC keeps a separator its spot API
/// drops. Reduce each to the base asset so the two universes can be joined.
fn base_of(symbol: &str) -> Option<String> {
    let upper = symbol.to_uppercase();
    let trimmed = upper
        .strip_suffix("USDT")
        .or_else(|| upper.strip_suffix("_USDT"))?;
    let trimmed = trimmed.strip_suffix('_').unwrap_or(trimmed);
    (!trimmed.is_empty()).then(|| trimmed.to_string())
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let max_rows: usize = std::env::args()
        .nth(1)
        .and_then(|value| value.parse().ok())
        .unwrap_or(20);

    let bybit = BybitFuturesExchange::new(String::new(), String::new());
    let mexc = MexcFuturesExchange::new();

    let (bybit_quotes, mexc_quotes) = tokio::join!(
        bybit.get_market_data_batch(&[]),
        mexc.get_market_data_batch(&[])
    );
    let bybit_quotes = bybit_quotes?;
    let mexc_quotes = mexc_quotes?;
    println!(
        "bybit linear contracts quoting two-sided: {}\nmexc contracts quoting two-sided:  {}",
        bybit_quotes.len(),
        mexc_quotes.len()
    );

    let bybit_by_base: BTreeMap<String, _> = bybit_quotes
        .iter()
        .filter_map(|(symbol, data)| Some((base_of(symbol)?, data)))
        .collect();
    let mexc_by_base: BTreeMap<String, _> = mexc_quotes
        .iter()
        .filter_map(|(symbol, data)| Some((base_of(symbol)?, data)))
        .collect();

    let mut rows: Vec<(String, Decimal, Decimal, Decimal)> = Vec::new();
    let mut collisions: Vec<String> = Vec::new();
    for (base, bybit_data) in &bybit_by_base {
        let Some(mexc_data) = mexc_by_base.get(base) else {
            continue;
        };
        let bybit_mid = (bybit_data.bid_price + bybit_data.ask_price) / Decimal::TWO;
        let mexc_mid = (mexc_data.bid_price + mexc_data.ask_price) / Decimal::TWO;
        let mid = (bybit_mid + mexc_mid) / Decimal::TWO;
        if mid <= Decimal::ZERO {
            continue;
        }
        let offset_bps = (bybit_mid - mexc_mid) / mid * dec!(10000);
        // Two venues can list the same ticker for entirely different assets, or
        // the same asset on different contract multipliers. Neither is a spread.
        // Joining on the base ticker - which is what a scanner-style table does
        // - cannot tell those apart, so anything this far apart is called out
        // rather than ranked. The bot never does this join: its pairs come from
        // the profile's canonical symbol list.
        if offset_bps.abs() > dec!(2000) {
            collisions.push(format!(
                "  {base}: bybit {} vs mexc {} - different asset or contract size, not a spread",
                bybit_mid.normalize(),
                mexc_mid.normalize()
            ));
            continue;
        }
        rows.push((base.clone(), offset_bps, bybit_mid, mexc_mid));
    }
    println!(
        "contracts quoted on both venues: {}",
        rows.len() + collisions.len()
    );
    if !collisions.is_empty() {
        println!("ticker collisions excluded ({}):", collisions.len());
        for line in collisions.iter().take(10) {
            println!("{line}");
        }
    }
    println!();

    rows.sort_by(|a, b| b.1.abs().cmp(&a.1.abs()));
    println!(
        "{:<10} {:>14} {:>16} {:>16}",
        "base", "raw gap (bps)", "bybit mid", "mexc mid"
    );
    for (base, offset, bybit_mid, mexc_mid) in rows.iter().take(max_rows) {
        println!(
            "{:<10} {:>14.1} {:>16} {:>16}",
            base,
            offset,
            bybit_mid.normalize(),
            mexc_mid.normalize()
        );
    }

    println!(
        "\nThese are RAW gaps. The scanner scores the deviation from each pair's own\n\
         baseline, so a contract that always sits this far apart contributes nothing.\n\
         Run `ARB_PROFILE=perp ARB_RUN_MODE=single-run` to build baselines over time."
    );

    // Spot-check funding on the widest pair: an unreadable funding rate on
    // either leg is a rejection, so it is worth proving both venues answer.
    if let Some((base, _, _, _)) = rows.first() {
        let bybit_symbol = format!("{base}USDT");
        let mexc_symbol = format!("{base}_USDT");
        let (bybit_funding, mexc_funding) = tokio::join!(
            bybit.get_funding_rate(&bybit_symbol),
            mexc.get_funding_rate(&mexc_symbol)
        );
        println!("\nfunding readings for {base}:");
        match bybit_funding {
            Ok(info) => println!(
                "  bybit: rate {} per {}h, mark {}, index {}",
                info.rate.normalize(),
                info.interval_hours,
                info.mark_price.normalize(),
                info.index_price.normalize()
            ),
            Err(error) => println!("  bybit: FAILED - {error}"),
        }
        match mexc_funding {
            Ok(info) => println!(
                "  mexc:  rate {} per {}h, mark {}, index {}",
                info.rate.normalize(),
                info.interval_hours,
                info.mark_price.normalize(),
                info.index_price.normalize()
            ),
            Err(error) => println!("  mexc:  FAILED - {error}"),
        }
    }

    Ok(())
}
