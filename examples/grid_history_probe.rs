//! Run the historical half of the stablecoin grid against real daily bars.
//!
//! The live selector ([`select_live_grid_prices`], exercised by `grid_probe`)
//! only proves the *geometry* of a book: that a support and a resistance exist
//! far enough apart to cover a round trip. It cannot know whether price ever
//! travels between them, and a pair whose walls span 30 bps while the market
//! moves 2 bps a day will arm orders that never fill. That question belongs to
//! [`assess_history`], and this runs it on bars the venues actually published.
//!
//! Usage: `cargo run --example grid_history_probe -- <hist.json> [...]`
//! where each file is `{"venue","symbol","bars":[{timestamp_ms,high,low,close}]}`.

use epochalquant_arbitrage::stablecoin_grid::{DailyBar, HistoryGates, assess_history};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use serde::Deserialize;

#[derive(Deserialize)]
struct CapturedHistory {
    venue: String,
    symbol: String,
    bars: Vec<DailyBar>,
}

fn main() {
    let paths: Vec<String> = std::env::args().skip(1).collect();
    if paths.is_empty() {
        eprintln!("usage: grid_history_probe <hist.json> [hist.json ...]");
        std::process::exit(2);
    }

    for path in paths {
        let raw = std::fs::read_to_string(&path).expect("read captured history");
        let captured: CapturedHistory = serde_json::from_str(&raw).expect("parse captured history");

        // Bybit spot is 10/10 maker/taker, MEXC 0/5, plus the safety margin and
        // slippage cushion the executor charges. This is what one grid cycle has
        // to earn before the first cent of profit.
        let round_trip_cost_bps = match captured.venue.as_str() {
            "mexc" => dec!(10),
            _ => dec!(25),
        };
        let gates = HistoryGates {
            round_trip_cost_bps,
            min_net_daily_range_bps: Decimal::ZERO,
            ..HistoryGates::default()
        };
        let assessment = assess_history(&captured.bars, &gates);

        println!("\n=== {} {} ===", captured.venue, captured.symbol);
        println!(
            "  {} days of history, average daily range {} bps",
            assessment.history_days, assessment.average_daily_range_bps
        );
        println!(
            "  round trip costs {} bps -> {} bps of the *mean* daily range survives it \
             (reported; the movement gates judge the swing below)",
            assessment.round_trip_cost_bps, assessment.net_daily_range_bps
        );
        println!(
            "  forward swing: {} bps on a typical day within the hold horizon \
             (largest in window {} bps)",
            assessment.typical_forward_swing_bps, assessment.max_forward_swing_bps
        );
        println!(
            "  repeated supports found: {} (window {} days)",
            assessment.support_levels.len(),
            assessment.support_window_days
        );
        for level in assessment.support_levels.iter().take(4) {
            println!("      {} ({} touches)", level.price, level.touches);
        }
        println!(
            "  peg breaches: {} days below / {} above right now, worst run {} / {}",
            assessment.consecutive_below_peg_days,
            assessment.consecutive_above_peg_days,
            assessment.max_consecutive_below_peg_days,
            assessment.max_consecutive_above_peg_days
        );
        if assessment.eligible {
            println!("  VERDICT: eligible");
        } else {
            println!("  VERDICT: rejected");
            for reason in &assessment.rejection_reasons {
                println!("      - {reason}");
            }
        }
    }
}
