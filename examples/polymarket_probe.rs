//! Live profitability probe for the Polymarket prediction-arb detector.
//!
//! Runs the REAL engine against LIVE public Polymarket books (no auth, no
//! orders) and prints an honest breakdown: how the raw YES+NO ask-sums are
//! distributed, and how many opportunities the detector flags at fee = 0 vs
//! fee = 200 bps. This is the "does it actually profit right now?" check.
//!
//! Run it where there's network access (your machine or the server):
//!   cargo run --release --example polymarket_probe
//! Optional: PROBE_LIMIT=800 to scan more markets.
//!
//! Caveat it prints at the end: a snapshot showing a sub-$1 sum is necessary
//! but NOT sufficient for profit — you still have to WIN the fill race against
//! faster bots, which a 10–30s REST poll usually won't.

use std::collections::HashMap;

use epochalquant_arbitrage::exchanges::PolymarketExchange;
use epochalquant_arbitrage::exchanges::traits::OrderBookData;
use epochalquant_arbitrage::prediction::{PredictionArbConfig, PredictionArbEngine};
use rust_decimal::Decimal;
use rust_decimal::prelude::ToPrimitive;

#[tokio::main]
async fn main() {
    let limit = std::env::var("PROBE_LIMIT")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(500usize);

    let ex = PolymarketExchange::new();
    eprintln!("discovering up to {limit} active markets from Gamma…");
    let markets = match ex.discover_markets(limit).await {
        Ok(m) => m,
        Err(e) => {
            eprintln!("discover_markets failed: {e}");
            std::process::exit(1);
        }
    };
    eprintln!("{} binary markets discovered", markets.len());

    let tokens: Vec<String> = markets
        .iter()
        .flat_map(|m| m.outcomes.iter().map(|o| o.token_id.clone()))
        .collect();
    eprintln!("fetching {} token order books from the CLOB…", tokens.len());
    let books = match ex.fetch_books(&tokens).await {
        Ok(b) => b,
        Err(e) => {
            eprintln!("fetch_books failed: {e}");
            std::process::exit(1);
        }
    };
    eprintln!("{} books returned\n", books.len());

    // --- Raw binary YES+NO ask-sum distribution (pre-fee) ---
    let best_ask = |b: &OrderBookData| b.asks.first().map(|l| l.0);
    let mut sums: Vec<(String, Decimal, Decimal, Decimal)> = Vec::new();
    for m in &markets {
        if let (Some(y), Some(n)) = (m.yes(), m.no()) {
            if let (Some(by), Some(bn)) = (books.get(&y.token_id), books.get(&n.token_id)) {
                if let (Some(ay), Some(an)) = (best_ask(by), best_ask(bn)) {
                    sums.push((m.question.clone(), ay + an, ay, an));
                }
            }
        }
    }
    sums.sort_by(|a, b| a.1.cmp(&b.1));
    let n = sums.len();
    let below = |t: f64| sums.iter().filter(|s| s.1.to_f64().unwrap_or(9.0) < t).count();
    println!("=== Binary ask(YES)+ask(NO) across {n} fully-priced markets ===");
    println!("  sum < 1.000 : {:>4}   (any raw arb at all)", below(1.000));
    println!("  sum < 0.995 : {:>4}   (~50 bps gross)", below(0.995));
    println!("  sum < 0.980 : {:>4}   (~200 bps gross — clears a 2% fee)", below(0.980));
    println!("  sum < 0.970 : {:>4}   (~300 bps gross)", below(0.970));
    println!("\n  cheapest 10 sets (raw, pre-fee):");
    for s in sums.iter().take(10) {
        println!(
            "   {:.4}  (yes {:.3} + no {:.3})  {}",
            s.1.to_f64().unwrap_or(0.0),
            s.2.to_f64().unwrap_or(0.0),
            s.3.to_f64().unwrap_or(0.0),
            truncate(&s.0, 60)
        );
    }

    // --- Run the real detector at two fee assumptions ---
    for fee in [Decimal::ZERO, Decimal::from(200)] {
        let cfg = PredictionArbConfig {
            fee_bps: fee,
            min_edge_bps: Decimal::ZERO,
            gas_cushion_usd: Decimal::ZERO,
            min_liquidity_usd: Decimal::ZERO,
            max_notional_usd: Decimal::from(500),
            ..Default::default()
        };
        let opps = PredictionArbEngine::new(cfg).scan(&markets, &books);
        let total: f64 = opps
            .iter()
            .map(|o| o.est_profit_usd.to_f64().unwrap_or(0.0))
            .sum();
        println!(
            "\n=== Detector @ fee={}bps, min_edge=0, no gas, no liquidity floor ===",
            fee
        );
        println!(
            "  opportunities flagged: {}   est. total profit (≤$500 notional each): ${:.2}",
            opps.len(),
            total
        );
        for o in opps.iter().take(6) {
            println!(
                "   {:<18?} net={:>6.1}bps  sets={:>7.1}  profit=${:>7.2}  {}",
                o.strategy,
                o.net_edge_bps.to_f64().unwrap_or(0.0),
                o.sets.to_f64().unwrap_or(0.0),
                o.est_profit_usd.to_f64().unwrap_or(0.0),
                truncate(&o.question, 48)
            );
        }
    }

    println!(
        "\nNOTE: this is a single snapshot. A sub-$1 sum is necessary but NOT\n\
         sufficient for profit — capturing it means WINNING the fill race against\n\
         faster, co-located bots. A 10–30s REST poll (what this bot does) will\n\
         miss most of the fleeting windows the raw distribution shows."
    );
}

fn truncate(s: &str, n: usize) -> String {
    if s.chars().count() <= n {
        s.to_string()
    } else {
        s.chars().take(n).collect::<String>() + "…"
    }
}

// Keeps clippy quiet about the unused import in some feature combos.
#[allow(dead_code)]
type _Books = HashMap<String, OrderBookData>;
