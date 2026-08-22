//! Live probe of the on-chain venue planner - the same call the bot form makes.
//!
//! Run against a real chain to see, per venue and pair, whether it quotes and
//! what the operator would be told when it doesn't:
//!
//! ```text
//! cargo run --example dex_plan_probe -- 1 "AAVE/USDT,LDO/USDT,OP/USDC,POL/USDT" 1000
//! ```
//!
//! The third argument is the trade notional in USD (default 1000). It is worth
//! sweeping: the planner re-centres the AMM depth ladder on that size, so a
//! thin pool can verify at $100 and fail at $5,000 - and which of those the
//! operator actually trades is the whole question.
//!
//! Exists because the failure this guards against is a *report*, not a panic:
//! a venue that reads "unusable" for the wrong reason looks exactly like one
//! that reads it for the right reason, and only a live run tells them apart.

use epochalquant_arbitrage::dex_plan::{DexPlanRequest, plan, venues_on_chain};

#[tokio::main]
async fn main() {
    let mut args = std::env::args().skip(1);
    let chain_id: u64 = args.next().and_then(|raw| raw.parse().ok()).unwrap_or(1);
    let symbols: Vec<String> = args
        .next()
        .unwrap_or_else(|| "AAVE/USDT,LDO/USDT,OP/USDC,POL/USDT".to_string())
        .split(',')
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .collect();

    let trade_notional_usd = args
        .next()
        .and_then(|raw| raw.parse::<rust_decimal::Decimal>().ok())
        .unwrap_or(rust_decimal_macros::dec!(1000));

    let venue_keys: Vec<String> = venues_on_chain(chain_id)
        .iter()
        .map(|venue| venue.key.to_string())
        .collect();

    let request = DexPlanRequest {
        chain_id,
        venue_keys,
        symbols,
        trade_notional_usd: Some(trade_notional_usd),
    };

    let report = plan(&request).await;
    println!(
        "chain {} ({}) at ${} notional",
        report.chain_id, report.chain_name, trade_notional_usd
    );
    for error in &report.errors {
        println!("  ! {error}");
    }
    for venue in &report.venues {
        println!(
            "\n== {} [{}] - {}",
            venue.venue_name,
            venue.venue_key,
            if venue.is_usable() {
                "usable"
            } else {
                "unusable"
            }
        );
        if let Some(error) = &venue.error {
            println!("   ! {error}");
        }
        for pair in &venue.pairs {
            let v = &pair.verification;
            println!(
                "   {} ({}) tier={:?} ok={} bid={:?} ask={:?} spread_bps={:?} depth={} \
                 gas_usd={:?} gas_bps={:?}",
                pair.canonical_symbol,
                pair.exchange_symbol,
                pair.fee_tier,
                v.ok,
                v.bid,
                v.ask,
                v.spread_bps,
                v.depth_levels,
                v.gas_cost_usd,
                v.gas_bps_at_notional
            );
            for error in &v.errors {
                println!("      x {error}");
            }
            for warning in &v.warnings {
                println!("      ~ {warning}");
            }
        }
        for skip in &venue.skipped {
            println!("   - {}: {}", skip.canonical_symbol, skip.reason);
        }
    }
}
