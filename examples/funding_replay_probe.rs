//! Live probe of the funding-carry replay - the same call the funding tab's
//! Replay button makes, without the API in front.
//!
//! ```text
//! cargo run --example funding_replay_probe -- <long_venue> <long_symbol> <spot|perp> <short_venue> <short_symbol> [days] [leverage]
//! cargo run --example funding_replay_probe -- binance BTCUSDT spot binance BTCUSDT 365
//! cargo run --example funding_replay_probe -- bybit ETHUSDT perp hyperliquid ETH 90
//! ```
//!
//! Costs come from the fee table (no screen has run in this process), so they
//! include the screener's assumed spread on each leg.

use agontrade_arbitrage::funding_screener::{FundingScreener, ReplayQuery};

#[tokio::main]
async fn main() {
    let a: Vec<String> = std::env::args().skip(1).collect();
    if a.len() < 5 {
        eprintln!(
            "usage: <long_venue> <long_symbol> <spot|perp> <short_venue> <short_symbol> [days] [leverage]"
        );
        std::process::exit(2);
    }
    let query = ReplayQuery {
        long_venue: a[0].clone(),
        long_symbol: a[1].clone(),
        long_market: a[2].clone(),
        short_venue: a[3].clone(),
        short_symbol: a[4].clone(),
        days: a.get(5).and_then(|d| d.parse().ok()),
        leverage: a.get(6).and_then(|l| l.parse().ok()),
    };
    match FundingScreener::from_env().replay(&query).await {
        Ok(view) => {
            let r = &view.report;
            println!(
                "{} days ({} asked), {} settlements, short every {}h{}, round trip {} bps ({}), capital {}x notional",
                r.days,
                view.days_requested,
                r.settlements,
                r.short_interval_hours,
                r.long_interval_hours
                    .map(|h| format!(", long every {h}h"))
                    .unwrap_or_default(),
                r.round_trip_cost_bps,
                view.cost_source,
                r.capital_per_notional,
            );
            println!(
                "{:<9} {:>9} {:>9} {:>9} {:>8} {:>7} {:>8} {:>7}",
                "rule", "net %", "APR %", "funding%", "costs%", "entries", "time in%", "maxDD%"
            );
            for p in &r.results {
                println!(
                    "{:<9} {:>9.3} {:>9.2} {:>9.3} {:>8.3} {:>7} {:>8.1} {:>7.3}",
                    format!("{:?}", p.policy).to_lowercase(),
                    p.net_pct,
                    p.apr_pct,
                    p.funding_pct,
                    p.costs_pct,
                    p.entries,
                    p.time_in_pct,
                    p.max_drawdown_pct
                );
            }
        }
        Err(e) => {
            eprintln!("replay failed: {e}");
            std::process::exit(1);
        }
    }
}
