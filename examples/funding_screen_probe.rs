//! Live probe of one funding-screen cycle, optionally limited to some venues.
//!
//! ```text
//! cargo run --example funding_screen_probe -- [venue,venue,...|any] [all] [spot]
//! cargo run --example funding_screen_probe -- hyperliquid,dydx,aster,paradex,lighter,pacifica
//! ```

use agontrade_arbitrage::funding_screener::{FundingQuery, FundingScreener};

#[tokio::main]
async fn main() {
    let venues = std::env::args().nth(1).filter(|v| v != "any");
    // Fourth argument `spot` screens cash-and-carry instead of perp/perp.
    let kind = if std::env::args().nth(3).as_deref() == Some("spot") { "spot_perp" } else { "perp_perp" };
    let query = FundingQuery { kind: Some(kind.into()), venues, include_unverified: Some(std::env::args().nth(2).as_deref() == Some("all")) };
    let v = FundingScreener::from_env().screen_once(&query).await;
    println!(
        "{}: {} perps read, {} assets, {} histories checked",
        v.status, v.perps_read, v.assets_compared, v.histories_checked
    );
    for m in &v.markets {
        println!("  market {m:?}");
    }
    for r in v.routes.iter().take(15) {
        println!(
            "  #{} {} long {} {} / short {} {}: now {:.1}% APR, cost {} bps, 7d net now/realized {:?}/{:?} bps",
            r.rank, r.base, r.long.venue, r.long.symbol, r.short.venue, r.short.symbol,
            r.current_apr_pct, r.cost_bps.round_dp(1),
            r.projections.iter().find(|p| p.hours == 168).map(|p| p.net_bps.round_dp(1)),
            r.realized_7d_net_bps.map(|x| x.round_dp(1)),
        );
    }
    // Why the near misses were turned down (handy when checking a new venue).
    for r in v.rejected_preview.iter().take(12) {
        println!(
            "  rejected {} long {} / short {}: now {:.1}% APR, cost {} bps: {}",
            r.base, r.long.venue, r.short.venue, r.current_apr_pct, r.cost_bps.round_dp(1),
            r.reject_reason.as_deref().unwrap_or("?"),
        );
    }
    for c in &v.rejection_summary {
        println!("  rejected {}: {}", c.reason, c.count);
    }
}
