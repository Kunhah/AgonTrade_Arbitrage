//! Arbitrage terminal: the latest screens reshaped for dense, linked panels.
//!
//! * [`overview`] — funding matrix (asset × venue), venue health, and one
//!   opportunity list that puts every screen's rows in the same columns.
//! * [`spreads`] — for one asset, the venue × venue grid of what buying on
//!   one venue and selling on another earns before slippage, for spot→spot,
//!   perp→perp and spot→perp.
//!
//! Everything here is read from screens that already ran; no endpoint here
//! places an order or reads a credential. Numbers that the screens do not
//! measure are left out instead of modelled: there is no withdrawal status,
//! and book size is the best level only, where the venue publishes it.

use std::collections::HashMap;
use std::sync::OnceLock;
use std::time::{Duration, Instant};

use rust_decimal::prelude::ToPrimitive;
use rust_decimal::Decimal;
use serde::Serialize;
use serde_json::{json, Value};
use tokio::sync::RwLock;

use crate::dex_cex_screener::{DexCexRoute, DexCexSnapshot, Direction};
use crate::fee_schedule::{all_venues, venue_fees};
use crate::funding_screener::{top_assets_by_volume, FundingKind, FundingRoute, TerminalInputs};
use crate::latency::VenueSnapshot;
use crate::market_universe::{
    perp_taker_bps, spot_taker_bps, FundingPoint, MarketReader, PairQuote, PerpQuote, SpotQuote,
};
use crate::perp_spread_screener::{PerpSpreadRow, PerpSpreadSnapshot};
use crate::stablecoin_screener::{VolatileCandidate, VolatileScreenSnapshot};

/// Intervals of history shown per matrix cell (a week at 8h).
const HISTORY_POINTS: usize = 21;
/// Recent intervals checked for a sign flip.
const FLIP_WINDOW: usize = 4;
const SIZES_TTL: Duration = Duration::from_secs(30);

fn f(d: Decimal) -> f64 {
    d.to_f64().unwrap_or(0.0)
}

fn fo(d: Option<Decimal>) -> Option<f64> {
    d.and_then(|d| d.to_f64())
}

/// Annualized percent from a per-interval funding fraction.
pub fn apr_pct(rate: f64, interval_hours: u32) -> f64 {
    rate * (8760.0 / interval_hours.max(1) as f64) * 100.0
}

/// Share (0–100) of `points` with the same sign as `current`, and whether any
/// of the last [`FLIP_WINDOW`] points had the other sign.
pub fn persistence(points: &[f64], current: f64) -> (u32, bool) {
    if points.is_empty() {
        return (0, false);
    }
    let sign = |x: f64| x >= 0.0;
    let s = sign(current);
    let same = points.iter().filter(|p| sign(**p) == s).count();
    let pct = (same as f64 / points.len() as f64 * 100.0).round() as u32;
    let flipped = points.iter().rev().take(FLIP_WINDOW).any(|p| sign(*p) != s);
    (pct, flipped)
}

#[derive(Debug, Clone, Serialize)]
pub struct FundingCell {
    pub symbol: String,
    pub apr_pct: f64,
    pub rate: f64,
    pub interval_hours: u32,
    pub interval_known: bool,
    pub next_funding_ms: Option<i64>,
    pub volume_24h_usd: f64,
    pub mid: f64,
    pub has_book: bool,
    /// Percent of recent intervals with the current sign; `None` without history.
    pub persistence_pct: Option<u32>,
    pub flipped: Option<bool>,
    /// APR of each recent settled interval, oldest first.
    pub history_apr: Option<Vec<f64>>,
}

fn funding_cell(p: &PerpQuote, history: Option<&Vec<FundingPoint>>) -> FundingCell {
    let rate = f(p.funding_rate);
    let hist: Option<Vec<f64>> = history.filter(|h| !h.is_empty()).map(|h| {
        let start = h.len().saturating_sub(HISTORY_POINTS);
        h[start..]
            .iter()
            .map(|pt| apr_pct(pt.rate.to_f64().unwrap_or(0.0), p.interval_hours))
            .collect()
    });
    let (persistence_pct, flipped) = match hist.as_ref() {
        Some(h) => {
            let (pct, fl) = persistence(h, rate);
            (Some(pct), Some(fl))
        }
        None => (None, None),
    };
    FundingCell {
        symbol: p.symbol.clone(),
        apr_pct: apr_pct(rate, p.interval_hours),
        rate,
        interval_hours: p.interval_hours,
        interval_known: p.interval_known,
        next_funding_ms: p.next_funding_ms,
        volume_24h_usd: f(p.volume_24h_usd),
        mid: f(p.mid()),
        has_book: p.has_book,
        persistence_pct,
        flipped,
        history_apr: hist,
    }
}

/// Asset × venue funding, the most traded `max_assets` assets.
pub fn funding_matrix(inputs: &TerminalInputs, max_assets: usize) -> Value {
    let assets: Vec<Value> = top_assets_by_volume(&inputs.quotes, max_assets)
        .into_iter()
        .map(|base| {
            let (perps, spots) = &inputs.quotes[&base];
            let cells: HashMap<String, FundingCell> = perps
                .iter()
                .map(|p| {
                    let h = inputs.history.get(&(p.venue.clone(), p.symbol.clone()));
                    (p.venue.clone(), funding_cell(p, h))
                })
                .collect();
            let aprs: Vec<f64> = cells.values().map(|c| c.apr_pct).collect();
            let spread = (aprs.len() > 1).then(|| {
                aprs.iter().copied().fold(f64::MIN, f64::max) - aprs.iter().copied().fold(f64::MAX, f64::min)
            });
            let volume: f64 = perps.iter().map(|p| f(p.volume_24h_usd)).sum();
            json!({
                "base": base,
                "perp_volume_24h_usd": volume,
                "spot_venues": spots.iter().map(|s| s.venue.clone()).collect::<Vec<_>>(),
                "cells": cells,
                "apr_spread_pts": spread,
            })
        })
        .collect();
    json!({
        "assets": assets,
        "history_points": HISTORY_POINTS,
        "flip_window": FLIP_WINDOW,
    })
}

/// Latency venue ids are per endpoint family (`binance_spot`,
/// `binance_futures`, ...); pick the one that serves this venue's perps when it
/// has them, else its spot endpoint.
fn latency_for<'a>(venue: &str, perp: bool, latency: &'a [VenueSnapshot]) -> Option<&'a VenueSnapshot> {
    let exact = latency.iter().find(|l| l.id == venue);
    let futures = latency.iter().find(|l| l.id == format!("{venue}_futures"));
    let spot = latency.iter().find(|l| l.id == format!("{venue}_spot"));
    if perp { futures.or(exact).or(spot) } else { spot.or(exact).or(futures) }
}

/// Fees, funding interval, listings, feed status and latency per venue.
pub fn venue_health(inputs: &TerminalInputs, latency: &[VenueSnapshot]) -> Vec<Value> {
    all_venues()
        .into_iter()
        .map(|venue| {
            let fees = venue_fees(venue);
            let mut intervals: HashMap<u32, usize> = HashMap::new();
            let mut perps = 0usize;
            let mut spots = 0usize;
            for (ps, ss) in inputs.quotes.values() {
                for p in ps.iter().filter(|p| p.venue == venue) {
                    perps += 1;
                    *intervals.entry(p.interval_hours).or_default() += 1;
                }
                spots += ss.iter().filter(|s| s.venue == venue).count();
            }
            let interval = intervals.into_iter().max_by_key(|(h, n)| (*n, std::cmp::Reverse(*h))).map(|(h, _)| h);
            let feeds: Vec<Value> = inputs
                .markets
                .iter()
                .filter(|m| m.venue == venue)
                .map(|m| json!({ "market": m.market, "ok": m.ok, "markets": m.markets, "detail": m.detail }))
                .collect();
            let lat = latency_for(venue, fees.perp_taker_bps.is_some(), latency);
            json!({
                "venue": venue,
                "fees": fees,
                "funding_interval_hours": interval,
                "perps_listed": perps,
                "spots_listed": spots,
                "feeds": feeds,
                "feeds_ok": inputs.markets.iter().filter(|m| m.venue == venue).all(|m| m.ok),
                "latency_ms": lat.and_then(|l| l.best_ms),
                "latency_p95_ms": lat.and_then(|l| l.selected.as_ref()).and_then(|s| s.p95_ms),
                "latency_success": lat.and_then(|l| l.selected.as_ref()).map(|s| s.success_rate),
                "latency_region": lat.and_then(|l| l.selected_region.clone()),
            })
        })
        .collect()
}

/// One row of the unified screener. Funding rows are in APR, one-shot spreads
/// in bps per trade; `net_usd_per_10k` makes them comparable at a size.
#[derive(Debug, Clone, Serialize)]
pub struct Opportunity {
    pub id: String,
    /// `carry` | `fspread` | `spot` | `pspread` | `dex`
    pub kind: &'static str,
    pub asset: String,
    pub buy_venue: String,
    pub buy_market: String,
    pub sell_venue: String,
    pub sell_market: String,
    /// `apr` or `bps`.
    pub unit: &'static str,
    pub gross_bps: Option<f64>,
    pub gross_apr: Option<f64>,
    /// Entry + exit taker fees, bps of notional.
    pub fees_bps: f64,
    /// The screen's slippage or spread allowance, bps.
    pub slip_bps: Option<f64>,
    pub gas_usd: Option<f64>,
    pub net_bps: Option<f64>,
    /// Funding rows: the screen's conservative 7-day net, annualized.
    pub net_apr: Option<f64>,
    pub net_7d_bps: Option<f64>,
    /// Net per day (funding) or per trade (spreads) on $10,000 per leg.
    pub net_usd_per_10k: f64,
    pub per: &'static str,
    /// Best-level notional on the thinner leg, where published.
    pub top_size_usd: Option<f64>,
    pub persistence: Option<f64>,
    pub persistence_label: &'static str,
    pub breakeven_hours: Option<f64>,
    /// Short-leg liquidation distance at 3× isolated (perp shorts only).
    pub liq_distance_pct: Option<f64>,
    pub flags: Vec<String>,
    pub qualified: bool,
    pub reject_reason: Option<String>,
    pub note: String,
}

/// Rough liquidation distance for a short at `leverage`× isolated margin with
/// a 0.5% maintenance margin: price may rise about `1/lev − mm`.
fn short_liq_pct(leverage: f64) -> f64 {
    (1.0 / leverage - 0.005) * 100.0
}

fn from_funding(r: &FundingRoute, qualified: bool) -> Opportunity {
    let carry = r.kind == FundingKind::SpotPerp;
    let net7 = f(r.conservative_7d_net_bps);
    let net_apr = net7 * 365.0 / 7.0 / 100.0;
    Opportunity {
        id: format!(
            "{}:{}:{}:{}",
            if carry { "carry" } else { "fspread" },
            r.base,
            r.long.venue,
            r.short.venue
        ),
        kind: if carry { "carry" } else { "fspread" },
        asset: r.base.clone(),
        buy_venue: r.long.venue.clone(),
        buy_market: r.long.market.clone(),
        sell_venue: r.short.venue.clone(),
        sell_market: r.short.market.clone(),
        unit: "apr",
        gross_bps: None,
        gross_apr: Some(f(r.current_apr_pct)),
        fees_bps: f(r.cost_bps),
        slip_bps: None,
        gas_usd: None,
        net_bps: None,
        net_apr: Some(net_apr),
        net_7d_bps: Some(net7),
        net_usd_per_10k: 10_000.0 * net7 / 1e4 / 7.0,
        per: "day",
        top_size_usd: None,
        persistence: fo(r.short_positive_share).map(|s| s * 100.0),
        persistence_label: "short_positive_share",
        breakeven_hours: fo(r.breakeven_hours),
        liq_distance_pct: Some(short_liq_pct(3.0)),
        flags: r.flags.clone(),
        qualified,
        reject_reason: r.reject_reason.clone(),
        note: if carry {
            format!(
                "Buy spot and short the perp on {}; funding is collected while it stays positive.",
                r.short.venue
            )
        } else {
            format!(
                "Long the perp on {} (lower funding) and short it on {} (higher funding). Both legs can be liquidated and settle on their own schedules.",
                r.long.venue, r.short.venue
            )
        },
    }
}

fn from_spot(c: &VolatileCandidate, qualified: bool) -> Opportunity {
    let net = f(c.net_edge_bps);
    let top = match (fo(c.buy_top_notional), fo(c.sell_top_notional)) {
        (Some(a), Some(b)) => Some(a.min(b)),
        (a, b) => a.or(b),
    };
    Opportunity {
        id: format!("spot:{}:{}:{}", c.base, c.buy_venue, c.sell_venue),
        kind: "spot",
        asset: c.base.clone(),
        buy_venue: c.buy_venue.clone(),
        buy_market: "spot".into(),
        sell_venue: c.sell_venue.clone(),
        sell_market: "spot".into(),
        unit: "bps",
        gross_bps: Some(f(c.gross_edge_bps)),
        gross_apr: None,
        fees_bps: f(c.buy_fee_bps) + f(c.sell_fee_bps),
        slip_bps: Some(f(c.slippage_buffer_bps)),
        gas_usd: None,
        net_bps: Some(net),
        net_apr: None,
        net_7d_bps: None,
        net_usd_per_10k: 10_000.0 * net / 1e4,
        per: "trade",
        top_size_usd: top,
        persistence: None,
        persistence_label: "",
        breakeven_hours: None,
        liq_distance_pct: None,
        flags: c.risk_flags.clone(),
        qualified,
        reject_reason: c.rejection_reasons.first().cloned(),
        note: format!(
            "Buy on {} and sell on {} at the same moment. Needs inventory on both venues; moving it back costs a withdrawal.",
            c.buy_venue, c.sell_venue
        ),
    }
}

fn from_perp_spread(r: &PerpSpreadRow, qualified: bool) -> Opportunity {
    let net = f(r.net_edge_bps);
    Opportunity {
        id: format!("pspread:{}:{}:{}", r.symbol, r.long_venue, r.short_venue),
        kind: "pspread",
        asset: r.symbol.clone(),
        buy_venue: r.long_venue.clone(),
        buy_market: "perp".into(),
        sell_venue: r.short_venue.clone(),
        sell_market: "perp".into(),
        unit: "bps",
        gross_bps: Some(f(r.entry_spread_bps)),
        gross_apr: None,
        fees_bps: f(r.roundtrip_fee_bps),
        slip_bps: None,
        gas_usd: None,
        net_bps: Some(net),
        net_apr: None,
        net_7d_bps: None,
        net_usd_per_10k: 10_000.0 * net / 1e4,
        per: "trade",
        top_size_usd: None,
        persistence: Some(r.observations as f64),
        persistence_label: "observations",
        breakeven_hours: None,
        liq_distance_pct: Some(short_liq_pct(3.0)),
        flags: if r.depth_verified { vec!["depth checked".into()] } else { Vec::new() },
        qualified,
        reject_reason: r.reject_reason.clone(),
        note: format!(
            "Long {} and short {} perps, closed when the gap returns to its baseline ({:.1} bps). Gaps that never close are how this loses.",
            r.long_venue,
            r.short_venue,
            f(r.baseline_spread_bps)
        ),
    }
}

fn from_dex(r: &DexCexRoute, qualified: bool) -> Opportunity {
    let net = f(r.net_bps);
    let dex = format!("{} · {}", r.dexes.first().cloned().unwrap_or_else(|| "DEX".into()), r.chain);
    let (buy, buy_m, sell, sell_m) = match r.direction {
        Direction::CexToDex => (r.cex_venue.clone(), "spot", dex, "dex"),
        Direction::DexToCex => (dex, "dex", r.cex_venue.clone(), "spot"),
    };
    let notional = f(r.notional_usd);
    Opportunity {
        id: format!("dex:{}:{}:{}", r.token, r.chain, r.cex_venue),
        kind: "dex",
        asset: r.token.clone(),
        buy_venue: buy,
        buy_market: buy_m.into(),
        sell_venue: sell,
        sell_market: sell_m.into(),
        unit: "bps",
        gross_bps: Some(f(r.gross_bps)),
        gross_apr: None,
        fees_bps: f(r.cex_fee_bps),
        slip_bps: None,
        gas_usd: Some(f(r.gas_usd)),
        net_bps: Some(net),
        net_apr: None,
        net_7d_bps: None,
        net_usd_per_10k: 10_000.0 * net / 1e4,
        per: "trade",
        top_size_usd: (notional > 0.0).then_some(notional),
        persistence: None,
        persistence_label: "",
        breakeven_hours: None,
        liq_distance_pct: None,
        flags: r.flags.clone(),
        qualified,
        reject_reason: r.reject_reason.clone(),
        note: format!(
            "Quoted for ${notional:.0} on {}. Gas is priced per swap; on Ethereum mainnet it can erase small gaps.",
            r.chain
        ),
    }
}

/// Every screen's rows in one list, qualified first by net per $10k.
pub fn opportunities(
    inputs: &TerminalInputs,
    volatile: &VolatileScreenSnapshot,
    perp: &PerpSpreadSnapshot,
    dex: &DexCexSnapshot,
) -> Vec<Opportunity> {
    let mut out: Vec<Opportunity> = Vec::new();
    out.extend(inputs.routes.iter().map(|r| from_funding(r, true)));
    out.extend(inputs.rejected.iter().take(60).map(|r| from_funding(r, false)));
    out.extend(volatile.candidates.iter().map(|c| from_spot(c, true)));
    out.extend(volatile.rejected_preview.iter().map(|c| from_spot(c, false)));
    out.extend(perp.candidates.iter().map(|r| from_perp_spread(r, true)));
    out.extend(perp.rejected_preview.iter().map(|r| from_perp_spread(r, false)));
    out.extend(dex.routes.iter().map(|r| from_dex(r, r.reject_reason.is_none())));
    out.sort_by(|a, b| {
        b.qualified
            .cmp(&a.qualified)
            .then(b.net_usd_per_10k.partial_cmp(&a.net_usd_per_10k).unwrap_or(std::cmp::Ordering::Equal))
    });
    let mut seen = std::collections::HashSet::new();
    out.retain(|o| seen.insert(o.id.clone()));
    out
}

/// The full overview payload.
pub fn overview(
    inputs: &TerminalInputs,
    latency: &[VenueSnapshot],
    volatile: &VolatileScreenSnapshot,
    perp: &PerpSpreadSnapshot,
    dex: &DexCexSnapshot,
    max_assets: usize,
    history_days: i64,
) -> Value {
    json!({
        "screened_at": inputs.screened_at,
        "status": inputs.status,
        "funding": funding_matrix(inputs, max_assets),
        "venues": venue_health(inputs, latency),
        "opportunities": opportunities(inputs, volatile, perp, dex),
        "screens": {
            "funding": { "status": inputs.status, "screened_at": inputs.screened_at },
            "spot": { "status": volatile.status, "screened_at": volatile.screened_at },
            "perp_spread": { "status": perp.status, "screened_at": perp.screened_at },
            "dex_cex": { "status": dex.status, "screened_at": dex.screened_at },
        },
        "methodology": format!(
            "Funding is each venue's current rate annualized; persistence is the share of the last {HISTORY_POINTS} settled \
             intervals ({history_days} days of history, most traded assets only) with the same sign as now. Opportunity rows \
             come from the funding, spot spread, perp spread and DEX/CEX screens, each with that screen's own costs: funding \
             routes rank on the smaller of today's projected and last week's realized 7-day net. Fees are base-tier takers. \
             Withdrawal availability is not checked."
        ),
    })
}

// ─────────────────────────── spreads ───────────────────────────

/// Best-level book sizes for spot, cached per venue for a few seconds; the
/// bulk ticker is one request per venue.
struct SpotSizes {
    reader: MarketReader,
    cache: RwLock<HashMap<String, (Instant, Vec<PairQuote>)>>,
}

fn spot_sizes() -> &'static SpotSizes {
    static S: OnceLock<SpotSizes> = OnceLock::new();
    S.get_or_init(|| SpotSizes { reader: MarketReader::new(), cache: RwLock::new(HashMap::new()) })
}

/// (bid notional, ask notional) at the best level, USD.
async fn top_sizes(venue: &str, base: &str) -> Option<(Option<f64>, Option<f64>)> {
    let s = spot_sizes();
    let fresh = s
        .cache
        .read()
        .await
        .get(venue)
        .filter(|(at, _)| at.elapsed() < SIZES_TTL)
        .map(|(_, v)| v.clone());
    let pairs = match fresh {
        Some(v) => v,
        None => {
            let v = s.reader.pairs(venue).await.ok()?;
            s.cache.write().await.insert(venue.to_string(), (Instant::now(), v.clone()));
            v
        }
    };
    let q = pairs.iter().find(|p| p.base == base && p.quote == "USDT")?;
    Some((
        q.bid_size.map(|z| f(z * q.bid)),
        q.ask_size.map(|z| f(z * q.ask)),
    ))
}

#[derive(Debug, Clone, Serialize)]
pub struct SpreadCell {
    pub buy: String,
    pub sell: String,
    pub buy_px: f64,
    pub sell_px: f64,
    pub gross_bps: f64,
    /// Entry fees, plus exit fees for the two-leg perp and basis trades.
    pub fees_bps: f64,
    pub net_bps: f64,
    /// Best-level notional on the thinner side; `None` when either venue
    /// does not publish book sizes.
    pub top_size_usd: Option<f64>,
}

/// Pure grid builder: rows buy, columns sell.
pub fn spread_grid(
    perps: &[PerpQuote],
    spots: &[SpotQuote],
    mode: &str,
    sizes: &HashMap<String, (Option<f64>, Option<f64>)>,
) -> Vec<SpreadCell> {
    // (venue, ask, bid, taker bps, is perp)
    let spot_legs: Vec<(String, f64, f64, f64)> = spots
        .iter()
        .map(|s| (s.venue.clone(), f(s.ask), f(s.bid), f(spot_taker_bps(&s.venue))))
        .collect();
    let perp_legs: Vec<(String, f64, f64, f64)> = perps
        .iter()
        .map(|p| (p.venue.clone(), f(p.ask), f(p.bid), f(perp_taker_bps(&p.venue))))
        .collect();
    let (buys, sells, round_trip) = match mode {
        "perp" => (&perp_legs, &perp_legs, true),
        "basis" => (&spot_legs, &perp_legs, true),
        _ => (&spot_legs, &spot_legs, false),
    };
    let mut out = Vec::new();
    for b in buys {
        for s in sells {
            if mode != "basis" && b.0 == s.0 {
                continue;
            }
            if b.1 <= 0.0 || s.2 <= 0.0 {
                continue;
            }
            let gross = (s.2 - b.1) / b.1 * 1e4;
            let fees = (b.3 + s.3) * if round_trip { 2.0 } else { 1.0 };
            let size = if mode == "spot" {
                match (sizes.get(&b.0).and_then(|x| x.1), sizes.get(&s.0).and_then(|x| x.0)) {
                    (Some(a), Some(c)) => Some(a.min(c)),
                    _ => None,
                }
            } else {
                None
            };
            out.push(SpreadCell {
                buy: b.0.clone(),
                sell: s.0.clone(),
                buy_px: b.1,
                sell_px: s.2,
                gross_bps: gross,
                fees_bps: fees,
                net_bps: gross - fees,
                top_size_usd: size,
            });
        }
    }
    out
}

/// The venue × venue grid for `asset` in `mode` (`spot` | `perp` | `basis`).
pub async fn spreads(inputs: &TerminalInputs, asset: &str, mode: &str) -> Value {
    let base = asset.trim().to_ascii_uppercase();
    let Some((perps, spots)) = inputs.quotes.get(&base) else {
        return json!({ "asset": base, "mode": mode, "cells": [], "status": "not_listed" });
    };
    let mut sizes = HashMap::new();
    if mode == "spot" {
        let lookups = spots.iter().map(|s| {
            let venue = s.venue.clone();
            let base = base.clone();
            async move { (venue.clone(), top_sizes(&venue, &base).await) }
        });
        for (venue, sz) in futures_util::future::join_all(lookups).await {
            if let Some(sz) = sz {
                sizes.insert(venue, sz);
            }
        }
    }
    let cells = spread_grid(perps, spots, mode, &sizes);
    let mut buy_venues: Vec<String> = Vec::new();
    let mut sell_venues: Vec<String> = Vec::new();
    for c in &cells {
        if !buy_venues.contains(&c.buy) {
            buy_venues.push(c.buy.clone());
        }
        if !sell_venues.contains(&c.sell) {
            sell_venues.push(c.sell.clone());
        }
    }
    json!({
        "asset": base,
        "mode": mode,
        "status": "ok",
        "screened_at": inputs.screened_at,
        "buy_venues": buy_venues,
        "sell_venues": sell_venues,
        "cells": cells,
        "note": "Prices are the funding screen's last read of each venue's best bid and ask. Net is gross minus base-tier taker fees; slippage beyond the best level is not modelled, so cells whose size column is empty or small cannot fill a large order at this price.",
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    fn perp(venue: &str, bid: Decimal, ask: Decimal) -> PerpQuote {
        PerpQuote {
            venue: venue.into(),
            symbol: "XUSDT".into(),
            base: "X".into(),
            bid,
            ask,
            has_book: true,
            funding_rate: dec!(0.0001),
            interval_hours: 8,
            interval_known: true,
            next_funding_ms: None,
            volume_24h_usd: dec!(1000000),
        }
    }
    fn spot(venue: &str, bid: Decimal, ask: Decimal) -> SpotQuote {
        SpotQuote { venue: venue.into(), symbol: "XUSDT".into(), base: "X".into(), bid, ask, volume_24h_usd: dec!(1000000) }
    }

    #[test]
    fn apr_annualizes_by_interval() {
        // 1 bp per 8h → 3 per day → 10.95% a year.
        assert!((apr_pct(0.0001, 8) - 10.95).abs() < 1e-9);
        assert!((apr_pct(0.0001, 1) - 87.6).abs() < 1e-9);
    }

    #[test]
    fn persistence_and_flip() {
        let (pct, flipped) = persistence(&[5.0, 6.0, -1.0, 4.0], 3.0);
        assert_eq!(pct, 75);
        assert!(flipped);
        let (pct, flipped) = persistence(&[-5.0, 6.0, 7.0, 8.0, 9.0], 3.0);
        assert_eq!(pct, 80);
        assert!(!flipped);
    }

    #[test]
    fn spot_grid_skips_same_venue_and_charges_one_way() {
        let spots = [spot("binance", dec!(100), dec!(100.1)), spot("okx", dec!(100.5), dec!(100.6))];
        let mut sizes = HashMap::new();
        sizes.insert("binance".to_string(), (Some(5000.0), Some(8000.0)));
        sizes.insert("okx".to_string(), (Some(3000.0), Some(1000.0)));
        let g = spread_grid(&[], &spots, "spot", &sizes);
        assert_eq!(g.len(), 2);
        let c = g.iter().find(|c| c.buy == "binance").unwrap();
        assert!((c.gross_bps - (100.5 - 100.1) / 100.1 * 1e4).abs() < 1e-9);
        assert!((c.fees_bps - 20.0).abs() < 1e-9);
        // Thinner of binance's ask and okx's bid.
        assert_eq!(c.top_size_usd, Some(3000.0));
    }

    #[test]
    fn basis_keeps_same_venue_and_charges_round_trip() {
        let g = spread_grid(&[perp("binance", dec!(101), dec!(101.1))], &[spot("binance", dec!(100), dec!(100.1))], "basis", &HashMap::new());
        assert_eq!(g.len(), 1);
        assert!((g[0].fees_bps - 2.0 * (10.0 + 5.0)).abs() < 1e-9);
        assert_eq!(g[0].top_size_usd, None);
    }

    #[test]
    fn short_liquidation_distance_at_3x() {
        assert!((short_liq_pct(3.0) - 32.833333333333336).abs() < 1e-9);
    }
}
