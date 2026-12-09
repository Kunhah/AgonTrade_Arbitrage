//! Funding-rate arbitrage screener across every venue in
//! [`crate::market_universe::PERP_VENUES`].
//!
//! Two delta-neutral shapes, both held for hours to weeks:
//!
//! * **perp / perp** - short the perpetual paying the higher funding, long the
//!   one paying the lower, on two venues. Collects the funding difference.
//! * **spot / perp** - buy spot and short the perpetual on the same venue
//!   (cash-and-carry). Collects the perp's funding while it stays positive.
//!
//! # Why a current rate is not a forecast
//!
//! A table that multiplies this hour's funding by 8760 advertises an APR that
//! almost never materialises: funding spikes for an hour on a squeeze and then
//! mean-reverts, often through zero. So every candidate is scored twice -
//! once projecting the current rate forward, once on what the same two legs
//! actually paid over the last seven days - and ranked on the *smaller*. A
//! route whose history cannot be read is shown as unverified, never ranked as
//! if its spike were permanent.
//!
//! # Costs charged
//!
//! Four taker fills (open and close on both legs) at each venue's base-tier
//! fee, plus each leg's quoted spread. The price gap between the two legs is
//! shown but not counted: if it persists it nets to zero at exit, and if it
//! converges it is a bonus the screen does not promise.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::{Duration, Instant};

use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use serde::{Deserialize, Serialize};
use tokio::sync::{RwLock, Semaphore};
use tokio::task::JoinSet;
use tokio::time::MissedTickBehavior;
use tracing::{info, warn};

use crate::market_universe::{
    FundingPoint, MarketReader, ONCHAIN_PERP_VENUES, PERP_VENUES, PerpQuote, SOLANA_PERP_VENUES, SpotQuote, funding_spot_venues, history_reads_per_batch, venue_label, perp_taker_bps,
    spot_taker_bps,
};

/// Pairings per asset and kind that get a history check each cycle.
const HISTORY_PAIRINGS_PER_ASSET: usize = 2;
/// History checks added for routes with both legs on on-chain venues.
const ONCHAIN_HISTORY_EXTRA: usize = 12;

/// Horizons projected for every route, in hours.
pub const HORIZONS_HOURS: &[u32] = &[24, 48, 72, 168, 720];

#[derive(Debug, Clone)]
pub struct FundingScreenerConfig {
    pub enabled: bool,
    pub interval: Duration,
    pub min_volume_usd: Decimal,
    pub max_leg_spread_bps: Decimal,
    /// A quote further than this from the asset's cross-venue median is a
    /// different asset sharing the ticker, or a size-scaled listing.
    pub max_price_deviation_bps: Decimal,
    /// Spread assumed for a leg whose feed has no book (dYdX).
    pub no_book_spread_bps: Decimal,
    /// Routes netting less than this over seven days are rejected.
    pub min_net_7d_bps: Decimal,
    /// Best routes whose legs get a funding-history check each cycle.
    pub history_candidates: usize,
    pub history_days: i64,
    pub history_ttl: Duration,
    pub max_results: usize,
    /// Assets (by perp volume) whose every listed perp gets a funding history
    /// for the terminal's funding matrix (persistence, sign flips). 0 disables.
    pub matrix_history_assets: usize,
}

impl Default for FundingScreenerConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            interval: Duration::from_secs(180),
            min_volume_usd: dec!(1000000),
            max_leg_spread_bps: dec!(30),
            max_price_deviation_bps: dec!(1000),
            no_book_spread_bps: dec!(10),
            min_net_7d_bps: dec!(10),
            history_candidates: 60,
            history_days: 7,
            history_ttl: Duration::from_secs(3600),
            max_results: 40,
            matrix_history_assets: 24,
        }
    }
}

impl FundingScreenerConfig {
    pub fn from_env() -> Self {
        let base = Self::default();
        Self {
            enabled: bool_env("FUNDING_SCREENER_ENABLED", base.enabled),
            interval: Duration::from_secs(
                u64_env("FUNDING_SCREENER_INTERVAL_SECS", base.interval.as_secs()).clamp(60, 3600),
            ),
            min_volume_usd: decimal_env("FUNDING_SCREENER_MIN_VOLUME_USD", base.min_volume_usd),
            max_leg_spread_bps: decimal_env(
                "FUNDING_SCREENER_MAX_SPREAD_BPS",
                base.max_leg_spread_bps,
            ),
            max_price_deviation_bps: base.max_price_deviation_bps,
            no_book_spread_bps: base.no_book_spread_bps,
            min_net_7d_bps: decimal_env("FUNDING_SCREENER_MIN_NET_7D_BPS", base.min_net_7d_bps),
            history_candidates: (u64_env(
                "FUNDING_SCREENER_HISTORY_CANDIDATES",
                base.history_candidates as u64,
            ) as usize)
                .clamp(0, 100),
            history_days: base.history_days,
            history_ttl: base.history_ttl,
            max_results: base.max_results,
            matrix_history_assets: (u64_env(
                "FUNDING_MATRIX_HISTORY_ASSETS",
                base.matrix_history_assets as u64,
            ) as usize)
                .clamp(0, 80),
        }
    }
}

fn bool_env(key: &str, fallback: bool) -> bool {
    std::env::var(key)
        .ok()
        .map(|v| {
            !matches!(
                v.trim().to_ascii_lowercase().as_str(),
                "0" | "false" | "no" | "off"
            )
        })
        .unwrap_or(fallback)
}

fn u64_env(key: &str, fallback: u64) -> u64 {
    std::env::var(key)
        .ok()
        .and_then(|v| v.trim().parse().ok())
        .unwrap_or(fallback)
}

fn decimal_env(key: &str, fallback: Decimal) -> Decimal {
    std::env::var(key)
        .ok()
        .and_then(|v| v.trim().parse().ok())
        .unwrap_or(fallback)
}

fn bps(numerator: Decimal, denominator: Decimal) -> Decimal {
    if denominator <= Decimal::ZERO {
        Decimal::ZERO
    } else {
        numerator / denominator * dec!(10000)
    }
}

// ---------------------------------------------------------------------------
// Routes.
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FundingKind {
    PerpPerp,
    SpotPerp,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FundingLeg {
    pub venue: String,
    pub symbol: String,
    /// `perp` or `spot`.
    pub market: String,
    /// The price this leg opens at: the ask for a long, the bid for a short.
    pub price: Decimal,
    pub spread_bps: Decimal,
    /// Per interval; zero for spot.
    pub funding_rate: Decimal,
    pub interval_hours: u32,
    pub interval_known: bool,
    pub next_funding_ms: Option<i64>,
    pub volume_24h_usd: Decimal,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Projection {
    pub hours: u32,
    pub net_bps: Decimal,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FundingRoute {
    pub rank: usize,
    pub kind: FundingKind,
    pub base: String,
    pub long: FundingLeg,
    pub short: FundingLeg,
    /// Funding collected per hour at current rates, short minus long.
    pub hourly_carry_bps: Decimal,
    /// The headline a naive table shows: hourly carry x 8760, before costs.
    pub current_apr_pct: Decimal,
    pub cost_bps: Decimal,
    /// Hours of current carry needed to pay the costs.
    pub breakeven_hours: Option<Decimal>,
    /// Net at current rates for each of [`HORIZONS_HOURS`].
    pub projections: Vec<Projection>,
    /// What the two legs actually paid over the last week, scaled to seven
    /// days. `None` until history has been read.
    pub realized_7d_carry_bps: Option<Decimal>,
    pub realized_7d_net_bps: Option<Decimal>,
    /// Hours of history the realized figure covers.
    pub history_hours: Option<Decimal>,
    /// Share of the short leg's payments in the window that were positive
    /// (collected rather than paid).
    pub short_positive_share: Option<Decimal>,
    /// The smaller of the current and realized seven-day nets; the rank key.
    pub conservative_7d_net_bps: Decimal,
    /// Entry gap: the short leg's bid over the long leg's ask. Not charged;
    /// see module docs.
    pub price_gap_bps: Decimal,
    pub flags: Vec<String>,
    /// Other qualifying venue pairings for the same asset and kind, hidden
    /// behind this one so a single asset cannot fill the table.
    #[serde(default)]
    pub alternatives: usize,
    pub reject_reason: Option<String>,
}

impl FundingRoute {
    fn net_at(&self, hours: u32) -> Decimal {
        self.hourly_carry_bps * Decimal::from(hours) - self.cost_bps
    }
}

fn leg_from_perp(q: &PerpQuote, long: bool, config: &FundingScreenerConfig) -> FundingLeg {
    FundingLeg {
        venue: q.venue.clone(),
        symbol: q.symbol.clone(),
        market: "perp".into(),
        price: if long { q.ask } else { q.bid },
        spread_bps: if q.has_book {
            bps(q.ask - q.bid, q.mid()).round_dp(1)
        } else {
            config.no_book_spread_bps
        },
        funding_rate: q.funding_rate,
        interval_hours: q.interval_hours,
        interval_known: q.interval_known,
        next_funding_ms: q.next_funding_ms,
        volume_24h_usd: q.volume_24h_usd.round_dp(0),
    }
}

fn leg_from_spot(q: &SpotQuote) -> FundingLeg {
    FundingLeg {
        venue: q.venue.clone(),
        symbol: q.symbol.clone(),
        market: "spot".into(),
        price: q.ask,
        spread_bps: bps(q.ask - q.bid, (q.ask + q.bid) / Decimal::TWO).round_dp(1),
        funding_rate: Decimal::ZERO,
        interval_hours: 0,
        interval_known: true,
        next_funding_ms: None,
        volume_24h_usd: q.volume_24h_usd.round_dp(0),
    }
}

fn hourly_bps(leg: &FundingLeg) -> Decimal {
    if leg.market == "spot" || leg.interval_hours == 0 {
        Decimal::ZERO
    } else {
        leg.funding_rate / Decimal::from(leg.interval_hours) * dec!(10000)
    }
}

fn build_route(
    kind: FundingKind,
    base: &str,
    long: FundingLeg,
    short: FundingLeg,
    no_book: (bool, bool),
    config: &FundingScreenerConfig,
) -> FundingRoute {
    let fee = |leg: &FundingLeg| {
        if leg.market == "spot" {
            spot_taker_bps(&leg.venue)
        } else {
            perp_taker_bps(&leg.venue)
        }
    };
    // Open and close on both legs, plus each leg's full spread (half in, half
    // out).
    let cost_bps = (Decimal::TWO * (fee(&long) + fee(&short)) + long.spread_bps + short.spread_bps)
        .round_dp(1);
    let hourly = hourly_bps(&short) - hourly_bps(&long);
    let gap = bps(short.price - long.price, long.price).round_dp(1);

    let mut flags = Vec::new();
    for leg in [&long, &short] {
        if leg.market == "perp" && !leg.interval_known {
            flags.push(format!("{} funding interval assumed 8h", venue_label(&leg.venue)));
        }
    }
    if no_book.0 || no_book.1 {
        flags.push("one leg has no public book; spread assumed".to_string());
    }

    let mut route = FundingRoute {
        rank: 0,
        kind,
        base: base.to_string(),
        hourly_carry_bps: hourly.round_dp(3),
        current_apr_pct: (hourly * dec!(8760) / dec!(100)).round_dp(1),
        cost_bps,
        breakeven_hours: (hourly > Decimal::ZERO).then(|| (cost_bps / hourly).round_dp(1)),
        projections: Vec::new(),
        realized_7d_carry_bps: None,
        realized_7d_net_bps: None,
        history_hours: None,
        short_positive_share: None,
        conservative_7d_net_bps: Decimal::ZERO,
        price_gap_bps: gap,
        flags,
        alternatives: 0,
        reject_reason: None,
        long,
        short,
    };
    route.projections = HORIZONS_HOURS
        .iter()
        .map(|h| Projection {
            hours: *h,
            net_bps: route.net_at(*h).round_dp(1),
        })
        .collect();
    route.conservative_7d_net_bps = route.net_at(168).round_dp(1);
    route.reject_reason = first_rejection(&route, config);
    route
}

fn first_rejection(route: &FundingRoute, config: &FundingScreenerConfig) -> Option<String> {
    for leg in [&route.long, &route.short] {
        if leg.volume_24h_usd < config.min_volume_usd {
            return Some(format!(
                "thin market ({} {} trades ${} a day)",
                venue_label(&leg.venue), leg.market, leg.volume_24h_usd
            ));
        }
        if leg.spread_bps > config.max_leg_spread_bps {
            return Some(format!(
                "wide spread ({} {} {} bps)",
                venue_label(&leg.venue), leg.market, leg.spread_bps
            ));
        }
    }
    if route.hourly_carry_bps <= Decimal::ZERO {
        return Some("no funding to collect at current rates".to_string());
    }
    if route.net_at(168) < config.min_net_7d_bps {
        return Some(format!(
            "fees not covered within 7 days at current rates (net {} bps)",
            route.net_at(168).round_dp(1)
        ));
    }
    if let Some(realized) = route.realized_7d_net_bps
        && realized < config.min_net_7d_bps
    {
        return Some(format!(
            "last 7 days would not have paid (realized net {realized} bps)"
        ));
    }
    None
}

/// Perp and spot quotes per base asset.
/// Every quote that survived the consensus filter, per base asset.
pub type AssetQuotes = BTreeMap<String, (Vec<PerpQuote>, Vec<SpotQuote>)>;

/// Drop quotes whose price disagrees with the asset's cross-venue median.
fn consensus_filter(
    perps: Vec<PerpQuote>,
    spots: Vec<SpotQuote>,
    config: &FundingScreenerConfig,
) -> (AssetQuotes, usize) {
    let mut by_base: AssetQuotes = BTreeMap::new();
    for q in perps {
        by_base.entry(q.base.clone()).or_default().0.push(q);
    }
    for q in spots {
        // Spot only matters where a perp exists to hedge it.
        if let Some(entry) = by_base.get_mut(&q.base) {
            entry.1.push(q);
        }
    }
    let mut dropped = 0usize;
    for (perps, spots) in by_base.values_mut() {
        let mut mids: Vec<Decimal> = perps
            .iter()
            .map(PerpQuote::mid)
            .chain(spots.iter().map(|s| (s.bid + s.ask) / Decimal::TWO))
            .collect();
        if mids.len() < 2 {
            continue;
        }
        mids.sort();
        let median = mids[mids.len() / 2];
        let near =
            |mid: Decimal| bps((mid - median).abs(), median) <= config.max_price_deviation_bps;
        let before = perps.len() + spots.len();
        perps.retain(|q| near(q.mid()));
        spots.retain(|q| near((q.bid + q.ask) / Decimal::TWO));
        dropped += before - perps.len() - spots.len();
    }
    (by_base, dropped)
}

/// Every route at current rates, best seven-day net first. One perp/perp
/// route per venue pair and one spot/perp route per venue, per asset.
fn score_all(by_base: &AssetQuotes, config: &FundingScreenerConfig) -> Vec<FundingRoute> {
    let mut out = Vec::new();
    for (base, (perps, spots)) in by_base {
        for (i, a) in perps.iter().enumerate() {
            for b in &perps[i + 1..] {
                if a.venue == b.venue {
                    continue;
                }
                // Short the leg paying more funding per hour.
                let (long, short) = if a.hourly_rate() <= b.hourly_rate() {
                    (a, b)
                } else {
                    (b, a)
                };
                out.push(build_route(
                    FundingKind::PerpPerp,
                    base,
                    leg_from_perp(long, true, config),
                    leg_from_perp(short, false, config),
                    (!long.has_book, !short.has_book),
                    config,
                ));
            }
            // Cash-and-carry needs positive funding: shorting spot instead
            // means borrowing it, which this screen does not price.
            if a.funding_rate > Decimal::ZERO
                && let Some(s) = spots.iter().find(|s| s.venue == a.venue)
            {
                out.push(build_route(
                    FundingKind::SpotPerp,
                    base,
                    leg_from_spot(s),
                    leg_from_perp(a, false, config),
                    (false, !a.has_book),
                    config,
                ));
            }
        }
    }
    out.sort_by_key(|r| std::cmp::Reverse(r.conservative_7d_net_bps));
    out
}

/// Fold a week of settled funding into a route.
fn apply_history(
    route: &mut FundingRoute,
    long: Option<&[FundingPoint]>,
    short: &[FundingPoint],
    now_ms: i64,
    config: &FundingScreenerConfig,
) {
    let window_start = now_ms - config.history_days * 86_400_000;
    let in_window = |points: &[FundingPoint]| -> Vec<FundingPoint> {
        points
            .iter()
            .filter(|p| p.at_ms >= window_start)
            .copied()
            .collect()
    };
    let short = in_window(short);
    let long = long.map(in_window);
    let first = short
        .iter()
        .chain(long.iter().flatten())
        .map(|p| p.at_ms)
        .min();
    let Some(first) = first else { return };
    let covered_hours = Decimal::from((now_ms - first).max(0)) / dec!(3600000);
    // Less than a day says nothing about persistence.
    if covered_hours < dec!(24) {
        return;
    }
    let sum = |points: &[FundingPoint]| points.iter().map(|p| p.rate).sum::<Decimal>();
    let carry = (sum(&short) - long.as_deref().map(sum).unwrap_or_default()) * dec!(10000);
    let scaled = carry * dec!(168) / covered_hours;
    let realized_net = scaled - route.cost_bps;
    route.realized_7d_carry_bps = Some(scaled.round_dp(1));
    route.realized_7d_net_bps = Some(realized_net.round_dp(1));
    route.history_hours = Some(covered_hours.round_dp(0));
    if !short.is_empty() {
        let positive = short.iter().filter(|p| p.rate > Decimal::ZERO).count();
        route.short_positive_share =
            Some((Decimal::from(positive) / Decimal::from(short.len())).round_dp(2));
    }
    route.conservative_7d_net_bps = route.net_at(168).min(realized_net).round_dp(1);
    route.reject_reason = first_rejection(route, config);
}

// ---------------------------------------------------------------------------
// Snapshot and view.
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MarketStatus {
    pub venue: String,
    pub market: String,
    pub ok: bool,
    pub markets: usize,
    pub detail: Option<String>,
}

/// One extreme funding rate, for the "highest / lowest funding" lists.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FundingExtreme {
    pub venue: String,
    pub symbol: String,
    pub base: String,
    pub funding_rate: Decimal,
    pub interval_hours: u32,
    pub apr_pct: Decimal,
    pub volume_24h_usd: Decimal,
    pub next_funding_ms: Option<i64>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct FundingSnapshot {
    pub screened_at: Option<DateTime<Utc>>,
    pub status: String,
    pub perps_read: usize,
    pub assets_compared: usize,
    pub collisions_excluded: usize,
    pub histories_checked: usize,
    pub routes: Vec<FundingRoute>,
    pub rejected: Vec<FundingRoute>,
    pub highest_funding: Vec<FundingExtreme>,
    pub lowest_funding: Vec<FundingExtreme>,
    pub markets: Vec<MarketStatus>,
    /// The full quote table behind this cycle, kept for the terminal's
    /// matrices. Not serialized: the views expose what they need from it.
    #[serde(skip)]
    pub quotes: Arc<AssetQuotes>,
    /// Every perpetual read from the Solana venues this cycle, before the
    /// cross-venue price filter: a venue's own market list should show all of
    /// its markets, including those no other venue lists.
    #[serde(skip)]
    pub solana_perps: Arc<Vec<PerpQuote>>,
}

/// One market of a venue, for its market list.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VenueMarket {
    pub symbol: String,
    pub base: String,
    pub price: Decimal,
    pub funding_rate: Decimal,
    pub interval_hours: u32,
    /// Funding annualized, in percent. Positive: longs pay shorts.
    pub apr_pct: Decimal,
    pub volume_24h_usd: Decimal,
    /// Bid-ask spread in basis points; absent when no order book was read.
    pub spread_bps: Option<Decimal>,
    pub next_funding_ms: Option<i64>,
}

/// The Solana perpetual markets from the latest cycle, most traded first.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VenueMarketsView {
    pub screened_at: Option<DateTime<Utc>>,
    pub markets: Vec<VenueMarket>,
}

fn venue_markets(quotes: &[PerpQuote]) -> Vec<VenueMarket> {
    let mut rows: Vec<VenueMarket> = quotes
        .iter()
        .filter(|q| q.mid() > Decimal::ZERO)
        .map(|q| VenueMarket {
            symbol: q.symbol.clone(),
            base: q.base.clone(),
            price: q.mid(),
            funding_rate: q.funding_rate,
            interval_hours: q.interval_hours,
            apr_pct: (q.hourly_rate() * dec!(8760) * dec!(100)).round_dp(1),
            volume_24h_usd: q.volume_24h_usd.round_dp(0),
            spread_bps: q.has_book.then(|| ((q.ask - q.bid) / q.mid() * dec!(10000)).round_dp(1)),
            next_funding_ms: q.next_funding_ms,
        })
        .collect();
    rows.sort_by_key(|m| std::cmp::Reverse(m.volume_24h_usd));
    rows
}

/// What the terminal reads from the latest funding cycle.
pub struct TerminalInputs {
    pub screened_at: Option<DateTime<Utc>>,
    pub status: String,
    pub quotes: Arc<AssetQuotes>,
    pub markets: Vec<MarketStatus>,
    pub routes: Vec<FundingRoute>,
    pub rejected: Vec<FundingRoute>,
    /// Cached funding history per (venue, symbol), oldest first.
    pub history: HashMap<(String, String), Vec<FundingPoint>>,
}

#[derive(Debug, Clone, Default, Deserialize)]
pub struct FundingQuery {
    /// `perp_perp`, `spot_perp`, or absent for both.
    pub kind: Option<String>,
    /// Comma-separated venues; both legs must be in the set.
    pub venues: Option<String>,
    /// Include routes whose history has not been checked.
    pub include_unverified: Option<bool>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RejectionCount {
    pub reason: String,
    pub count: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FundingView {
    pub screened_at: Option<DateTime<Utc>>,
    pub status: String,
    pub perps_read: usize,
    pub assets_compared: usize,
    pub collisions_excluded: usize,
    pub histories_checked: usize,
    pub horizons_hours: Vec<u32>,
    pub routes: Vec<FundingRoute>,
    pub rejected_preview: Vec<FundingRoute>,
    pub rejection_summary: Vec<RejectionCount>,
    pub highest_funding: Vec<FundingExtreme>,
    pub lowest_funding: Vec<FundingExtreme>,
    pub markets: Vec<MarketStatus>,
    pub venues_available: Vec<String>,
    /// The subset of `venues_available` that are on-chain (self-custody) DEXes.
    #[serde(default)]
    pub venues_onchain: Vec<String>,
    /// The subset of `venues_onchain` that settle on Solana (one Solana wallet).
    #[serde(default)]
    pub venues_solana: Vec<String>,
    pub methodology: String,
}

pub fn methodology(config: &FundingScreenerConfig) -> String {
    format!(
        "Funding is read from every listed USD-margined perpetual on {} venues and compared per asset. \
         Perp/perp routes short the venue paying more funding per hour and long the one paying \
         less; spot/perp routes buy spot and short the perpetual on the same venue while funding \
         is positive. Costs are four taker fills at each venue's base-tier fee plus each leg's \
         spread. Projections assume today's rates hold, which they rarely do, so the best \
         candidates are also scored on what the same legs actually paid over the last {} days \
         and ranked on the smaller of the two. Routes need ${} of daily volume and a spread \
         under {} bps on both legs. Prices more than {}% from the asset's cross-venue median are \
         treated as a different asset. Margin, liquidation risk on the short leg, withdrawal \
         costs and borrow are not priced.",
        PERP_VENUES.len(),
        config.history_days,
        config.min_volume_usd.normalize(),
        config.max_leg_spread_bps.normalize(),
        (config.max_price_deviation_bps / dec!(100)).normalize(),
    )
}

fn build_view(
    snapshot: &FundingSnapshot,
    config: &FundingScreenerConfig,
    query: &FundingQuery,
) -> FundingView {
    let kind = match query.kind.as_deref() {
        Some("perp_perp") => Some(FundingKind::PerpPerp),
        Some("spot_perp") => Some(FundingKind::SpotPerp),
        _ => None,
    };
    let venues: Option<Vec<String>> = query
        .venues
        .as_deref()
        .map(|raw| {
            raw.split(',')
                .map(|v| v.trim().to_ascii_lowercase())
                .filter(|v| !v.is_empty())
                .collect::<Vec<_>>()
        })
        .filter(|v| !v.is_empty());
    let include_unverified = query.include_unverified.unwrap_or(false);
    let keep = |r: &FundingRoute| {
        kind.is_none_or(|k| r.kind == k)
            && venues
                .as_ref()
                .is_none_or(|set| set.contains(&r.long.venue) && set.contains(&r.short.venue))
    };

    // Best route per (asset, kind) after filtering, so a venue filter still
    // surfaces an asset whose overall best pairing is on an excluded venue.
    let mut routes: Vec<FundingRoute> = Vec::new();
    let mut seen: HashMap<(String, FundingKind), usize> = HashMap::new();
    for r in snapshot
        .routes
        .iter()
        .filter(|r| keep(r) && (include_unverified || r.realized_7d_net_bps.is_some()))
    {
        match seen.get(&(r.base.clone(), r.kind)) {
            Some(&i) => routes[i].alternatives += 1,
            None => {
                seen.insert((r.base.clone(), r.kind), routes.len());
                routes.push(r.clone());
            }
        }
    }
    routes.truncate(config.max_results);
    for (i, r) in routes.iter_mut().enumerate() {
        r.rank = i + 1;
    }
    let rejected_all: Vec<&FundingRoute> = snapshot.rejected.iter().filter(|r| keep(r)).collect();
    let mut summary: HashMap<String, usize> = HashMap::new();
    for r in &rejected_all {
        if let Some(reason) = &r.reject_reason {
            let kind = reason.split(" (").next().unwrap_or(reason).to_string();
            *summary.entry(kind).or_default() += 1;
        }
    }
    let mut rejection_summary: Vec<RejectionCount> = summary
        .into_iter()
        .map(|(reason, count)| RejectionCount { reason, count })
        .collect();
    rejection_summary.sort_by_key(|r| std::cmp::Reverse(r.count));

    FundingView {
        screened_at: snapshot.screened_at,
        status: if snapshot.screened_at.is_none() {
            "warming_up".into()
        } else {
            snapshot.status.clone()
        },
        perps_read: snapshot.perps_read,
        assets_compared: snapshot.assets_compared,
        collisions_excluded: snapshot.collisions_excluded,
        histories_checked: snapshot.histories_checked,
        horizons_hours: HORIZONS_HOURS.to_vec(),
        routes,
        rejected_preview: rejected_all.into_iter().take(25).cloned().collect(),
        rejection_summary,
        highest_funding: snapshot.highest_funding.clone(),
        lowest_funding: snapshot.lowest_funding.clone(),
        markets: snapshot.markets.clone(),
        venues_available: PERP_VENUES.iter().map(|v| v.to_string()).collect(),
        venues_onchain: ONCHAIN_PERP_VENUES.iter().map(|v| v.to_string()).collect(),
        venues_solana: SOLANA_PERP_VENUES.iter().map(|v| v.to_string()).collect(),
        methodology: methodology(config),
    }
}

fn extremes(
    by_base: &AssetQuotes,
    config: &FundingScreenerConfig,
) -> (Vec<FundingExtreme>, Vec<FundingExtreme>) {
    let mut all: Vec<FundingExtreme> = by_base
        .values()
        .flat_map(|(perps, _)| perps)
        .filter(|q| q.volume_24h_usd >= config.min_volume_usd)
        .map(|q| FundingExtreme {
            venue: q.venue.clone(),
            symbol: q.symbol.clone(),
            base: q.base.clone(),
            funding_rate: q.funding_rate,
            interval_hours: q.interval_hours,
            apr_pct: (q.hourly_rate() * dec!(8760) * dec!(100)).round_dp(1),
            volume_24h_usd: q.volume_24h_usd.round_dp(0),
            next_funding_ms: q.next_funding_ms,
        })
        .collect();
    all.sort_by_key(|e| std::cmp::Reverse(e.apr_pct));
    let highest = all.iter().take(15).cloned().collect();
    let lowest = all.iter().rev().take(15).cloned().collect();
    (highest, lowest)
}

/// Rejected routes kept for the view: the 200 nearest misses, plus every
/// route with both legs on Solana venues. There are only a few of those and a
/// "Solana only" filter should always be able to say why each was turned down.
fn keep_rejected(rejected: Vec<FundingRoute>) -> Vec<FundingRoute> {
    let solana = |r: &FundingRoute| {
        SOLANA_PERP_VENUES.contains(&r.long.venue.as_str()) && SOLANA_PERP_VENUES.contains(&r.short.venue.as_str())
    };
    rejected
        .into_iter()
        .enumerate()
        .filter(|(i, r)| *i < 200 || solana(r))
        .map(|(_, r)| r)
        .collect()
}

// ---------------------------------------------------------------------------
// Worker.
// ---------------------------------------------------------------------------

type HistoryKey = (String, String);

#[derive(Clone)]
pub struct FundingScreener {
    inner: Arc<Inner>,
}

struct Inner {
    config: FundingScreenerConfig,
    reader: MarketReader,
    latest: RwLock<FundingSnapshot>,
    history: RwLock<HashMap<HistoryKey, (Instant, Vec<FundingPoint>)>>,
    /// Long funding histories for replays, keyed by venue, symbol and days.
    replay_history: RwLock<HashMap<(String, String, i64), (Instant, Vec<FundingPoint>)>>,
}

impl FundingScreener {
    pub fn from_env() -> Self {
        Self {
            inner: Arc::new(Inner {
                config: FundingScreenerConfig::from_env(),
                reader: MarketReader::new(),
                latest: RwLock::new(FundingSnapshot::default()),
                history: RwLock::new(HashMap::new()),
                replay_history: RwLock::new(HashMap::new()),
            }),
        }
    }

    pub async fn view(&self, query: &FundingQuery) -> FundingView {
        build_view(&*self.inner.latest.read().await, &self.inner.config, query)
    }

    /// One cycle for `ARB_RUN_MODE=screen-funding`.
    pub async fn screen_once(&self, query: &FundingQuery) -> FundingView {
        let snapshot = self.run_cycle().await;
        *self.inner.latest.write().await = snapshot;
        self.view(query).await
    }

    pub fn spawn(&self) {
        if !self.inner.config.enabled {
            info!("funding screener disabled (FUNDING_SCREENER_ENABLED)");
            return;
        }
        let worker = self.clone();
        tokio::spawn(async move {
            let mut ticker = tokio::time::interval(worker.inner.config.interval);
            ticker.set_missed_tick_behavior(MissedTickBehavior::Skip);
            loop {
                ticker.tick().await;
                let snapshot = worker.run_cycle().await;
                crate::telemetry::record_scanner_run("funding");
                *worker.inner.latest.write().await = snapshot;
            }
        });
    }

    async fn run_cycle(&self) -> FundingSnapshot {
        let started = Instant::now();
        let config = &self.inner.config;

        let mut tasks = JoinSet::new();
        for venue in PERP_VENUES {
            let this = self.clone();
            tasks.spawn(async move {
                let result = this
                    .inner
                    .reader
                    .perps(venue)
                    .await
                    .map_err(|e| e.to_string());
                (venue.to_string(), "perp", result.map(Ok))
            });
        }
        for venue in funding_spot_venues() {
            let this = self.clone();
            tasks.spawn(async move {
                let result = this
                    .inner
                    .reader
                    .spots(venue)
                    .await
                    .map_err(|e| e.to_string());
                (venue.to_string(), "spot", result.map(Err))
            });
        }
        let mut perps = Vec::new();
        let mut spots = Vec::new();
        let mut markets = Vec::new();
        while let Some(joined) = tasks.join_next().await {
            let Ok((venue, market, result)) = joined else {
                continue;
            };
            let (ok, count, detail) = match result {
                Ok(Ok(p)) => {
                    let n = p.len();
                    perps.extend(p);
                    (true, n, None)
                }
                Ok(Err(s)) => {
                    let n = s.len();
                    spots.extend(s);
                    (true, n, None)
                }
                Err(error) => (false, 0, Some(error)),
            };
            markets.push(MarketStatus {
                venue,
                market: market.to_string(),
                ok,
                markets: count,
                detail,
            });
        }
        markets.sort_by(|a, b| {
            (a.market.clone(), a.venue.clone()).cmp(&(b.market.clone(), b.venue.clone()))
        });
        let failures = markets.iter().filter(|m| !m.ok).count();
        let perps_read = perps.len();

        let solana_perps: Vec<PerpQuote> =
            perps.iter().filter(|q| SOLANA_PERP_VENUES.contains(&q.venue.as_str())).cloned().collect();
        let (by_base, collisions) = consensus_filter(perps, spots, config);
        let (highest, lowest) = extremes(&by_base, config);
        let mut routes = score_all(&by_base, config);
        let histories_checked = self.check_histories(&mut routes).await;
        self.fetch_matrix_histories(&by_base).await;
        routes.sort_by_key(|r| std::cmp::Reverse(r.conservative_7d_net_bps));
        let (qualified, rejected): (Vec<_>, Vec<_>) =
            routes.into_iter().partition(|r| r.reject_reason.is_none());

        info!(
            perps_read,
            assets = by_base.len(),
            collisions,
            qualified = qualified.len(),
            histories_checked,
            failures,
            elapsed_ms = started.elapsed().as_millis() as u64,
            "funding screen complete"
        );
        if failures > 0 {
            warn!(failures, "funding screen completed with venue errors");
        }

        FundingSnapshot {
            screened_at: Some(Utc::now()),
            status: match failures {
                0 => "ok".into(),
                n if n == markets.len() => "unavailable".into(),
                _ => "partial".into(),
            },
            perps_read,
            assets_compared: by_base.len(),
            collisions_excluded: collisions,
            histories_checked,
            // Keep the qualified set whole so venue filters in the view still
            // find routes; the view truncates.
            routes: qualified,
            rejected: keep_rejected(rejected),
            highest_funding: highest,
            lowest_funding: lowest,
            markets,
            quotes: Arc::new(by_base),
            solana_perps: Arc::new(solana_perps),
        }
    }

    /// The Solana venues' own market list, from the latest cycle.
    pub async fn solana_markets(&self) -> VenueMarketsView {
        let latest = self.inner.latest.read().await;
        VenueMarketsView { screened_at: latest.screened_at, markets: venue_markets(&latest.solana_perps) }
    }

    /// Funding history for every listed perp of the most traded assets, so the
    /// terminal's matrix can show persistence and sign flips. Shares the route
    /// cache and its TTL, so a leg already read for a route is not re-read.
    async fn fetch_matrix_histories(&self, by_base: &AssetQuotes) {
        let n = self.inner.config.matrix_history_assets;
        if n == 0 {
            return;
        }
        let keys: Vec<HistoryKey> = top_assets_by_volume(by_base, n)
            .into_iter()
            .flat_map(|base| {
                by_base[&base]
                    .0
                    .iter()
                    .map(|p| (p.venue.clone(), p.symbol.clone()))
                    .collect::<Vec<_>>()
            })
            .collect();
        self.fetch_histories(&keys).await;
    }

    /// The latest cycle's quotes, routes and the cached histories.
    pub async fn terminal_inputs(&self) -> TerminalInputs {
        let snap = self.inner.latest.read().await;
        let history = self
            .inner
            .history
            .read()
            .await
            .iter()
            .map(|(k, (_, points))| (k.clone(), points.clone()))
            .collect();
        TerminalInputs {
            screened_at: snap.screened_at,
            status: snap.status.clone(),
            quotes: Arc::clone(&snap.quotes),
            markets: snap.markets.clone(),
            routes: snap.routes.clone(),
            rejected: snap.rejected.clone(),
            history,
        }
    }

    pub fn history_days(&self) -> i64 {
        self.inner.config.history_days
    }

    /// Read a week of funding for the legs of the best routes that clear every
    /// gate except history, then re-score them. Returns how many routes now
    /// carry a realized figure.
    async fn check_histories(&self, routes: &mut [FundingRoute]) -> usize {
        let config = &self.inner.config;
        // The best few pairings per asset, across as many assets as the budget
        // allows: the table shows one route per asset, and the runner-up
        // pairings are what a venue filter falls back to.
        let mut per_asset: HashMap<(String, FundingKind), usize> = HashMap::new();
        let picks: Vec<usize> = routes
            .iter()
            .enumerate()
            .filter(|(_, r)| r.reject_reason.is_none())
            .filter(|(_, r)| {
                let n = per_asset.entry((r.base.clone(), r.kind)).or_default();
                *n += 1;
                *n <= HISTORY_PAIRINGS_PER_ASSET
            })
            .take(config.history_candidates)
            .map(|(i, _)| i)
            .collect();
        // DEX-only routes rarely make the overall cut, so a few more of them
        // are checked: the on-chain venue filter would otherwise show none
        // verified.
        let onchain = |v: &str| ONCHAIN_PERP_VENUES.contains(&v);
        let mut picks = picks;
        let mut per_asset_dex: HashMap<String, usize> = HashMap::new();
        let extra: Vec<usize> = routes
            .iter()
            .enumerate()
            .filter(|(i, r)| {
                r.reject_reason.is_none()
                    && !picks.contains(i)
                    && onchain(&r.long.venue)
                    && onchain(&r.short.venue)
            })
            .filter(|(_, r)| {
                let n = per_asset_dex.entry(r.base.clone()).or_default();
                *n += 1;
                *n <= HISTORY_PAIRINGS_PER_ASSET
            })
            .take(ONCHAIN_HISTORY_EXTRA)
            .map(|(i, _)| i)
            .collect();
        picks.extend(extra);
        let mut wanted: Vec<HistoryKey> = Vec::new();
        for &i in &picks {
            for leg in [&routes[i].long, &routes[i].short] {
                let key = (leg.venue.clone(), leg.symbol.clone());
                if leg.market == "perp" && !wanted.contains(&key) {
                    wanted.push(key);
                }
            }
        }
        self.fetch_histories(&wanted).await;

        let now_ms = Utc::now().timestamp_millis();
        let cache = self.inner.history.read().await;
        let mut checked = 0;
        for &i in &picks {
            let route = &mut routes[i];
            let short = cache.get(&(route.short.venue.clone(), route.short.symbol.clone()));
            let long = if route.long.market == "perp" {
                match cache.get(&(route.long.venue.clone(), route.long.symbol.clone())) {
                    Some((_, points)) => Some(points.as_slice()),
                    None => continue,
                }
            } else {
                None
            };
            let Some((_, short)) = short else { continue };
            apply_history(route, long, short, now_ms, config);
            if route.realized_7d_net_bps.is_some() {
                checked += 1;
            } else {
                route
                    .flags
                    .push("less than a day of funding history".to_string());
            }
        }
        checked
    }

    async fn fetch_histories(&self, keys: &[HistoryKey]) {
        let config = &self.inner.config;
        let stale: Vec<HistoryKey> = {
            let cache = self.inner.history.read().await;
            keys.iter()
                .filter(|k| {
                    cache
                        .get(*k)
                        .is_none_or(|(at, _)| at.elapsed() >= config.history_ttl)
                })
                .cloned()
                .collect()
        };
        // Venues with a costly history endpoint get a few reads per batch, in
        // the order asked for (best routes first); later cycles read the rest.
        let mut per_venue: HashMap<String, usize> = HashMap::new();
        let stale: Vec<HistoryKey> = stale
            .into_iter()
            .filter(|key| {
                let n = per_venue.entry(key.0.clone()).or_default();
                *n += 1;
                history_reads_per_batch(&key.0).is_none_or(|cap| *n <= cap)
            })
            .collect();
        if stale.is_empty() {
            return;
        }
        let since = Utc::now().timestamp_millis() - config.history_days * 86_400_000;
        let permits = Arc::new(Semaphore::new(6));
        let mut tasks = JoinSet::new();
        for key in stale {
            let this = self.clone();
            let permits = Arc::clone(&permits);
            tasks.spawn(async move {
                let _permit = permits.acquire_owned().await;
                let result = this
                    .inner
                    .reader
                    .funding_history(&key.0, &key.1, since)
                    .await;
                (key, result.map_err(|e| e.to_string()))
            });
        }
        while let Some(joined) = tasks.join_next().await {
            let Ok((key, result)) = joined else { continue };
            match result {
                Ok(points) => {
                    self.inner
                        .history
                        .write()
                        .await
                        .insert(key, (Instant::now(), points));
                }
                Err(error) => {
                    warn!(venue = %key.0, symbol = %key.1, %error, "funding history unavailable")
                }
            }
        }
        // Bound the cache to what recent cycles asked for.
        let mut cache = self.inner.history.write().await;
        cache.retain(|_, (at, _)| at.elapsed() < config.history_ttl * 6);
    }
}

// ---------------------------------------------------------------------------
// Replay: one route's real funding history under three exit rules.
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Deserialize)]
pub struct ReplayQuery {
    pub long_venue: String,
    pub long_symbol: String,
    /// `spot` or `perp`.
    pub long_market: String,
    pub short_venue: String,
    pub short_symbol: String,
    /// History asked for, in days (14 to 365, default 90).
    pub days: Option<i64>,
    /// Leverage on each perp leg (1 to 5, default 1).
    pub leverage: Option<f64>,
}

#[derive(Debug, Clone, Serialize)]
pub struct ReplayView {
    pub days_requested: i64,
    pub leverage: f64,
    /// `screen` when the route's costs came from the latest screen (its live
    /// spreads), `fee_table` when it was not on screen and spreads were assumed.
    pub cost_source: &'static str,
    pub report: crate::carry_replay::ReplayReport,
    pub methodology: &'static str,
}

const REPLAY_MAX_PAGES: usize = 20;

fn valid_symbol(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= 40
        && s.chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '/' | ':'))
}

fn to_settlements(points: &[FundingPoint]) -> Vec<crate::carry_replay::Settlement> {
    use rust_decimal::prelude::ToPrimitive;
    points
        .iter()
        .filter_map(|p| {
            Some(crate::carry_replay::Settlement {
                at_ms: p.at_ms,
                rate: p.rate.to_f64()?,
            })
        })
        .collect()
}

impl FundingScreener {
    /// Replay a funding route on its real history. Errors are the caller's
    /// (bad input, too little history) or the venue's (history unreadable).
    pub async fn replay(&self, q: &ReplayQuery) -> Result<ReplayView, String> {
        use rust_decimal::prelude::ToPrimitive;
        let spot_long = match q.long_market.as_str() {
            "spot" => true,
            "perp" => false,
            _ => return Err("long_market must be spot or perp".into()),
        };
        let long_ok = if spot_long {
            funding_spot_venues().contains(&q.long_venue.as_str()) && q.long_venue == q.short_venue
        } else {
            PERP_VENUES.contains(&q.long_venue.as_str())
        };
        if !long_ok || !PERP_VENUES.contains(&q.short_venue.as_str()) {
            return Err("unknown venue for this route".into());
        }
        if !valid_symbol(&q.long_symbol) || !valid_symbol(&q.short_symbol) {
            return Err("invalid symbol".into());
        }
        let days = q.days.unwrap_or(90).clamp(14, 365);
        let leverage = q.leverage.unwrap_or(1.0);
        if !leverage.is_finite() || !(1.0..=5.0).contains(&leverage) {
            return Err("leverage must be between 1 and 5".into());
        }

        let (cost_bps, cost_source) = self.replay_cost(q, spot_long).await;
        let since = Utc::now().timestamp_millis() - days * 86_400_000;
        let short = self
            .replay_history(&q.short_venue, &q.short_symbol, days, since)
            .await?;
        let long = if spot_long {
            None
        } else {
            Some(
                self.replay_history(&q.long_venue, &q.long_symbol, days, since)
                    .await?,
            )
        };
        let input = crate::carry_replay::ReplayInput {
            short: to_settlements(&short),
            long: long.as_deref().map(to_settlements),
            round_trip_cost_bps: cost_bps.to_f64().unwrap_or(0.0),
            leverage,
            rules: crate::carry_replay::Rules::default(),
        };
        let report = crate::carry_replay::replay(&input)?;
        Ok(ReplayView {
            days_requested: days,
            leverage,
            cost_source,
            report,
            methodology: crate::carry_replay::methodology(),
        })
    }

    /// The route's round-trip cost from the latest screen when it is there;
    /// otherwise the fee table plus the screener's assumed per-leg spread.
    async fn replay_cost(&self, q: &ReplayQuery, spot_long: bool) -> (Decimal, &'static str) {
        let latest = self.inner.latest.read().await;
        let matches = |r: &&FundingRoute| {
            r.long.venue == q.long_venue
                && r.long.symbol == q.long_symbol
                && r.long.market == q.long_market
                && r.short.venue == q.short_venue
                && r.short.symbol == q.short_symbol
        };
        if let Some(route) = latest
            .routes
            .iter()
            .chain(latest.rejected.iter())
            .find(matches)
        {
            return (route.cost_bps, "screen");
        }
        let long_fee = if spot_long {
            spot_taker_bps(&q.long_venue)
        } else {
            perp_taker_bps(&q.long_venue)
        };
        let spreads = Decimal::TWO * self.inner.config.no_book_spread_bps;
        (
            Decimal::TWO * (long_fee + perp_taker_bps(&q.short_venue)) + spreads,
            "fee_table",
        )
    }

    async fn replay_history(
        &self,
        venue: &str,
        symbol: &str,
        days: i64,
        since: i64,
    ) -> Result<Vec<FundingPoint>, String> {
        let key = (venue.to_string(), symbol.to_string(), days);
        let ttl = self.inner.config.history_ttl;
        if let Some((at, points)) = self.inner.replay_history.read().await.get(&key) {
            if at.elapsed() < ttl {
                return Ok(points.clone());
            }
        }
        let points = self
            .inner
            .reader
            .funding_history_paged(venue, symbol, since, REPLAY_MAX_PAGES)
            .await
            .map_err(|e| format!("{} funding history unavailable: {e}", venue_label(venue)))?;
        let mut cache = self.inner.replay_history.write().await;
        cache.retain(|_, (at, _)| at.elapsed() < ttl);
        if cache.len() < 256 {
            cache.insert(key, (Instant::now(), points.clone()));
        }
        Ok(points)
    }
}

/// Base assets ranked by summed perp volume, largest first.
pub fn top_assets_by_volume(by_base: &AssetQuotes, n: usize) -> Vec<String> {
    let mut ranked: Vec<(String, Decimal)> = by_base
        .iter()
        .map(|(base, (perps, _))| (base.clone(), perps.iter().map(|p| p.volume_24h_usd).sum()))
        .collect();
    ranked.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
    ranked.into_iter().take(n).map(|(b, _)| b).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn venue_market_list_is_ordered_by_volume_and_annualizes_hourly_funding() {
        let mut big = perp("pacifica", "SOL", dec!(0.00001), 1);
        big.volume_24h_usd = dec!(9000000);
        let mut small = perp("pacifica", "NVDA", dec!(-0.00002), 1);
        small.volume_24h_usd = dec!(1000);
        small.has_book = false;
        let mut dead = perp("pacifica", "DEAD", dec!(0), 1);
        dead.bid = Decimal::ZERO;
        dead.ask = Decimal::ZERO;
        let rows = venue_markets(&[small, dead, big.clone()]);
        assert_eq!(rows.iter().map(|m| m.base.as_str()).collect::<Vec<_>>(), ["SOL", "NVDA"]);
        // 0.001% an hour is 8.76% a year.
        assert_eq!(rows[0].apr_pct, dec!(8.8));
        assert_eq!(rows[0].price, big.mid());
        assert_eq!(rows[0].spread_bps, Some(((big.ask - big.bid) / big.mid() * dec!(10000)).round_dp(1)));
        assert_eq!(rows[1].apr_pct, dec!(-17.5));
        assert_eq!(rows[1].spread_bps, None, "no spread is claimed without a book");
    }

    fn perp(venue: &str, base: &str, rate: Decimal, interval: u32) -> PerpQuote {
        PerpQuote {
            venue: venue.into(),
            symbol: format!("{base}USDT"),
            base: base.into(),
            bid: dec!(100),
            ask: dec!(100.01),
            has_book: true,
            funding_rate: rate,
            interval_hours: interval,
            interval_known: true,
            next_funding_ms: None,
            volume_24h_usd: dec!(50000000),
        }
    }

    fn spot(venue: &str, base: &str) -> SpotQuote {
        SpotQuote {
            venue: venue.into(),
            symbol: format!("{base}USDT"),
            base: base.into(),
            bid: dec!(100),
            ask: dec!(100.01),
            volume_24h_usd: dec!(50000000),
        }
    }

    fn routes_for(perps: Vec<PerpQuote>, spots: Vec<SpotQuote>) -> Vec<FundingRoute> {
        let config = FundingScreenerConfig::default();
        let (by_base, _) = consensus_filter(perps, spots, &config);
        score_all(&by_base, &config)
    }

    #[test]
    fn shorts_the_venue_paying_more_per_hour_not_per_interval() {
        // 4 bps per 8h (0.5/h) against 3 bps per 1h: the hourly venue pays
        // more even though its quoted rate is smaller.
        let routes = routes_for(
            vec![
                perp("binance", "ZK", dec!(0.0004), 8),
                perp("hyperliquid", "ZK", dec!(0.0003), 1),
            ],
            vec![],
        );
        let r = &routes[0];
        assert_eq!(r.short.venue, "hyperliquid");
        assert_eq!(r.hourly_carry_bps, dec!(2.5));
        assert_eq!(r.current_apr_pct, dec!(219.0));
    }

    #[test]
    fn costs_are_four_fills_plus_spreads() {
        let routes = routes_for(
            vec![
                perp("binance", "X", dec!(0), 8),
                perp("bybit", "X", dec!(0.001), 8),
            ],
            vec![],
        );
        let r = &routes[0];
        // 2 * (5 + 5.5) fees + two 1 bp spreads.
        assert_eq!(r.cost_bps, dec!(23.0));
        assert_eq!(
            r.projections
                .iter()
                .find(|p| p.hours == 24)
                .unwrap()
                .net_bps,
            dec!(7.0)
        );
        assert_eq!(r.breakeven_hours, Some(dec!(18.4)));
    }

    #[test]
    fn spot_perp_only_for_positive_funding_on_the_same_venue() {
        let routes = routes_for(
            vec![
                perp("binance", "A", dec!(0.0005), 8),
                perp("okx", "B", dec!(-0.0005), 8),
            ],
            vec![spot("binance", "A"), spot("okx", "B"), spot("bybit", "A")],
        );
        let carry: Vec<&FundingRoute> = routes
            .iter()
            .filter(|r| r.kind == FundingKind::SpotPerp)
            .collect();
        assert_eq!(carry.len(), 1);
        assert_eq!(carry[0].long.venue, "binance");
        assert_eq!(carry[0].long.market, "spot");
        assert_eq!(carry[0].short.venue, "binance");
    }

    #[test]
    fn mismatched_prices_are_treated_as_different_assets() {
        let mut scaled = perp("bybit", "PEPE", dec!(0.001), 8);
        scaled.bid = dec!(10000);
        scaled.ask = dec!(10001);
        let config = FundingScreenerConfig::default();
        let (by_base, dropped) = consensus_filter(
            vec![
                perp("binance", "PEPE", dec!(0), 8),
                perp("okx", "PEPE", dec!(0), 8),
                scaled,
            ],
            vec![],
            &config,
        );
        assert_eq!(dropped, 1);
        assert_eq!(by_base["PEPE"].0.len(), 2);
    }

    #[test]
    fn thin_or_wide_legs_are_rejected() {
        let mut thin = perp("bybit", "X", dec!(0.002), 8);
        thin.volume_24h_usd = dec!(1000);
        let routes = routes_for(vec![perp("binance", "X", dec!(0), 8), thin], vec![]);
        assert!(
            routes[0]
                .reject_reason
                .as_deref()
                .unwrap()
                .starts_with("thin market")
        );
    }

    #[test]
    fn a_spike_that_history_does_not_support_is_rejected() {
        let config = FundingScreenerConfig::default();
        let mut routes = routes_for(
            vec![
                perp("binance", "X", dec!(0), 8),
                perp("bybit", "X", dec!(0.002), 8),
            ],
            vec![],
        );
        let route = &mut routes[0];
        assert!(
            route.reject_reason.is_none(),
            "spike looks great on current rates"
        );
        let now = 1_000 * 86_400_000i64;
        // A week of near-zero funding on the short leg, flat on the long one.
        let short: Vec<FundingPoint> = (1..=21)
            .map(|i| FundingPoint {
                at_ms: now - i * 8 * 3_600_000,
                rate: dec!(0.00001),
            })
            .collect();
        let long: Vec<FundingPoint> = (1..=21)
            .map(|i| FundingPoint {
                at_ms: now - i * 8 * 3_600_000,
                rate: Decimal::ZERO,
            })
            .collect();
        apply_history(route, Some(&long), &short, now, &config);
        assert_eq!(route.history_hours, Some(dec!(168)));
        assert_eq!(route.realized_7d_carry_bps, Some(dec!(2.1)));
        assert!(route.conservative_7d_net_bps < Decimal::ZERO);
        assert!(
            route
                .reject_reason
                .as_deref()
                .unwrap()
                .starts_with("last 7 days")
        );
        assert_eq!(route.short_positive_share, Some(dec!(1)));
    }

    #[test]
    fn under_a_day_of_history_is_not_used() {
        let config = FundingScreenerConfig::default();
        let mut routes = routes_for(
            vec![
                perp("binance", "X", dec!(0), 8),
                perp("bybit", "X", dec!(0.002), 8),
            ],
            vec![],
        );
        let now = 1_000 * 86_400_000i64;
        let short = vec![FundingPoint {
            at_ms: now - 3_600_000,
            rate: dec!(0.002),
        }];
        apply_history(&mut routes[0], Some(&[]), &short, now, &config);
        assert!(routes[0].realized_7d_net_bps.is_none());
    }

    #[test]
    fn view_shows_one_route_per_asset_and_counts_the_rest() {
        let config = FundingScreenerConfig::default();
        let mut routes = routes_for(
            vec![
                perp("binance", "X", dec!(0), 8),
                perp("okx", "X", dec!(0), 8),
                perp("bybit", "X", dec!(0.002), 8),
            ],
            vec![],
        );
        // The snapshot only ever holds qualified routes.
        routes.retain(|r| r.reject_reason.is_none());
        for r in &mut routes {
            r.realized_7d_net_bps = Some(dec!(50));
        }
        let snapshot = FundingSnapshot {
            screened_at: Some(Utc::now()),
            status: "ok".into(),
            routes,
            ..Default::default()
        };
        let view = build_view(&snapshot, &config, &FundingQuery::default());
        assert_eq!(view.routes.len(), 1);
        assert_eq!(view.routes[0].alternatives, 1);
        let okx_only = FundingQuery {
            venues: Some("okx,bybit".into()),
            ..Default::default()
        };
        let filtered = build_view(&snapshot, &config, &okx_only);
        assert_eq!(filtered.routes[0].long.venue, "okx");
        assert_eq!(filtered.routes[0].alternatives, 0);
    }

    #[test]
    fn view_hides_unverified_by_default_and_filters_venues() {
        let config = FundingScreenerConfig::default();
        let mut routes = routes_for(
            vec![
                perp("binance", "X", dec!(0), 8),
                perp("bybit", "X", dec!(0.002), 8),
            ],
            vec![],
        );
        let snapshot = FundingSnapshot {
            screened_at: Some(Utc::now()),
            status: "ok".into(),
            routes: routes.clone(),
            ..Default::default()
        };
        assert!(
            build_view(&snapshot, &config, &FundingQuery::default())
                .routes
                .is_empty()
        );
        let with = FundingQuery {
            include_unverified: Some(true),
            ..Default::default()
        };
        assert_eq!(build_view(&snapshot, &config, &with).routes.len(), 1);
        let other_venues = FundingQuery {
            include_unverified: Some(true),
            venues: Some("binance,okx".into()),
            ..Default::default()
        };
        assert!(
            build_view(&snapshot, &config, &other_venues)
                .routes
                .is_empty()
        );
        routes[0].realized_7d_net_bps = Some(dec!(50));
        let verified = FundingSnapshot { routes, ..snapshot };
        assert_eq!(
            build_view(&verified, &config, &FundingQuery::default())
                .routes
                .len(),
            1
        );
    }
}
