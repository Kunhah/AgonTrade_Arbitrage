//! Triangular arbitrage screener: three trades inside one venue that start
//! and end in the same asset (USDT -> ALT -> BTC -> USDT).
//!
//! No transfer, no second venue - but three taker fees, and a loop that only
//! exists for as long as the slowest of three books stays put. On liquid
//! venues the honest answer is almost always "nothing clears fees", so the
//! closest loops are shown with their shortfall rather than hidden.
//!
//! # Phantom loops
//!
//! Bulk tickers include markets that are halted, delisted-but-listed, or so
//! thin their last quote is days old. Those produce loops that look like a
//! 30% free lunch. Two gates remove them: every leg needs real 24h volume, and
//! every market's price must agree with what the venue's USDT markets imply
//! for the same two assets. A market that disagrees by more than
//! `max_market_deviation_bps` is stale, not an opportunity.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::{Duration, Instant};

use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use serde::{Deserialize, Serialize};
use tokio::sync::RwLock;
use tokio::task::JoinSet;
use tokio::time::MissedTickBehavior;
use tracing::{info, warn};

use crate::market_universe::{MarketReader, PairQuote, SPOT_VENUES, spot_taker_bps};

#[derive(Debug, Clone)]
pub struct TriangularConfig {
    pub enabled: bool,
    pub interval: Duration,
    /// Assets a loop may start and end in.
    pub start_assets: Vec<String>,
    pub min_leg_volume_usd: Decimal,
    pub max_leg_spread_bps: Decimal,
    pub max_market_deviation_bps: Decimal,
    /// Smallest loop worth listing, in USD through the thinnest level.
    pub min_capacity_usd: Decimal,
    pub min_net_bps: Decimal,
    pub max_results: usize,
}

impl Default for TriangularConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            interval: Duration::from_secs(60),
            start_assets: ["USDT", "USDC", "BTC", "ETH"].map(String::from).to_vec(),
            min_leg_volume_usd: dec!(50000),
            max_leg_spread_bps: dec!(100),
            max_market_deviation_bps: dec!(300),
            min_capacity_usd: dec!(100),
            min_net_bps: dec!(5),
            max_results: 30,
        }
    }
}

impl TriangularConfig {
    pub fn from_env() -> Self {
        let base = Self::default();
        let env_bool = |k: &str, f: bool| {
            std::env::var(k)
                .ok()
                .map(|v| {
                    !matches!(
                        v.trim().to_ascii_lowercase().as_str(),
                        "0" | "false" | "no" | "off"
                    )
                })
                .unwrap_or(f)
        };
        let env_dec = |k: &str, f: Decimal| {
            std::env::var(k)
                .ok()
                .and_then(|v| v.trim().parse().ok())
                .unwrap_or(f)
        };
        Self {
            enabled: env_bool("TRIANGULAR_SCREENER_ENABLED", base.enabled),
            interval: Duration::from_secs(
                std::env::var("TRIANGULAR_SCREENER_INTERVAL_SECS")
                    .ok()
                    .and_then(|v| v.trim().parse().ok())
                    .unwrap_or(base.interval.as_secs())
                    .clamp(15, 3600),
            ),
            min_leg_volume_usd: env_dec("TRIANGULAR_MIN_LEG_VOLUME_USD", base.min_leg_volume_usd),
            min_net_bps: env_dec("TRIANGULAR_MIN_NET_BPS", base.min_net_bps),
            ..base
        }
    }
}

fn bps(numerator: Decimal, denominator: Decimal) -> Decimal {
    if denominator <= Decimal::ZERO {
        Decimal::ZERO
    } else {
        numerator / denominator * dec!(10000)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TriangleLeg {
    pub symbol: String,
    /// `buy` (pay quote, receive base at the ask) or `sell` (at the bid).
    pub side: String,
    pub from: String,
    pub to: String,
    pub price: Decimal,
    /// USD value resting at the level this leg takes; `None` if unpublished.
    pub level_usd: Option<Decimal>,
    pub volume_24h_usd: Decimal,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TriangleRoute {
    pub rank: usize,
    pub venue: String,
    /// e.g. `["USDT", "SOL", "BTC", "USDT"]`.
    pub path: Vec<String>,
    pub legs: Vec<TriangleLeg>,
    /// Loop return before fees.
    pub gross_bps: Decimal,
    pub fee_bps: Decimal,
    pub net_bps: Decimal,
    /// The most that fits through the thinnest level, in USD.
    pub capacity_usd: Option<Decimal>,
    pub reject_reason: Option<String>,
}

/// One directed conversion inside a venue.
#[derive(Clone)]
struct Edge {
    to: String,
    /// Units of `to` per unit of `from`, before fees.
    rate: Decimal,
    leg: TriangleLeg,
}

/// USD value of one unit of each asset, from the venue's own markets: USDT
/// is 1, anything with a USDT market is its mid, anything else is priced
/// through BTC or ETH.
fn usd_prices(pairs: &[PairQuote]) -> HashMap<String, Decimal> {
    let mut prices: HashMap<String, Decimal> = HashMap::from([("USDT".to_string(), Decimal::ONE)]);
    let mid = |p: &PairQuote| (p.bid + p.ask) / Decimal::TWO;
    for p in pairs.iter().filter(|p| p.quote == "USDT") {
        prices.insert(p.base.clone(), mid(p));
    }
    for p in pairs.iter().filter(|p| p.base == "USDT") {
        // `USDTTRY`: one USDT buys `mid` TRY.
        if mid(p) > Decimal::ZERO {
            prices
                .entry(p.quote.clone())
                .or_insert(Decimal::ONE / mid(p));
        }
    }
    for via in ["BTC", "ETH"] {
        let Some(via_usd) = prices.get(via).copied() else {
            continue;
        };
        for p in pairs.iter().filter(|p| p.quote == via) {
            prices.entry(p.base.clone()).or_insert(mid(p) * via_usd);
        }
    }
    prices
}

/// Markets that pass the volume, spread and consistency gates, as edges.
fn build_graph(
    pairs: &[PairQuote],
    usd: &HashMap<String, Decimal>,
    config: &TriangularConfig,
) -> (HashMap<String, Vec<Edge>>, usize) {
    let mut graph: HashMap<String, Vec<Edge>> = HashMap::new();
    let mut stale = 0usize;
    for p in pairs {
        let (Some(base_usd), Some(quote_usd)) = (usd.get(&p.base), usd.get(&p.quote)) else {
            continue;
        };
        let mid = (p.bid + p.ask) / Decimal::TWO;
        let volume_usd = p.quote_volume * quote_usd;
        if volume_usd < config.min_leg_volume_usd
            || bps(p.ask - p.bid, mid) > config.max_leg_spread_bps
        {
            continue;
        }
        // A USDT market sets the reference itself, so only cross markets can
        // disagree with it.
        if p.quote != "USDT" && p.base != "USDT" && *quote_usd > Decimal::ZERO {
            let implied = base_usd / quote_usd;
            if bps((mid - implied).abs(), implied) > config.max_market_deviation_bps {
                stale += 1;
                continue;
            }
        }
        let level = |size: Option<Decimal>| size.map(|s| (s * base_usd).round_dp(0));
        // Buying base with quote at the ask.
        graph.entry(p.quote.clone()).or_default().push(Edge {
            to: p.base.clone(),
            rate: Decimal::ONE / p.ask,
            leg: TriangleLeg {
                symbol: p.symbol.clone(),
                side: "buy".into(),
                from: p.quote.clone(),
                to: p.base.clone(),
                price: p.ask,
                level_usd: level(p.ask_size),
                volume_24h_usd: volume_usd.round_dp(0),
            },
        });
        // Selling base for quote at the bid.
        graph.entry(p.base.clone()).or_default().push(Edge {
            to: p.quote.clone(),
            rate: p.bid,
            leg: TriangleLeg {
                symbol: p.symbol.clone(),
                side: "sell".into(),
                from: p.base.clone(),
                to: p.quote.clone(),
                price: p.bid,
                level_usd: level(p.bid_size),
                volume_24h_usd: volume_usd.round_dp(0),
            },
        });
    }
    (graph, stale)
}

/// Every three-leg loop from each start asset on one venue, best first.
fn find_loops(
    venue: &str,
    pairs: &[PairQuote],
    config: &TriangularConfig,
) -> (Vec<TriangleRoute>, usize) {
    let usd = usd_prices(pairs);
    let (graph, stale) = build_graph(pairs, &usd, config);
    let fee_bps = spot_taker_bps(venue);
    let keep = Decimal::ONE - fee_bps / dec!(10000);
    let mut seen: HashMap<Vec<String>, ()> = HashMap::new();
    let mut out = Vec::new();
    for start in &config.start_assets {
        let Some(first) = graph.get(start) else {
            continue;
        };
        for a in first {
            if &a.to == start {
                continue;
            }
            let Some(second) = graph.get(&a.to) else {
                continue;
            };
            for b in second {
                if &b.to == start || b.to == a.to {
                    continue;
                }
                let Some(c) = graph
                    .get(&b.to)
                    .and_then(|edges| edges.iter().find(|e| &e.to == start))
                else {
                    continue;
                };
                // One loop, three rotations: keep the first one met.
                let mut key = vec![start.clone(), a.to.clone(), b.to.clone()];
                let min = key
                    .iter()
                    .enumerate()
                    .min_by_key(|(_, s)| s.as_str())
                    .map(|(i, _)| i)
                    .unwrap_or(0);
                key.rotate_left(min);
                if seen.insert(key, ()).is_some() {
                    continue;
                }
                let gross = a.rate * b.rate * c.rate;
                let net = gross * keep * keep * keep;
                let capacity = [&a.leg, &b.leg, &c.leg]
                    .iter()
                    .map(|l| l.level_usd)
                    .collect::<Option<Vec<_>>>()
                    .and_then(|levels| levels.into_iter().min());
                let net_bps = ((net - Decimal::ONE) * dec!(10000)).round_dp(1);
                let reject_reason = if net_bps < config.min_net_bps {
                    Some(format!("fees not covered (net {net_bps} bps)"))
                } else if capacity.is_some_and(|c| c < config.min_capacity_usd) {
                    Some(format!(
                        "too thin (${} through the smallest level)",
                        capacity.unwrap_or_default()
                    ))
                } else {
                    None
                };
                out.push(TriangleRoute {
                    rank: 0,
                    venue: venue.to_string(),
                    path: vec![start.clone(), a.to.clone(), b.to.clone(), start.clone()],
                    legs: vec![a.leg.clone(), b.leg.clone(), c.leg.clone()],
                    gross_bps: ((gross - Decimal::ONE) * dec!(10000)).round_dp(1),
                    fee_bps: fee_bps * dec!(3),
                    net_bps,
                    capacity_usd: capacity,
                    reject_reason,
                });
            }
        }
    }
    out.sort_by_key(|r| std::cmp::Reverse(r.net_bps));
    (out, stale)
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VenueScan {
    pub venue: String,
    pub ok: bool,
    pub markets: usize,
    pub loops: usize,
    pub stale_markets_excluded: usize,
    pub best_net_bps: Option<Decimal>,
    pub detail: Option<String>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct TriangularSnapshot {
    pub screened_at: Option<DateTime<Utc>>,
    pub status: String,
    pub venues: Vec<VenueScan>,
    pub routes: Vec<TriangleRoute>,
    /// The closest loops that do not clear, so an empty table still says
    /// how far away profit is.
    pub closest: Vec<TriangleRoute>,
    pub methodology: String,
}

pub fn methodology(config: &TriangularConfig) -> String {
    format!(
        "Each venue's spot tickers are read in bulk and every three-trade loop starting from {} \
         is priced at the best bid and ask, net of three base-tier taker fees. Every leg needs \
         ${} of 24h volume and a spread under {} bps, and a cross market whose price disagrees \
         by more than {}% with what the venue's USDT markets imply is treated as stale. Capacity \
         is the USD resting at the thinnest of the three levels; Gate publishes no sizes. Loops \
         exist only while all three books hold still, and the three orders cannot be placed at \
         once.",
        config.start_assets.join(", "),
        config.min_leg_volume_usd.normalize(),
        config.max_leg_spread_bps.normalize(),
        (config.max_market_deviation_bps / dec!(100)).normalize(),
    )
}

#[derive(Clone)]
pub struct TriangularScreener {
    inner: Arc<Inner>,
}

struct Inner {
    config: TriangularConfig,
    reader: MarketReader,
    latest: RwLock<TriangularSnapshot>,
}

impl TriangularScreener {
    pub fn from_env() -> Self {
        Self {
            inner: Arc::new(Inner {
                config: TriangularConfig::from_env(),
                reader: MarketReader::new(),
                latest: RwLock::new(TriangularSnapshot {
                    status: "warming_up".into(),
                    ..Default::default()
                }),
            }),
        }
    }

    pub async fn latest(&self) -> TriangularSnapshot {
        self.inner.latest.read().await.clone()
    }

    pub async fn screen_once(&self) -> TriangularSnapshot {
        let snapshot = self.run_cycle().await;
        *self.inner.latest.write().await = snapshot.clone();
        snapshot
    }

    pub fn spawn(&self) {
        if !self.inner.config.enabled {
            info!("triangular screener disabled (TRIANGULAR_SCREENER_ENABLED)");
            return;
        }
        let worker = self.clone();
        tokio::spawn(async move {
            let mut ticker = tokio::time::interval(worker.inner.config.interval);
            ticker.set_missed_tick_behavior(MissedTickBehavior::Skip);
            loop {
                ticker.tick().await;
                let snapshot = worker.run_cycle().await;
                crate::telemetry::record_scanner_run("triangular");
                *worker.inner.latest.write().await = snapshot;
            }
        });
    }

    async fn run_cycle(&self) -> TriangularSnapshot {
        let started = Instant::now();
        let config = &self.inner.config;
        let mut tasks = JoinSet::new();
        for venue in SPOT_VENUES {
            let this = self.clone();
            tasks.spawn(async move {
                let result = this
                    .inner
                    .reader
                    .pairs(venue)
                    .await
                    .map_err(|e| e.to_string());
                (venue.to_string(), result)
            });
        }
        let mut venues = Vec::new();
        let mut all: Vec<TriangleRoute> = Vec::new();
        let mut by_venue: BTreeMap<String, Vec<TriangleRoute>> = BTreeMap::new();
        while let Some(joined) = tasks.join_next().await {
            let Ok((venue, result)) = joined else {
                continue;
            };
            match result {
                Ok(pairs) => {
                    let (loops, stale) = find_loops(&venue, &pairs, config);
                    venues.push(VenueScan {
                        venue: venue.clone(),
                        ok: true,
                        markets: pairs.len(),
                        loops: loops.len(),
                        stale_markets_excluded: stale,
                        best_net_bps: loops.first().map(|l| l.net_bps),
                        detail: None,
                    });
                    by_venue.insert(venue, loops);
                }
                Err(error) => venues.push(VenueScan {
                    venue,
                    ok: false,
                    markets: 0,
                    loops: 0,
                    stale_markets_excluded: 0,
                    best_net_bps: None,
                    detail: Some(error),
                }),
            }
        }
        venues.sort_by(|a, b| a.venue.cmp(&b.venue));
        for loops in by_venue.into_values() {
            all.extend(loops);
        }
        all.sort_by_key(|r| std::cmp::Reverse(r.net_bps));
        let (mut routes, mut closest): (Vec<_>, Vec<_>) =
            all.into_iter().partition(|r| r.reject_reason.is_none());
        routes.truncate(config.max_results);
        closest.truncate(config.max_results);
        for list in [&mut routes, &mut closest] {
            for (i, r) in list.iter_mut().enumerate() {
                r.rank = i + 1;
            }
        }
        let failures = venues.iter().filter(|v| !v.ok).count();
        if failures > 0 {
            warn!(failures, "triangular screen completed with venue errors");
        }
        info!(
            qualified = routes.len(),
            elapsed_ms = started.elapsed().as_millis() as u64,
            "triangular screen complete"
        );
        TriangularSnapshot {
            screened_at: Some(Utc::now()),
            status: match failures {
                0 => "ok".into(),
                n if n == venues.len() => "unavailable".into(),
                _ => "partial".into(),
            },
            venues,
            routes,
            closest,
            methodology: methodology(config),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pair(base: &str, quote: &str, bid: Decimal, ask: Decimal) -> PairQuote {
        PairQuote {
            venue: "okx".into(),
            symbol: format!("{base}-{quote}"),
            base: base.into(),
            quote: quote.into(),
            bid,
            ask,
            bid_size: Some(dec!(1000)),
            ask_size: Some(dec!(1000)),
            quote_volume: dec!(100000000),
        }
    }

    #[test]
    fn finds_a_mispriced_loop_and_charges_three_fees() {
        // SOL/USDT 100, BTC/USDT 50000, SOL/BTC priced at 0.00203 (a 1.5%
        // rich cross): USDT -> SOL -> BTC -> USDT gains about 1.5% gross.
        let pairs = vec![
            pair("SOL", "USDT", dec!(99.99), dec!(100)),
            pair("BTC", "USDT", dec!(50000), dec!(50001)),
            pair("SOL", "BTC", dec!(0.00203), dec!(0.002031)),
        ];
        let config = TriangularConfig::default();
        let (loops, stale) = find_loops("okx", &pairs, &config);
        assert_eq!(stale, 0);
        let best = &loops[0];
        assert_eq!(best.path, vec!["USDT", "SOL", "BTC", "USDT"]);
        assert_eq!(best.fee_bps, dec!(30));
        assert!(best.gross_bps > dec!(140) && best.gross_bps < dec!(160));
        assert!(best.net_bps < best.gross_bps - dec!(29));
        assert!(best.reject_reason.is_none());
    }

    #[test]
    fn rotations_are_reported_once() {
        let pairs = vec![
            pair("SOL", "USDT", dec!(99.99), dec!(100)),
            pair("BTC", "USDT", dec!(50000), dec!(50001)),
            pair("SOL", "BTC", dec!(0.0019999), dec!(0.0020001)),
        ];
        let (loops, _) = find_loops("okx", &pairs, &TriangularConfig::default());
        // Two directions, each found once despite USDT and BTC both being
        // start assets.
        assert_eq!(loops.len(), 2);
    }

    #[test]
    fn stale_cross_market_is_excluded() {
        // SOL/BTC at 0.0025 implies SOL at $125 against a $100 USDT market.
        let pairs = vec![
            pair("SOL", "USDT", dec!(99.99), dec!(100)),
            pair("BTC", "USDT", dec!(50000), dec!(50001)),
            pair("SOL", "BTC", dec!(0.0025), dec!(0.002501)),
        ];
        let (loops, stale) = find_loops("okx", &pairs, &TriangularConfig::default());
        assert_eq!(stale, 1);
        assert!(loops.is_empty());
    }

    #[test]
    fn thin_level_caps_capacity() {
        let mut thin = pair("SOL", "BTC", dec!(0.00203), dec!(0.002031));
        thin.bid_size = Some(dec!(0.5));
        let pairs = vec![
            pair("SOL", "USDT", dec!(99.99), dec!(100)),
            pair("BTC", "USDT", dec!(50000), dec!(50001)),
            thin,
        ];
        let (loops, _) = find_loops("okx", &pairs, &TriangularConfig::default());
        let best = &loops[0];
        assert_eq!(best.capacity_usd, Some(dec!(50)));
        assert!(
            best.reject_reason
                .as_deref()
                .unwrap()
                .starts_with("too thin")
        );
    }

    #[test]
    fn low_volume_legs_are_ignored() {
        let mut dead = pair("SOL", "BTC", dec!(0.00203), dec!(0.002031));
        dead.quote_volume = dec!(0.01);
        let pairs = vec![
            pair("SOL", "USDT", dec!(99.99), dec!(100)),
            pair("BTC", "USDT", dec!(50000), dec!(50001)),
            dead,
        ];
        let (loops, _) = find_loops("okx", &pairs, &TriangularConfig::default());
        assert!(loops.is_empty());
    }
}
