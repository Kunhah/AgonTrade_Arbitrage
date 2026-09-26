//! Standalone perp-spread scanner: the dashboard-facing half of
//! [`crate::perp_spread`].
//!
//! The detector in that module scores the venues a *bot profile* is configured
//! with. This one runs on public data alone - no credentials, no profile, no
//! database - sweeps every perpetual both venues list, and publishes a ranked
//! snapshot the UI can render. Same relationship the volatile screener has to
//! the live cross-venue arb path.
//!
//! It reuses [`crate::perp_spread::score_perp_spread`] and
//! [`crate::perp_spread::SpreadBaselines`] rather than reimplementing the
//! economics, so the table in the dashboard and the signals in the bot log
//! agree by construction - including the baseline discipline that separates a
//! convergence candidate from a persistent offset.
//!
//! # Two things this layer must get right on its own
//!
//! **Ticker collisions.** Joining venues on a bare ticker is unsafe: a live
//! sweep found `ON` quoted at $84.93 on Bybit and $0.35 on MEXC - two different
//! assets sharing a name, which a naive table ranks as a 19,800 bps
//! opportunity. Anything further apart than `max_collision_bps` is excluded and
//! counted, never ranked. (The bot-side detector doesn't need this: its pairs
//! come from a configured canonical symbol list.)
//!
//! **Depth.** MEXC's contract ticker publishes no top-of-book size, so the
//! sweep cannot judge whether a displayed price is reachable. Rather than
//! assume, the cycle scores everything with the depth gate off, then spends a
//! bounded number of order-book requests on the best candidates and re-scores
//! those with the gate on. A candidate that was never probed is reported as
//! exactly that - not as qualified.

use crate::domain::{ExchangeId, Symbol};
use crate::exchanges::bybit_futures::BybitFuturesExchange;
use crate::exchanges::mexc_futures::MexcFuturesExchange;
use crate::exchanges::traits::{Exchange, ExchangeType, PerpTicker};
use crate::perp_spread::{PerpLeg, PerpSpreadConfig, PerpSpreadOpportunity, SpreadBaselines};
use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::RwLock;
use tokio::time::MissedTickBehavior;
use tracing::{info, warn};

/// One row of the scanner table.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PerpSpreadRow {
    pub rank: usize,
    pub symbol: String,
    pub long_venue: String,
    pub short_venue: String,
    pub long_ask: Decimal,
    pub short_bid: Decimal,
    /// What a scanner table would advertise. Kept beside `deviation_bps` on
    /// purpose: the gap between the two columns is the whole point.
    pub entry_spread_bps: Decimal,
    pub baseline_spread_bps: Decimal,
    pub deviation_bps: Decimal,
    pub roundtrip_fee_bps: Decimal,
    pub funding_carry_bps: Decimal,
    pub net_edge_bps: Decimal,
    pub observations: usize,
    /// True when this row's depth was actually fetched and gated on.
    pub depth_verified: bool,
    pub reject_reason: Option<String>,
}

impl PerpSpreadRow {
    fn from_opportunity(candidate: &PerpSpreadOpportunity, depth_verified: bool) -> Self {
        Self {
            rank: 0,
            symbol: candidate.symbol.0.clone(),
            long_venue: candidate.long_venue.0.clone(),
            short_venue: candidate.short_venue.0.clone(),
            long_ask: candidate.long_ask,
            short_bid: candidate.short_bid,
            entry_spread_bps: candidate.entry_spread_bps.round_dp(1),
            baseline_spread_bps: candidate.baseline_spread_bps.round_dp(1),
            deviation_bps: candidate.deviation_bps.round_dp(1),
            roundtrip_fee_bps: candidate.roundtrip_fee_bps.round_dp(1),
            funding_carry_bps: candidate.funding_carry_bps.round_dp(1),
            net_edge_bps: candidate.net_edge_bps.round_dp(1),
            observations: candidate.observations,
            depth_verified,
            reject_reason: candidate.reject_reason.clone(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VenueStatus {
    pub venue: String,
    pub ok: bool,
    pub contracts: usize,
    pub detail: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RejectionCount {
    pub reason: String,
    pub count: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PerpSpreadSnapshot {
    pub screened_at: Option<DateTime<Utc>>,
    pub status: String,
    /// Contracts quoted on both venues after collisions are removed.
    pub pairs_compared: usize,
    /// Pairs whose baseline has enough observations to be trusted.
    pub pairs_warm: usize,
    /// Same-ticker-different-asset pairs excluded this cycle.
    pub ticker_collisions: usize,
    /// Widest raw spread seen - the number a naive scanner would headline.
    pub widest_raw_spread_bps: Decimal,
    pub candidates: Vec<PerpSpreadRow>,
    pub rejected_preview: Vec<PerpSpreadRow>,
    pub rejection_summary: Vec<RejectionCount>,
    pub venues: Vec<VenueStatus>,
    pub methodology: String,
}

impl Default for PerpSpreadSnapshot {
    fn default() -> Self {
        Self {
            screened_at: None,
            status: "warming_up".to_string(),
            pairs_compared: 0,
            pairs_warm: 0,
            ticker_collisions: 0,
            widest_raw_spread_bps: Decimal::ZERO,
            candidates: Vec::new(),
            rejected_preview: Vec::new(),
            rejection_summary: Vec::new(),
            venues: Vec::new(),
            methodology: crate::perp_spread::methodology(),
        }
    }
}

#[derive(Debug, Clone)]
pub struct PerpSpreadScreenerConfig {
    pub enabled: bool,
    pub interval: Duration,
    pub scoring: PerpSpreadConfig,
    pub max_results: usize,
    pub max_rejected_preview: usize,
    /// Order-book requests spent per cycle confirming depth on the best
    /// candidates. Bounded because it is the only per-symbol cost in the cycle.
    pub depth_probe_limit: usize,
    /// Mid-to-mid gap beyond which two same-named contracts are treated as
    /// different assets rather than a spread.
    pub max_collision_bps: Decimal,
}

impl Default for PerpSpreadScreenerConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            // Slower than the bot-side detector: this feeds a table a human
            // reads, and each cycle sweeps the whole universe.
            interval: Duration::from_secs(60),
            scoring: PerpSpreadConfig::default(),
            max_results: 25,
            max_rejected_preview: 25,
            depth_probe_limit: 10,
            max_collision_bps: dec!(2000),
        }
    }
}

impl PerpSpreadScreenerConfig {
    pub fn from_env() -> Self {
        let base = Self::default();
        Self {
            enabled: bool_env("PERP_SPREAD_SCREENER_ENABLED", base.enabled),
            interval: Duration::from_secs(
                u64_env(
                    "PERP_SPREAD_SCREENER_INTERVAL_SECS",
                    base.interval.as_secs(),
                )
                .clamp(15, 3600),
            ),
            // The scanner scores exactly like the bot does, including every
            // ARB_PERP_SPREAD_* override, so the two never disagree.
            scoring: PerpSpreadConfig::from_env(),
            max_results: u64_env("PERP_SPREAD_SCREENER_MAX_RESULTS", base.max_results as u64)
                as usize,
            max_rejected_preview: base.max_rejected_preview,
            depth_probe_limit: u64_env(
                "PERP_SPREAD_SCREENER_DEPTH_PROBES",
                base.depth_probe_limit as u64,
            ) as usize,
            max_collision_bps: base.max_collision_bps,
        }
    }
}

fn bool_env(key: &str, fallback: bool) -> bool {
    std::env::var(key)
        .ok()
        .map(|value| {
            !matches!(
                value.trim().to_ascii_lowercase().as_str(),
                "0" | "false" | "no" | "off"
            )
        })
        .unwrap_or(fallback)
}

fn u64_env(key: &str, fallback: u64) -> u64 {
    std::env::var(key)
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(fallback)
}

/// Reduce a venue-native perp symbol to the canonical `BASE/QUOTE` both venues
/// can be joined on. Returns `None` for anything that isn't a USDT-quoted
/// contract - the two venues only overlap there, and a mixed-quote join would
/// compare unrelated prices.
fn canonical_symbol(venue_symbol: &str) -> Option<Symbol> {
    let upper = venue_symbol.to_uppercase();
    let base = upper
        .strip_suffix("_USDT")
        .or_else(|| upper.strip_suffix("USDT"))?;
    // Bybit prefixes size-scaled listings (`1000BTT`); those are genuinely a
    // different contract size from a plain listing, so they must not join to
    // one. Keeping the prefix in the canonical name is what prevents that.
    (!base.is_empty()).then(|| Symbol::new(format!("{base}/USDT")))
}

#[derive(Clone)]
pub struct PerpSpreadScreener {
    inner: Arc<Inner>,
}

struct Inner {
    config: PerpSpreadScreenerConfig,
    bybit: BybitFuturesExchange,
    mexc: MexcFuturesExchange,
    baselines: SpreadBaselines,
    latest: RwLock<PerpSpreadSnapshot>,
}

impl PerpSpreadScreener {
    pub fn from_env() -> Self {
        Self {
            inner: Arc::new(Inner {
                config: PerpSpreadScreenerConfig::from_env(),
                // Public endpoints only - the sweep never authenticates.
                bybit: BybitFuturesExchange::new(String::new(), String::new()),
                mexc: MexcFuturesExchange::new(),
                baselines: SpreadBaselines::new(),
                latest: RwLock::new(PerpSpreadSnapshot::default()),
            }),
        }
    }

    pub async fn latest(&self) -> PerpSpreadSnapshot {
        self.inner.latest.read().await.clone()
    }

    /// Run one public-data cycle. Used by `ARB_RUN_MODE=screen-perp-spread`.
    ///
    /// A single cycle can never qualify anything: every pair's baseline starts
    /// cold, and warming it is the whole discipline. Use it to confirm venue
    /// reachability and see the raw spreads, not to find a trade.
    pub async fn screen_once(&self) -> PerpSpreadSnapshot {
        self.run_cycle().await
    }

    pub fn spawn(&self) {
        if !self.inner.config.enabled {
            info!("perp-spread screener disabled (PERP_SPREAD_SCREENER_ENABLED)");
            return;
        }
        let worker = self.clone();
        tokio::spawn(async move {
            let mut ticker = tokio::time::interval(worker.inner.config.interval);
            ticker.set_missed_tick_behavior(MissedTickBehavior::Skip);
            loop {
                ticker.tick().await;
                let snapshot = worker.run_cycle().await;
                crate::telemetry::record_scanner_run("perp_spread");
                if snapshot.status != "ok" {
                    warn!(status = %snapshot.status, "perp-spread screen completed with errors");
                }
                *worker.inner.latest.write().await = snapshot;
            }
        });
    }

    async fn run_cycle(&self) -> PerpSpreadSnapshot {
        let started = Instant::now();
        let (bybit_result, mexc_result) = tokio::join!(
            self.inner.bybit.get_perp_tickers(),
            self.inner.mexc.get_perp_tickers()
        );

        let mut venues = Vec::new();
        let mut books: Vec<(ExchangeId, Decimal, HashMap<Symbol, PerpTicker>)> = Vec::new();
        for (name, exchange_type, result) in [
            ("bybit_futures", ExchangeType::BybitFutures, bybit_result),
            ("mexc_futures", ExchangeType::MEXCFutures, mexc_result),
        ] {
            match result {
                Ok(rows) => {
                    let indexed: HashMap<Symbol, PerpTicker> = rows
                        .into_iter()
                        .filter_map(|row| Some((canonical_symbol(&row.symbol)?, row)))
                        .collect();
                    venues.push(VenueStatus {
                        venue: name.to_string(),
                        ok: true,
                        contracts: indexed.len(),
                        detail: None,
                    });
                    books.push((
                        ExchangeId::new(name),
                        crate::auto_sweep::default_taker_fee_bps(&exchange_type),
                        indexed,
                    ));
                }
                Err(error) => venues.push(VenueStatus {
                    venue: name.to_string(),
                    ok: false,
                    contracts: 0,
                    detail: Some(format!("{error:#}")),
                }),
            }
        }

        let status = match venues.iter().filter(|venue| !venue.ok).count() {
            0 => "ok",
            count if count == venues.len() => "unavailable",
            _ => "partial",
        };
        if books.len() < 2 {
            return PerpSpreadSnapshot {
                screened_at: Some(Utc::now()),
                status: status.to_string(),
                venues,
                ..Default::default()
            };
        }

        // Lexical venue order keys the baselines, matching the bot-side
        // detector so a pair means the same thing in both places.
        books.sort_by(|a, b| a.0.cmp(&b.0));
        let (low_id, low_fee, low_book) = &books[0];
        let (high_id, high_fee, high_book) = &books[1];

        let mut collisions = 0usize;
        let mut widest_raw = Decimal::ZERO;
        // The oriented legs travel with each candidate so the depth re-score
        // can reuse their fees and funding instead of re-deriving them.
        let mut scored: Vec<(PerpSpreadOpportunity, Symbol, PerpLeg, PerpLeg)> = Vec::new();
        // Depth is gated separately below; this pass answers everything else.
        let mut depth_off = self.inner.config.scoring.clone();
        depth_off.min_top_notional_usd = Decimal::ZERO;

        // BTreeMap iteration keeps the sweep deterministic run to run.
        let shared: BTreeMap<&Symbol, &PerpTicker> = low_book
            .iter()
            .filter(|(symbol, _)| high_book.contains_key(*symbol))
            .map(|(symbol, ticker)| (symbol, ticker))
            .collect();

        for (symbol, low_ticker) in shared {
            let Some(high_ticker) = high_book.get(symbol) else {
                continue;
            };
            let low_leg = leg_from_ticker(low_id, low_ticker, *low_fee);
            let high_leg = leg_from_ticker(high_id, high_ticker, *high_fee);
            let mid = (low_leg.mid_price() + high_leg.mid_price()) / Decimal::TWO;
            if mid <= Decimal::ZERO {
                continue;
            }
            let offset_bps = (high_leg.mid_price() - low_leg.mid_price()) / mid * dec!(10000);
            if offset_bps.abs() > self.inner.config.max_collision_bps {
                collisions += 1;
                continue;
            }
            if offset_bps.abs() > widest_raw {
                widest_raw = offset_bps.abs();
            }

            let (baseline_bps, observations) = self.inner.baselines.observe_offset(
                (symbol.clone(), low_id.clone(), high_id.clone()),
                offset_bps,
                self.inner.config.scoring.baseline_half_life,
            );
            let deviation = offset_bps - baseline_bps;
            let (long_leg, short_leg, oriented_baseline) = if deviation >= Decimal::ZERO {
                (&low_leg, &high_leg, baseline_bps)
            } else {
                (&high_leg, &low_leg, -baseline_bps)
            };
            scored.push((
                crate::perp_spread::score_perp_spread(
                    symbol,
                    long_leg,
                    short_leg,
                    oriented_baseline,
                    deviation.abs(),
                    observations,
                    &depth_off,
                ),
                symbol.clone(),
                long_leg.clone(),
                short_leg.clone(),
            ));
        }

        let pairs_compared = scored.len();
        let pairs_warm = scored
            .iter()
            .filter(|(candidate, ..)| {
                candidate.observations >= self.inner.config.scoring.baseline_warmup_samples
            })
            .count();

        // Best first, so the bounded depth budget is spent where it matters.
        scored.sort_by(|a, b| b.0.net_edge_bps.cmp(&a.0.net_edge_bps));

        let mut qualified: Vec<PerpSpreadRow> = Vec::new();
        let mut rejected: Vec<PerpSpreadRow> = Vec::new();
        let mut probes_left = self.inner.config.depth_probe_limit;

        for (candidate, symbol, long_leg, short_leg) in &scored {
            if !candidate.recommended {
                rejected.push(PerpSpreadRow::from_opportunity(candidate, false));
                continue;
            }
            if probes_left == 0 {
                // Cleared every other gate but the budget ran out. Saying so
                // beats presenting it as tradeable on unverified depth.
                let mut row = PerpSpreadRow::from_opportunity(candidate, false);
                row.reject_reason = Some(
                    "depth not probed this cycle (probe budget spent on higher-ranked routes)"
                        .to_string(),
                );
                rejected.push(row);
                continue;
            }
            probes_left -= 1;
            match self
                .rescore_with_depth(candidate, symbol, long_leg, short_leg)
                .await
            {
                Some(rescored) if rescored.recommended => {
                    qualified.push(PerpSpreadRow::from_opportunity(&rescored, true));
                }
                Some(rescored) => rejected.push(PerpSpreadRow::from_opportunity(&rescored, true)),
                None => {
                    let mut row = PerpSpreadRow::from_opportunity(candidate, false);
                    row.reject_reason =
                        Some("order book unavailable on one leg; depth unverified".to_string());
                    rejected.push(row);
                }
            }
        }

        let mut rejection_summary: HashMap<String, usize> = HashMap::new();
        for row in &rejected {
            if let Some(reason) = &row.reject_reason {
                // Collapse the parameterised tail so the summary groups by
                // *kind* of rejection rather than by exact numbers.
                let kind = reason.split(" (").next().unwrap_or(reason).to_string();
                *rejection_summary.entry(kind).or_default() += 1;
            }
        }
        let mut rejection_summary: Vec<RejectionCount> = rejection_summary
            .into_iter()
            .map(|(reason, count)| RejectionCount { reason, count })
            .collect();
        rejection_summary.sort_by(|a, b| b.count.cmp(&a.count));

        qualified.truncate(self.inner.config.max_results);
        for (index, row) in qualified.iter_mut().enumerate() {
            row.rank = index + 1;
        }
        rejected.truncate(self.inner.config.max_rejected_preview);
        for (index, row) in rejected.iter_mut().enumerate() {
            row.rank = index + 1;
        }

        info!(
            pairs_compared,
            pairs_warm,
            collisions,
            qualified = qualified.len(),
            widest_raw_spread_bps = %widest_raw.round_dp(1),
            elapsed_ms = started.elapsed().as_millis() as u64,
            "perp-spread screen complete"
        );

        PerpSpreadSnapshot {
            screened_at: Some(Utc::now()),
            status: status.to_string(),
            pairs_compared,
            pairs_warm,
            ticker_collisions: collisions,
            widest_raw_spread_bps: widest_raw.round_dp(1),
            candidates: qualified,
            rejected_preview: rejected,
            rejection_summary,
            venues,
            methodology: crate::perp_spread::methodology(),
        }
    }

    /// Re-score one candidate against real order-book depth on both legs.
    /// `None` when either book is unavailable - which is itself a reason not to
    /// qualify the route.
    ///
    /// Only the price and size terms are re-read. Fees and funding come from
    /// the sweep's legs, so the re-score charges exactly what the first pass
    /// did and doesn't spend a request re-reading a number that only moves on a
    /// funding interval.
    async fn rescore_with_depth(
        &self,
        candidate: &PerpSpreadOpportunity,
        symbol: &Symbol,
        long_leg: &PerpLeg,
        short_leg: &PerpLeg,
    ) -> Option<PerpSpreadOpportunity> {
        let long_with_depth = self.leg_with_depth(symbol, long_leg).await?;
        let short_with_depth = self.leg_with_depth(symbol, short_leg).await?;
        Some(crate::perp_spread::score_perp_spread(
            symbol,
            &long_with_depth,
            &short_with_depth,
            candidate.baseline_spread_bps,
            candidate.deviation_bps,
            candidate.observations,
            &self.inner.config.scoring,
        ))
    }

    /// Fetch the venue's top book level for `symbol` and return `leg` with its
    /// prices and sizes replaced by what actually rests there.
    async fn leg_with_depth(&self, symbol: &Symbol, leg: &PerpLeg) -> Option<PerpLeg> {
        let (exchange, venue_symbol): (&dyn Exchange, String) = match leg.venue.0.as_str() {
            "bybit_futures" => (&self.inner.bybit, symbol.0.replace('/', "")),
            "mexc_futures" => (&self.inner.mexc, symbol.0.replace('/', "_")),
            _ => return None,
        };
        let book = exchange.get_order_book(&venue_symbol, 5).await.ok()?;
        let (bid_price, bid_size) = book.bids.first().copied()?;
        let (ask_price, ask_size) = book.asks.first().copied()?;
        if bid_price <= Decimal::ZERO || ask_price <= Decimal::ZERO {
            return None;
        }
        Some(PerpLeg {
            best_bid: bid_price,
            best_ask: ask_price,
            bid_size,
            ask_size,
            ..leg.clone()
        })
    }
}

/// Build a scoring leg straight from a ticker row. Age is zero because the row
/// was just fetched; sizes default to zero when the venue publishes none, which
/// is why the first pass runs with the depth gate disabled.
fn leg_from_ticker(venue: &ExchangeId, ticker: &PerpTicker, taker_bps: Decimal) -> PerpLeg {
    PerpLeg {
        venue: venue.clone(),
        best_bid: ticker.bid_price,
        best_ask: ticker.ask_price,
        bid_size: ticker.bid_size.unwrap_or(Decimal::ZERO),
        ask_size: ticker.ask_size.unwrap_or(Decimal::ZERO),
        taker_bps,
        age: Duration::ZERO,
        funding: Some((ticker.funding_rate, ticker.interval_hours)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn canonical_symbol_handles_both_venue_forms() {
        assert_eq!(
            canonical_symbol("XPLUSDT"),
            Some(Symbol::new("XPL/USDT")),
            "bybit concatenates"
        );
        assert_eq!(
            canonical_symbol("XPL_USDT"),
            Some(Symbol::new("XPL/USDT")),
            "mexc separates"
        );
    }

    #[test]
    fn size_scaled_listings_do_not_join_to_plain_ones() {
        // 1000BTT is a different contract size from BTT; joining them would
        // compare prices 1000x apart and read as a vast spread.
        assert_eq!(
            canonical_symbol("1000BTTUSDT"),
            Some(Symbol::new("1000BTT/USDT"))
        );
        assert_ne!(canonical_symbol("1000BTTUSDT"), canonical_symbol("BTTUSDT"));
    }

    #[test]
    fn non_usdt_contracts_are_skipped() {
        assert!(canonical_symbol("BTCUSDC").is_none());
        assert!(canonical_symbol("ETHPERP").is_none());
        assert!(canonical_symbol("USDT").is_none());
    }
}
