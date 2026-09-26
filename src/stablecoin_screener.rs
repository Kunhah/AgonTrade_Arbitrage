//! Read-only discovery and ranking for stablecoin peg-reversion candidates.
//!
//! This is deliberately separate from the execution engine. It discovers the
//! stablecoin universe from a catalog, joins it to public spot-market metadata,
//! and ranks *buyable asks* below the pair's peg ratio. A low last-trade price
//! is never treated as executable, and a market-wide depeg is explicitly
//! flagged instead of being presented as risk-free arbitrage.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use chrono::{DateTime, Utc};
use futures_util::future::join_all;
use once_cell::sync::Lazy;
use reqwest::Client;
use rust_decimal::Decimal;
use rust_decimal::prelude::{FromPrimitive, ToPrimitive};
use rust_decimal_macros::dec;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::sync::RwLock;
use tokio::time::MissedTickBehavior;
use tracing::{info, warn};

use crate::exchanges::endpoints::resolve_base_url;
use crate::exchanges::http_client::apply_egress_policy;
use crate::exchanges::traits::ExchangeType;
use crate::telemetry;

const DEFAULT_CATALOG_URL: &str = "https://stablecoins.llama.fi/stablecoins?includePrices=true";

static PUBLIC_JSON_CACHE: Lazy<Mutex<HashMap<String, CachedPublicJson>>> =
    Lazy::new(|| Mutex::new(HashMap::new()));

#[derive(Clone)]
struct CachedPublicJson {
    fetched_at: Instant,
    value: Arc<Value>,
}

#[derive(Debug, Clone)]
struct Config {
    enabled: bool,
    interval: Duration,
    min_discount_bps: Decimal,
    min_top_notional_usd: Decimal,
    min_volume_24h_usd: Decimal,
    wide_spread_bps: Decimal,
    global_depeg_bps: Decimal,
    max_catalog_divergence_bps: Decimal,
    require_catalog_price: bool,
    slippage_buffer_bps: Decimal,
    max_results: usize,
    max_rejected_preview: usize,
    depth_enrichment_limit: usize,
    catalog_url: String,
    extra_symbols: HashSet<String>,
    fee_overrides: HashMap<String, Decimal>,
    maker_fee_overrides: HashMap<String, Decimal>,
    /// Per-market fee, keyed `venue:SYMBOL`. Zero-fee stablecoin promotions are
    /// the whole economic premise of the method and they are never venue-wide.
    pair_taker_fee_overrides: HashMap<String, Decimal>,
    pair_maker_fee_overrides: HashMap<String, Decimal>,
    grid_history_days: usize,
    grid_min_daily_range_bps: Decimal,
    grid_max_peg_breach_days: usize,
    grid_history_limit: usize,
    grid_min_support_levels: usize,
    grid_support_lookback_days: usize,
    grid_support_tolerance_bps: Decimal,
    grid_min_net_daily_range_bps: Decimal,
    /// Days the typical-swing audit looks forward for an exit. Matches the
    /// strategy's hold horizon; see
    /// `stablecoin_grid::HistoryGates::forward_swing_horizon_days`.
    grid_forward_swing_horizon_days: usize,
    grid_safety_margin_bps: Decimal,
    grid_history_cache_secs: u64,
    venues: HashSet<String>,
    include_fiat_usd_quote: bool,
}

impl Config {
    fn from_env() -> Self {
        Self {
            enabled: bool_env("STABLECOIN_SCREENER_ENABLED", false),
            interval: Duration::from_secs(u64_env("STABLECOIN_SCREENER_INTERVAL_SECS", 60).max(10)),
            min_discount_bps: decimal_env("STABLECOIN_SCREENER_MIN_DISCOUNT_BPS", dec!(25)),
            min_top_notional_usd: decimal_env(
                "STABLECOIN_SCREENER_MIN_TOP_NOTIONAL_USD",
                dec!(250),
            ),
            min_volume_24h_usd: decimal_env("STABLECOIN_SCREENER_MIN_VOLUME_24H_USD", dec!(100000)),
            wide_spread_bps: decimal_env("STABLECOIN_SCREENER_WIDE_SPREAD_BPS", dec!(30)),
            global_depeg_bps: decimal_env("STABLECOIN_SCREENER_GLOBAL_DEPEG_BPS", dec!(100)),
            max_catalog_divergence_bps: decimal_env(
                "STABLECOIN_SCREENER_MAX_CATALOG_DIVERGENCE_BPS",
                dec!(2000),
            ),
            require_catalog_price: bool_env("STABLECOIN_SCREENER_REQUIRE_CATALOG_PRICE", true),
            slippage_buffer_bps: decimal_env("STABLECOIN_SCREENER_SLIPPAGE_BUFFER_BPS", dec!(10)),
            max_results: u64_env("STABLECOIN_SCREENER_MAX_RESULTS", 100).clamp(1, 500) as usize,
            max_rejected_preview: u64_env("STABLECOIN_SCREENER_MAX_REJECTED_PREVIEW", 20)
                .clamp(0, 100) as usize,
            depth_enrichment_limit: u64_env("STABLECOIN_SCREENER_DEPTH_ENRICHMENT_LIMIT", 25)
                .clamp(0, 100) as usize,
            catalog_url: std::env::var("STABLECOIN_SCREENER_CATALOG_URL")
                .unwrap_or_else(|_| DEFAULT_CATALOG_URL.to_string()),
            extra_symbols: csv_env("STABLECOIN_SCREENER_EXTRA_SYMBOLS"),
            fee_overrides: json_decimal_map_env("STABLECOIN_SCREENER_TAKER_FEE_BPS"),
            maker_fee_overrides: json_decimal_map_env("STABLECOIN_SCREENER_MAKER_FEE_BPS"),
            pair_taker_fee_overrides: json_decimal_map_env(
                "STABLECOIN_SCREENER_PAIR_TAKER_FEE_BPS",
            ),
            pair_maker_fee_overrides: json_decimal_map_env(
                "STABLECOIN_SCREENER_PAIR_MAKER_FEE_BPS",
            ),
            grid_history_days: u64_env("STABLECOIN_GRID_MIN_HISTORY_DAYS", 365) as usize,
            grid_min_daily_range_bps: decimal_env("STABLECOIN_GRID_MIN_DAILY_RANGE_BPS", dec!(25)),
            grid_max_peg_breach_days: u64_env("STABLECOIN_GRID_MAX_PEG_BREACH_DAYS", 5) as usize,
            grid_history_limit: u64_env("STABLECOIN_GRID_HISTORY_ENRICHMENT_LIMIT", 25)
                .clamp(0, 200) as usize,
            grid_min_support_levels: u64_env("STABLECOIN_GRID_MIN_SUPPORT_LEVELS", 2).clamp(1, 4)
                as usize,
            grid_support_lookback_days: u64_env("STABLECOIN_GRID_SUPPORT_LOOKBACK_DAYS", 90)
                .clamp(7, 400) as usize,
            grid_support_tolerance_bps: decimal_env(
                "STABLECOIN_GRID_SUPPORT_TOLERANCE_BPS",
                dec!(10),
            ),
            grid_min_net_daily_range_bps: decimal_env(
                "STABLECOIN_GRID_MIN_NET_DAILY_RANGE_BPS",
                dec!(10),
            ),
            grid_forward_swing_horizon_days: u64_env(
                "STABLECOIN_GRID_FORWARD_SWING_HORIZON_DAYS",
                3,
            )
            .clamp(1, 30) as usize,
            grid_safety_margin_bps: decimal_env("STABLECOIN_GRID_SAFETY_MARGIN_BPS", dec!(5)),
            grid_history_cache_secs: u64_env("STABLECOIN_GRID_HISTORY_CACHE_SECS", 43_200),
            venues: venue_set(),
            include_fiat_usd_quote: bool_env("STABLECOIN_SCREENER_INCLUDE_FIAT_USD", true),
        }
    }

    /// The cost of one full grid cycle on this market: post the entry, take the
    /// exit, plus the operator's safety margin. No venue is assumed fee-free.
    fn round_trip_cost_bps(&self, quote: &VenueQuote) -> Decimal {
        quote.maker_fee_bps.max(Decimal::ZERO)
            + quote.taker_fee_bps.max(Decimal::ZERO)
            + self.grid_safety_margin_bps.max(Decimal::ZERO)
    }
}

/// Venues the cycle polls. Every one of them is public, keyless REST; the
/// operator narrows the list when a venue is unreachable or unwanted.
const ALL_VENUES: &[&str] = &[
    "binance", "bybit", "mexc", "okx", "gate", "kucoin", "kraken", "coinex",
];

fn venue_set() -> HashSet<String> {
    let configured = csv_env("STABLECOIN_SCREENER_VENUES");
    if configured.is_empty() {
        return ALL_VENUES.iter().map(|venue| venue.to_string()).collect();
    }
    configured
        .into_iter()
        .map(|venue| venue.to_lowercase())
        .filter(|venue| ALL_VENUES.contains(&venue.as_str()))
        .collect()
}

#[derive(Debug, Clone)]
struct StableAsset {
    symbol: String,
    name: Option<String>,
    price_usd: Option<Decimal>,
}

#[derive(Debug, Clone)]
struct VenueQuote {
    venue: String,
    symbol: String,
    base: String,
    quote: String,
    bid: Decimal,
    ask: Decimal,
    bid_qty: Option<Decimal>,
    ask_qty: Option<Decimal>,
    volume_24h_quote: Option<Decimal>,
    taker_fee_bps: Decimal,
    maker_fee_bps: Decimal,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ScreenCandidate {
    pub rank: usize,
    pub score: i32,
    pub venue: String,
    pub symbol: String,
    pub base: String,
    pub base_name: Option<String>,
    pub quote: String,
    pub bid: Decimal,
    pub ask: Decimal,
    /// The catalog-price ratio for base/quote. Usually near 1, but using a
    /// ratio avoids pretending USDT itself is always exactly one dollar.
    pub reference_ratio: Decimal,
    /// Current external-catalog price ratio, when both assets have a price.
    /// This is context for detecting a broad depeg, not the exit target.
    pub catalog_ratio: Option<Decimal>,
    pub cross_venue_mid: Option<Decimal>,
    pub gross_discount_bps: Decimal,
    pub net_edge_bps: Decimal,
    pub spread_bps: Decimal,
    pub taker_fee_bps_each_side: Decimal,
    /// Posting fee for the grid entry. Separate from the taker exit because a
    /// zero-maker promotion is what makes a low-range pair worth trading.
    pub maker_fee_bps: Decimal,
    /// Maker entry + taker exit + safety margin for one grid cycle.
    pub round_trip_cost_bps: Decimal,
    pub slippage_buffer_bps: Decimal,
    pub ask_top_notional: Option<Decimal>,
    /// Immediately sellable notional at the best bid. This is an exit-liquidity
    /// warning only; a future exit book can of course be different.
    pub bid_top_notional: Option<Decimal>,
    pub volume_24h_quote: Option<Decimal>,
    pub venues_observed: usize,
    pub risk_flags: Vec<String>,
    /// Empty for qualified candidates. Populated in `rejected_preview` with
    /// the hard gates that prevented the row reaching the shortlist.
    pub rejection_reasons: Vec<String>,
    /// One-year daily-range, repeated-support, and persistent-peg-break audit.
    /// `None` means this row was outside the bounded history-enrichment set.
    pub grid_assessment: Option<crate::stablecoin_grid::HistoricalGridAssessment>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RejectionSummary {
    pub reason: String,
    pub count: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VenueStatus {
    pub venue: String,
    pub ok: bool,
    pub markets: usize,
    pub detail: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ScreenSnapshot {
    pub screened_at: Option<DateTime<Utc>>,
    pub status: String,
    pub catalog_assets: usize,
    pub markets_observed: usize,
    pub stablecoin_markets_considered: usize,
    pub candidates: Vec<ScreenCandidate>,
    /// Best-looking discounted rows that failed one or more hard gates. This
    /// makes the funnel auditable without mixing known-bad rows into candidates.
    pub rejected_preview: Vec<ScreenCandidate>,
    pub rejection_summary: Vec<RejectionSummary>,
    pub venues: Vec<VenueStatus>,
    pub methodology: String,
}

impl Default for ScreenSnapshot {
    fn default() -> Self {
        Self {
            screened_at: None,
            status: "warming_up".to_string(),
            catalog_assets: 0,
            markets_observed: 0,
            stablecoin_markets_considered: 0,
            candidates: Vec::new(),
            rejected_preview: Vec::new(),
            rejection_summary: Vec::new(),
            venues: Vec::new(),
            methodology: methodology(),
        }
    }
}

#[derive(Clone)]
pub struct StablecoinScreener {
    inner: Arc<Inner>,
}

#[derive(Debug, Clone)]
struct VolatileConfig {
    enabled: bool,
    interval: Duration,
    min_net_edge_bps: Decimal,
    max_gross_edge_bps: Decimal,
    min_top_notional_usd: Decimal,
    min_volume_24h_usd: Decimal,
    max_local_spread_bps: Decimal,
    require_verified_depth: bool,
    require_verified_volume: bool,
    slippage_buffer_bps: Decimal,
    max_results: usize,
    max_rejected_preview: usize,
    depth_enrichment_limit: usize,
    quote_assets: HashSet<String>,
    market_config: Config,
}

impl VolatileConfig {
    fn from_env() -> Self {
        let mut market_config = Config::from_env();
        let volatile_fees = json_decimal_map_env("VOLATILE_SCREENER_TAKER_FEE_BPS");
        if !volatile_fees.is_empty() {
            market_config.fee_overrides = volatile_fees;
        }
        let quote_assets = {
            let configured = csv_env("VOLATILE_SCREENER_QUOTE_ASSETS");
            if configured.is_empty() {
                ["USDT", "USDC", "FDUSD", "DAI", "USD"]
                    .into_iter()
                    .map(str::to_string)
                    .collect()
            } else {
                configured
            }
        };
        Self {
            enabled: bool_env("VOLATILE_SCREENER_ENABLED", false),
            // This is a dashboard discovery scan, not an execution feed. Each
            // cycle downloads full ticker universes from five exchanges, so a
            // 30-second default can dominate the VPS transfer budget without
            // improving order execution. Operators that need a faster manual
            // refresh can still set the env var explicitly.
            interval: Duration::from_secs(
                u64_env("VOLATILE_SCREENER_INTERVAL_SECS", 300).clamp(30, 3_600),
            ),
            min_net_edge_bps: decimal_env("VOLATILE_SCREENER_MIN_NET_EDGE_BPS", dec!(15)),
            max_gross_edge_bps: decimal_env("VOLATILE_SCREENER_MAX_GROSS_EDGE_BPS", dec!(500)),
            min_top_notional_usd: decimal_env("VOLATILE_SCREENER_MIN_TOP_NOTIONAL_USD", dec!(250)),
            min_volume_24h_usd: decimal_env("VOLATILE_SCREENER_MIN_VOLUME_24H_USD", dec!(100000)),
            max_local_spread_bps: decimal_env("VOLATILE_SCREENER_MAX_LOCAL_SPREAD_BPS", dec!(30)),
            require_verified_depth: bool_env("VOLATILE_SCREENER_REQUIRE_VERIFIED_DEPTH", true),
            require_verified_volume: bool_env("VOLATILE_SCREENER_REQUIRE_VERIFIED_VOLUME", true),
            slippage_buffer_bps: decimal_env("VOLATILE_SCREENER_SLIPPAGE_BUFFER_BPS", dec!(10)),
            max_results: u64_env("VOLATILE_SCREENER_MAX_RESULTS", 100).clamp(1, 500) as usize,
            max_rejected_preview: u64_env("VOLATILE_SCREENER_MAX_REJECTED_PREVIEW", 20)
                .clamp(0, 100) as usize,
            depth_enrichment_limit: u64_env("VOLATILE_SCREENER_DEPTH_ENRICHMENT_LIMIT", 25)
                .clamp(0, 100) as usize,
            quote_assets,
            market_config,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VolatileCandidate {
    pub rank: usize,
    pub score: i32,
    pub base: String,
    pub quote: String,
    pub buy_venue: String,
    pub buy_symbol: String,
    pub buy_ask: Decimal,
    pub sell_venue: String,
    pub sell_symbol: String,
    pub sell_bid: Decimal,
    pub gross_edge_bps: Decimal,
    pub net_edge_bps: Decimal,
    pub buy_fee_bps: Decimal,
    pub sell_fee_bps: Decimal,
    pub slippage_buffer_bps: Decimal,
    pub buy_local_spread_bps: Decimal,
    pub sell_local_spread_bps: Decimal,
    pub buy_top_notional: Option<Decimal>,
    pub sell_top_notional: Option<Decimal>,
    pub buy_volume_24h_quote: Option<Decimal>,
    pub sell_volume_24h_quote: Option<Decimal>,
    pub venues_observed: usize,
    pub risk_flags: Vec<String>,
    pub rejection_reasons: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VolatileScreenSnapshot {
    pub screened_at: Option<DateTime<Utc>>,
    pub status: String,
    pub markets_observed: usize,
    pub volatile_markets_considered: usize,
    pub positive_routes_considered: usize,
    pub candidates: Vec<VolatileCandidate>,
    pub rejected_preview: Vec<VolatileCandidate>,
    pub rejection_summary: Vec<RejectionSummary>,
    pub venues: Vec<VenueStatus>,
    pub methodology: String,
}

impl Default for VolatileScreenSnapshot {
    fn default() -> Self {
        Self {
            screened_at: None,
            status: "warming_up".to_string(),
            markets_observed: 0,
            volatile_markets_considered: 0,
            positive_routes_considered: 0,
            candidates: Vec::new(),
            rejected_preview: Vec::new(),
            rejection_summary: Vec::new(),
            venues: Vec::new(),
            methodology: volatile_methodology(),
        }
    }
}

#[derive(Clone)]
pub struct VolatileScreener {
    inner: Arc<VolatileInner>,
}

struct VolatileInner {
    config: VolatileConfig,
    client: Client,
    latest: RwLock<VolatileScreenSnapshot>,
}

struct Inner {
    config: Config,
    client: Client,
    latest: RwLock<ScreenSnapshot>,
    history: RwLock<HistoryCache>,
}

/// Daily candles keyed by `(venue, symbol)`. A year of history barely changes
/// between cycles, so re-downloading it is the one thing that caps how much of
/// the universe a cycle can audit. Caching the bars lets each cycle spend its
/// whole request budget on markets it has never seen, and coverage grows until
/// the whole stablecoin universe is assessed.
#[derive(Default)]
struct HistoryCache {
    entries: HashMap<(String, String), CachedHistory>,
}

struct CachedHistory {
    fetched_at: std::time::Instant,
    /// `Err` is cached too: a delisted or unsupported market should not be
    /// retried on every tick at the expense of markets never looked at.
    result: Result<Vec<crate::stablecoin_grid::DailyBar>, String>,
}

impl HistoryCache {
    /// Markets remembered at once. Bounded so a venue listing thousands of
    /// pairs cannot grow the cache without limit.
    const CAPACITY: usize = 1_000;

    fn fresh(&self, key: &(String, String), ttl: Duration) -> Option<&CachedHistory> {
        self.entries
            .get(key)
            .filter(|entry| entry.fetched_at.elapsed() <= ttl)
    }

    fn insert(
        &mut self,
        key: (String, String),
        result: Result<Vec<crate::stablecoin_grid::DailyBar>, String>,
    ) {
        if self.entries.len() >= Self::CAPACITY
            && !self.entries.contains_key(&key)
            && let Some(oldest) = self
                .entries
                .iter()
                .min_by_key(|(_, entry)| entry.fetched_at)
                .map(|(key, _)| key.clone())
        {
            self.entries.remove(&oldest);
        }
        self.entries.insert(
            key,
            CachedHistory {
                fetched_at: std::time::Instant::now(),
                result,
            },
        );
    }
}

impl StablecoinScreener {
    pub fn from_env() -> Self {
        Self {
            inner: Arc::new(Inner {
                config: Config::from_env(),
                client: screening_client(),
                latest: RwLock::new(ScreenSnapshot::default()),
                history: RwLock::new(HistoryCache::default()),
            }),
        }
    }

    pub async fn latest(&self) -> ScreenSnapshot {
        self.inner.latest.read().await.clone()
    }

    /// Run one public-data cycle without Postgres, Redis, credentials or the
    /// long-running API service. Used by `ARB_RUN_MODE=screen-stablecoins`.
    pub async fn screen_once(&self) -> ScreenSnapshot {
        self.run_cycle().await
    }

    pub fn spawn(&self) {
        if !self.inner.config.enabled {
            info!("stablecoin screener disabled (STABLECOIN_SCREENER_ENABLED)");
            return;
        }
        let worker = self.clone();
        tokio::spawn(async move {
            let mut ticker = tokio::time::interval(worker.inner.config.interval);
            ticker.set_missed_tick_behavior(MissedTickBehavior::Skip);
            loop {
                ticker.tick().await;
                let snapshot = worker.run_cycle().await;
                telemetry::record_scanner_run("stablecoin");
                if snapshot.status != "ok" {
                    warn!(status = %snapshot.status, "stablecoin screen completed with errors");
                }
                *worker.inner.latest.write().await = snapshot;
            }
        });
    }

    async fn run_cycle(&self) -> ScreenSnapshot {
        let (catalog, catalog_error) = match fetch_catalog(
            &self.inner.client,
            &self.inner.config.catalog_url,
            &self.inner.config.extra_symbols,
            self.inner.config.include_fiat_usd_quote,
        )
        .await
        {
            Ok(catalog) => (catalog, None),
            Err(error) => {
                let fallback = fallback_catalog(
                    &self.inner.config.extra_symbols,
                    self.inner.config.include_fiat_usd_quote,
                );
                (fallback, Some(error.to_string()))
            }
        };

        let config = &self.inner.config;
        let enabled = |venue: &str| config.venues.contains(venue);
        // Every venue is optional: an operator can narrow the list, and one
        // unreachable venue must not erase the others' results.
        let (binance, bybit, mexc, okx, gate, kucoin, kraken, coinex) = tokio::join!(
            optional_venue(
                enabled("binance"),
                fetch_binance(&self.inner.client, config)
            ),
            optional_venue(enabled("bybit"), fetch_bybit(&self.inner.client, config)),
            optional_venue(enabled("mexc"), fetch_mexc(&self.inner.client, config)),
            optional_venue(enabled("okx"), fetch_okx(&self.inner.client, config)),
            optional_venue(enabled("gate"), fetch_gate(&self.inner.client, config)),
            optional_venue(enabled("kucoin"), fetch_kucoin(&self.inner.client, config)),
            optional_venue(enabled("kraken"), fetch_kraken(&self.inner.client, config)),
            optional_venue(enabled("coinex"), fetch_coinex(&self.inner.client, config)),
        );

        let mut quotes = Vec::new();
        let mut venues = Vec::new();
        for (name, result) in [
            ("binance", binance),
            ("bybit", bybit),
            ("mexc", mexc),
            ("okx", okx),
            ("gate", gate),
            ("kucoin", kucoin),
            ("kraken", kraken),
            ("coinex", coinex),
        ] {
            let Some(result) = result else { continue };
            match result {
                Ok(mut rows) => {
                    venues.push(VenueStatus {
                        venue: name.to_string(),
                        ok: true,
                        markets: rows.len(),
                        detail: None,
                    });
                    quotes.append(&mut rows);
                }
                Err(error) => venues.push(VenueStatus {
                    venue: name.to_string(),
                    ok: false,
                    markets: 0,
                    detail: Some(format!("{error:#}")),
                }),
            }
        }

        let markets_observed = quotes.len();
        enrich_missing_depth(
            &self.inner.client,
            &catalog,
            &mut quotes,
            &self.inner.config,
        )
        .await;
        // Discovery follows the recurring-deviation method: first find markets
        // with a usable stablecoin identity, then audit a year of daily bars.
        // A pair does not have to be discounted *right now* to belong on the
        // watchlist; execution waits for the next support/discount signal.
        let mut outcome = rank_grid_watchlist(&catalog, &quotes, &self.inner.config);
        enrich_grid_history(
            &self.inner.client,
            &self.inner.history,
            &mut outcome.qualified,
            &mut outcome.rejected_preview,
            &mut outcome.rejection_summary,
            &self.inner.config,
        )
        .await;
        let mut candidates = outcome.qualified;
        candidates.sort_by(|left, right| {
            let range = |row: &ScreenCandidate| {
                row.grid_assessment
                    .as_ref()
                    .map(|assessment| assessment.average_daily_range_bps)
                    .unwrap_or(Decimal::ZERO)
            };
            range(right)
                .cmp(&range(left))
                .then_with(|| right.score.cmp(&left.score))
        });
        candidates.truncate(self.inner.config.max_results);
        for (index, candidate) in candidates.iter_mut().enumerate() {
            candidate.rank = index + 1;
        }
        outcome
            .rejected_preview
            .truncate(self.inner.config.max_rejected_preview);
        for (index, candidate) in outcome.rejected_preview.iter_mut().enumerate() {
            candidate.rank = index + 1;
        }

        let failed_venues = venues.iter().filter(|venue| !venue.ok).count();
        let status = if failed_venues == venues.len() {
            "unavailable"
        } else if failed_venues > 0 || catalog_error.is_some() {
            "partial"
        } else {
            "ok"
        };
        if let Some(error) = catalog_error {
            venues.push(VenueStatus {
                venue: "stablecoin_catalog".to_string(),
                ok: false,
                markets: catalog.len(),
                detail: Some(format!("using built-in fallback: {error}")),
            });
        }

        ScreenSnapshot {
            screened_at: Some(Utc::now()),
            status: status.to_string(),
            catalog_assets: catalog.len(),
            markets_observed,
            stablecoin_markets_considered: outcome.stablecoin_markets_considered,
            candidates,
            rejected_preview: outcome.rejected_preview,
            rejection_summary: outcome.rejection_summary,
            venues,
            methodology: methodology(),
        }
    }
}

impl VolatileScreener {
    pub fn from_env() -> Self {
        Self {
            inner: Arc::new(VolatileInner {
                config: VolatileConfig::from_env(),
                client: screening_client(),
                latest: RwLock::new(VolatileScreenSnapshot::default()),
            }),
        }
    }

    pub async fn latest(&self) -> VolatileScreenSnapshot {
        self.inner.latest.read().await.clone()
    }

    /// Run one public-data cycle without credentials, databases, or orders.
    /// Used by `ARB_RUN_MODE=screen-volatile`.
    pub async fn screen_once(&self) -> VolatileScreenSnapshot {
        self.run_cycle().await
    }

    pub fn spawn(&self) {
        if !self.inner.config.enabled {
            info!("volatile screener disabled (VOLATILE_SCREENER_ENABLED)");
            return;
        }
        let worker = self.clone();
        tokio::spawn(async move {
            let mut ticker = tokio::time::interval(worker.inner.config.interval);
            ticker.set_missed_tick_behavior(MissedTickBehavior::Skip);
            loop {
                ticker.tick().await;
                let snapshot = worker.run_cycle().await;
                telemetry::record_scanner_run("volatile");
                if snapshot.status != "ok" {
                    warn!(status = %snapshot.status, "volatile screen completed with errors");
                }
                *worker.inner.latest.write().await = snapshot;
            }
        });
    }

    async fn run_cycle(&self) -> VolatileScreenSnapshot {
        // The volatile scanner reads this catalog only to keep stablecoin bases
        // out of its routes, so the fiat-dollar identity belongs here too.
        let include_fiat_usd = self.inner.config.market_config.include_fiat_usd_quote;
        let stable_catalog = fetch_catalog(
            &self.inner.client,
            &self.inner.config.market_config.catalog_url,
            &self.inner.config.market_config.extra_symbols,
            include_fiat_usd,
        )
        .await
        .unwrap_or_else(|_| {
            fallback_catalog(
                &self.inner.config.market_config.extra_symbols,
                include_fiat_usd,
            )
        });

        let market_config = &self.inner.config.market_config;
        let (binance, bybit, mexc, okx, gate) = tokio::join!(
            fetch_binance(&self.inner.client, market_config),
            fetch_bybit(&self.inner.client, market_config),
            fetch_mexc(&self.inner.client, market_config),
            fetch_okx(&self.inner.client, market_config),
            fetch_gate(&self.inner.client, market_config),
        );

        let mut quotes = Vec::new();
        let mut venues = Vec::new();
        for (name, result) in [
            ("binance", binance),
            ("bybit", bybit),
            ("mexc", mexc),
            ("okx", okx),
            ("gate", gate),
        ] {
            match result {
                Ok(mut rows) => {
                    venues.push(VenueStatus {
                        venue: name.to_string(),
                        ok: true,
                        markets: rows.len(),
                        detail: None,
                    });
                    quotes.append(&mut rows);
                }
                Err(error) => venues.push(VenueStatus {
                    venue: name.to_string(),
                    ok: false,
                    markets: 0,
                    detail: Some(format!("{error:#}")),
                }),
            }
        }

        let markets_observed = quotes.len();
        enrich_volatile_missing_depth(
            &self.inner.client,
            &stable_catalog,
            &mut quotes,
            &self.inner.config,
        )
        .await;
        let mut outcome = rank_volatile_candidates(&stable_catalog, &quotes, &self.inner.config);
        outcome.qualified.truncate(self.inner.config.max_results);
        for (index, candidate) in outcome.qualified.iter_mut().enumerate() {
            candidate.rank = index + 1;
        }
        outcome
            .rejected_preview
            .truncate(self.inner.config.max_rejected_preview);
        for (index, candidate) in outcome.rejected_preview.iter_mut().enumerate() {
            candidate.rank = index + 1;
        }

        let failed_venues = venues.iter().filter(|venue| !venue.ok).count();
        let status = if failed_venues == venues.len() {
            "unavailable"
        } else if failed_venues > 0 {
            "partial"
        } else {
            "ok"
        };
        VolatileScreenSnapshot {
            screened_at: Some(Utc::now()),
            status: status.to_string(),
            markets_observed,
            volatile_markets_considered: outcome.volatile_markets_considered,
            positive_routes_considered: outcome.positive_routes_considered,
            candidates: outcome.qualified,
            rejected_preview: outcome.rejected_preview,
            rejection_summary: outcome.rejection_summary,
            venues,
            methodology: volatile_methodology(),
        }
    }
}

fn methodology() -> String {
    "Builds a recurring-deviation watchlist instead of requiring a discount at the instant of screening. Stablecoin identity is checked against an external USD-price catalog, then the bounded grid audit requires one year of daily history, sufficient average daily range, repeated support regions, and no peg close outside 0.99-1.01 for more than five consecutive days. Current depth, volume, spread and buy readiness remain visible as risk flags; the executor still refuses an entry without a live fee-clearing support and exit wall. Screening only: no order is placed.".to_string()
}

fn volatile_methodology() -> String {
    "Groups the same volatile base/quote spot market across venues, buys at one venue's executable ask and sells at a different venue's executable bid, then hard-rejects routes that fail fee-adjusted edge, price-dislocation, local-spread, two-leg top-book depth, or two-leg 24h-volume gates. Stablecoin bases are excluded. Qualified routes assume inventory is already present on the sell venue; transfer and withdrawal compatibility are not inferred and no order is placed.".to_string()
}

/// Run a venue fetch only when it is enabled, without changing the shape of the
/// join so the result list stays aligned with the venue names.
async fn optional_venue<F>(enabled: bool, fetch: F) -> Option<anyhow::Result<Vec<VenueQuote>>>
where
    F: std::future::Future<Output = anyhow::Result<Vec<VenueQuote>>>,
{
    if enabled { Some(fetch.await) } else { None }
}

fn screening_client() -> Client {
    // Full exchange metadata/ticker arrays are much larger than the trading
    // hot-path payloads. Keep this isolated from the two-second trading client
    // so a slow catalog download cannot consume execution connections.
    //
    // The timeouts are configurable because they are the difference between
    // "this venue is slow from this region" and "this venue is down": three
    // seconds to complete a TCP+TLS handshake is comfortable from Europe and
    // tight from a cold container several regions away.
    // The IPv4 pin this screener used to own is now the process-wide egress
    // policy (it turned out the trading client and the latency probe needed it
    // just as badly). `STABLECOIN_SCREENER_IPV4_ONLY` still wins where it is
    // set, so existing deployments keep their configured behaviour; otherwise
    // the global `ARB_IPV4_ONLY` decides.
    apply_egress_policy(
        Client::builder()
            .tcp_nodelay(true)
            .connect_timeout(Duration::from_secs(
                u64_env("STABLECOIN_SCREENER_CONNECT_TIMEOUT_SECS", 5).clamp(1, 60),
            ))
            .timeout(Duration::from_secs(
                u64_env("STABLECOIN_SCREENER_TIMEOUT_SECS", 12).clamp(2, 120),
            ))
            .pool_max_idle_per_host(4)
            .user_agent("arbitrage-stablecoin-screen/1"),
        Some("STABLECOIN_SCREENER_IPV4_ONLY"),
    )
    .build()
    .expect("failed to build stablecoin screening client")
}

async fn fetch_catalog(
    client: &Client,
    url: &str,
    extras: &HashSet<String>,
    include_fiat_usd: bool,
) -> anyhow::Result<HashMap<String, StableAsset>> {
    let ttl = Duration::from_secs(u64_env("STABLECOIN_CATALOG_CACHE_SECS", 300).clamp(30, 3600));
    let body = get_json_cached(client, url.to_string(), ttl).await?;
    let entries = body
        .get("peggedAssets")
        .and_then(Value::as_array)
        .or_else(|| body.as_array())
        .ok_or_else(|| anyhow::anyhow!("stablecoin catalog has no peggedAssets array"))?;
    let mut out: HashMap<String, StableAsset> = HashMap::new();
    for entry in entries {
        let peg_type = entry.get("pegType").and_then(Value::as_str).unwrap_or("");
        if !peg_type.eq_ignore_ascii_case("peggedUSD") {
            continue;
        }
        let Some(symbol) = entry.get("symbol").and_then(Value::as_str).map(normalize) else {
            continue;
        };
        if symbol.is_empty() {
            continue;
        }
        let asset = StableAsset {
            symbol: symbol.clone(),
            name: entry
                .get("name")
                .and_then(Value::as_str)
                .map(str::to_string),
            price_usd: decimal_value(entry.get("price")),
        };
        // Symbols can collide across chains/projects. Prefer a record carrying
        // a usable reference price; ambiguity remains a reason for human review.
        match out.get(&symbol) {
            Some(existing) if existing.price_usd.is_some() && asset.price_usd.is_none() => {}
            _ => {
                out.insert(symbol, asset);
            }
        }
    }
    add_fiat_usd_quotes(&mut out, include_fiat_usd);
    add_extra_assets(&mut out, extras);
    anyhow::ensure!(
        !out.is_empty(),
        "stablecoin catalog returned no USD-pegged assets"
    );
    Ok(out)
}

fn fallback_catalog(
    extras: &HashSet<String>,
    include_fiat_usd: bool,
) -> HashMap<String, StableAsset> {
    // Availability fallback, not a claim that every item is currently safe or
    // redeemable. The risk screen still treats missing catalog prices harshly.
    let symbols = [
        "USDT", "USDC", "DAI", "FDUSD", "TUSD", "USDP", "PYUSD", "FRAX", "LUSD", "GUSD", "USD1",
        "USDE", "SUSDE", "USDD", "USDJ", "USDX", "RLUSD", "USDS", "SUSDS", "CRVUSD", "GHO", "MIM",
        "DOLA", "BUSD", "USTC", "EUSD", "USDB", "USDA", "USD0", "USDZ", "AUSD", "USUALUSD", "USDF",
        "USDR", "USDG", "USDL", "USDM", "USDQ", "USDY", "USDN", "USDV", "USDH", "USDK", "USDO",
        "USDW", "DEUSD", "MUSD", "YUSD", "OUSD", "BUIDL", "BOLD", "FEUSD", "USDGLO", "USDTB",
        "USDAI", "USDBC", "USDPLUS", "XUSD", "ZUSD", "HUSD", "VUSD", "CUSD", "SUSD", "AVUSD",
        "USR", "RUSD", "SRUSD", "SDAI", "SFRAX", "FXUSD", "SCRVUSD", "USDOFT", "LISUSD", "HAY",
    ];
    // Carry the peg itself as the reference price. Without one the default
    // `require_catalog_price` gate rejects every row the moment the external
    // catalog is unreachable, which empties the whole screen and reports
    // nothing but `catalog_price_missing` - a silent outage dressed up as "no
    // opportunities". A dollar peg is the one price that can be stated without
    // a live feed, and stating it is what lets the identity check work at all:
    // a reused ticker trading at 0.007 is still caught as a mismatch.
    //
    // It says nothing about whether the issuer is solvent or the coin is
    // actually holding its peg today. The historical audit and the risk flags
    // remain the checks that answer that.
    let mut out = symbols
        .into_iter()
        .map(|symbol| {
            (
                symbol.to_string(),
                StableAsset {
                    symbol: symbol.to_string(),
                    name: None,
                    price_usd: Some(Decimal::ONE),
                },
            )
        })
        .collect();
    add_fiat_usd_quotes(&mut out, include_fiat_usd);
    add_extra_assets(&mut out, extras);
    out
}

/// Kraken, Coinbase and Bitstamp quote stablecoins against fiat USD rather
/// than USDT, and those are the venues where the method's zero-fee promotions
/// have historically lived. Without a USD identity every such market is
/// discarded before it is ever looked at.
///
/// The dollar is the peg itself, so its reference price is exactly one. `ZUSD`
/// is Kraken's asset-class-prefixed spelling of the same unit.
fn add_fiat_usd_quotes(out: &mut HashMap<String, StableAsset>, include_fiat_usd: bool) {
    if !include_fiat_usd {
        return;
    }
    for symbol in ["USD", "ZUSD"] {
        out.entry(symbol.to_string())
            .or_insert_with(|| StableAsset {
                symbol: symbol.to_string(),
                name: Some("US dollar (fiat balance)".to_string()),
                price_usd: Some(Decimal::ONE),
            });
    }
}

fn add_extra_assets(out: &mut HashMap<String, StableAsset>, extras: &HashSet<String>) {
    for symbol in extras {
        out.entry(symbol.clone()).or_insert_with(|| StableAsset {
            symbol: symbol.clone(),
            name: None,
            price_usd: None,
        });
    }
}

/// Fetch and parse, retrying once on a transport failure.
///
/// A connect-phase failure is usually the network, not the venue - a route
/// that just came up, a DNS cache miss, a NAT table that dropped an entry. One
/// cheap retry on a fresh connection turns those into a normal cycle instead
/// of an empty screen. A venue that answers with an HTTP error or bad JSON is
/// not retried: it replied, and it will reply the same way again.
async fn get_json(client: &Client, url: String) -> anyhow::Result<Value> {
    match get_json_once(client, &url).await {
        Ok(value) => Ok(value),
        Err(first) if is_transport_error(&first) => {
            tokio::time::sleep(Duration::from_millis(250)).await;
            get_json_once(client, &url).await.map_err(|second| {
                anyhow::anyhow!("{second:#} (first attempt also failed: {first:#})")
            })
        }
        Err(error) => Err(error),
    }
}

async fn get_json_cached(
    client: &Client,
    url: String,
    ttl: Duration,
) -> anyhow::Result<Arc<Value>> {
    if let Some(value) = PUBLIC_JSON_CACHE
        .lock()
        .expect("public JSON cache poisoned")
        .get(&url)
        .filter(|entry| entry.fetched_at.elapsed() < ttl)
        .map(|entry| entry.value.clone())
    {
        telemetry::record_cache_hit();
        return Ok(value);
    }
    telemetry::record_cache_miss();

    let value = Arc::new(get_json(client, url.clone()).await?);
    let mut cache = PUBLIC_JSON_CACHE
        .lock()
        .expect("public JSON cache poisoned");
    cache.insert(
        url,
        CachedPublicJson {
            fetched_at: Instant::now(),
            value: Arc::clone(&value),
        },
    );
    cache.retain(|_, entry| entry.fetched_at.elapsed() < Duration::from_secs(86_400));
    Ok(value)
}

fn metadata_cache_ttl() -> Duration {
    Duration::from_secs(u64_env("STABLECOIN_METADATA_CACHE_SECS", 21_600).clamp(300, 86_400))
}

/// Host portion of `url`, used as the per-venue telemetry key. These screeners
/// address venues by base URL rather than by `ExchangeType`, so the host is the
/// only label available at the point the bytes are actually counted.
fn request_host(url: &str) -> String {
    url.split("://")
        .nth(1)
        .unwrap_or(url)
        .split('/')
        .next()
        .unwrap_or(url)
        .to_string()
}

/// True when the request never got an answer: connect, DNS, TLS or timeout.
fn is_transport_error(error: &anyhow::Error) -> bool {
    error
        .downcast_ref::<reqwest::Error>()
        .map(|error| error.is_connect() || error.is_timeout() || error.is_request())
        .unwrap_or(false)
}

async fn get_json_once(client: &Client, url: &str) -> anyhow::Result<Value> {
    let venue = request_host(url);
    telemetry::record_request(&venue);
    let response = client.get(url).send().await?;
    let status = response.status();
    let body = response.bytes().await?;
    telemetry::record_bytes_in(&venue, body.len() as u64);
    anyhow::ensure!(
        status.is_success(),
        "{url} returned HTTP {status}: {}",
        String::from_utf8_lossy(&body[..body.len().min(240)])
    );
    serde_json::from_slice(&body).map_err(|error| {
        anyhow::anyhow!(
            "{url} returned invalid JSON ({error}): {}",
            String::from_utf8_lossy(&body[..body.len().min(240)])
        )
    })
}

/// A placeholder assessment for a row that could not be audited this cycle. It
/// is never eligible: an unaudited market is not a qualified one.
fn unassessed(reason: String) -> crate::stablecoin_grid::HistoricalGridAssessment {
    crate::stablecoin_grid::HistoricalGridAssessment {
        history_days: 0,
        average_daily_range_bps: Decimal::ZERO,
        round_trip_cost_bps: Decimal::ZERO,
        net_daily_range_bps: Decimal::ZERO,
        consecutive_below_peg_days: 0,
        consecutive_above_peg_days: 0,
        max_consecutive_below_peg_days: 0,
        max_consecutive_above_peg_days: 0,
        max_forward_swing_bps: Decimal::ZERO,
        typical_forward_swing_bps: Decimal::ZERO,
        support_levels: Vec::new(),
        support_window_days: 0,
        eligible: false,
        rejection_reasons: vec![reason],
    }
}

async fn enrich_grid_history(
    client: &Client,
    cache: &RwLock<HistoryCache>,
    qualified: &mut Vec<ScreenCandidate>,
    rejected: &mut Vec<ScreenCandidate>,
    rejection_summary: &mut Vec<RejectionSummary>,
    config: &Config,
) {
    let ttl = Duration::from_secs(config.grid_history_cache_secs);
    // Spend the per-cycle request budget only on markets whose history is not
    // already cached, so each cycle reaches further into the universe.
    let stale: Vec<(usize, String, String)> = {
        let cache = cache.read().await;
        qualified
            .iter()
            .enumerate()
            .filter(|(_, row)| {
                cache
                    .fresh(&(row.venue.clone(), row.symbol.clone()), ttl)
                    .is_none()
            })
            .map(|(index, row)| (index, row.venue.clone(), row.symbol.clone()))
            .take(config.grid_history_limit)
            .collect()
    };
    let downloads = stale.iter().map(|(index, venue, symbol)| {
        let client = client.clone();
        let venue = venue.clone();
        let symbol = symbol.clone();
        async move {
            let result = fetch_daily_bars(&client, &venue, &symbol).await;
            (*index, venue, symbol, result)
        }
    });
    {
        let results = join_all(downloads).await;
        let mut cache = cache.write().await;
        for (_, venue, symbol, result) in results {
            cache.insert(
                (venue, symbol),
                result.map_err(|error| format!("{error:#}")),
            );
        }
    }

    let cache = cache.read().await;
    let mut failed_indices = Vec::new();
    for (index, candidate) in qualified.iter_mut().enumerate() {
        let key = (candidate.venue.clone(), candidate.symbol.clone());
        let assessment = match cache.fresh(&key, ttl) {
            Some(entry) => match &entry.result {
                Ok(bars) => {
                    let gates = crate::stablecoin_grid::HistoryGates {
                        min_history_days: config.grid_history_days,
                        min_daily_range_bps: config.grid_min_daily_range_bps,
                        peg_floor: dec!(0.99),
                        peg_ceiling: dec!(1.01),
                        max_peg_breach_days: config.grid_max_peg_breach_days,
                        min_support_levels: config.grid_min_support_levels,
                        support_lookback_days: config.grid_support_lookback_days,
                        support_tolerance_bps: config.grid_support_tolerance_bps,
                        min_support_touches: 2,
                        round_trip_cost_bps: candidate.round_trip_cost_bps,
                        min_net_daily_range_bps: config.grid_min_net_daily_range_bps,
                        // Reported to the dashboard, not gated on here: the
                        // screener's job is to show the operator the shape of a
                        // market, and a hard swing bar belongs with the other
                        // tunables rather than hidden inside discovery.
                        min_forward_swing_bps: Decimal::ZERO,
                        forward_swing_horizon_days: config.grid_forward_swing_horizon_days,
                    };
                    crate::stablecoin_grid::assess_history(bars, &gates)
                }
                Err(error) => unassessed(format!("history_unavailable:{error}")),
            },
            None => unassessed("history_not_enriched_within_cycle_limit".to_string()),
        };
        if !assessment.eligible {
            candidate
                .rejection_reasons
                .extend(assessment.rejection_reasons.clone());
            failed_indices.push(index);
        }
        candidate.grid_assessment = Some(assessment);
    }
    for index in failed_indices.into_iter().rev() {
        let candidate = qualified.remove(index);
        for reason in &candidate.rejection_reasons {
            if let Some(summary) = rejection_summary
                .iter_mut()
                .find(|row| row.reason == *reason)
            {
                summary.count += 1;
            } else {
                rejection_summary.push(RejectionSummary {
                    reason: reason.clone(),
                    count: 1,
                });
            }
        }
        rejected.push(candidate);
    }
    rejection_summary.sort_by(|a, b| b.count.cmp(&a.count).then_with(|| a.reason.cmp(&b.reason)));
}

/// Candles the audit asks for. Comfortably over the one-year requirement so a
/// venue that skips untraded days still clears 365 usable bars.
const HISTORY_CANDLE_TARGET: usize = 400;

/// How the venue lays a candle out. `assess_history` sorts and de-duplicates,
/// so only the field positions matter here, not the row ordering.
#[derive(Clone, Copy)]
enum CandleShape {
    /// `[ts, open, high, low, close, ..]` - Binance, MEXC, Bybit, OKX, Kraken.
    OpenHighLowClose,
    /// `[ts, .., close, high, low, ..]` - Gate and KuCoin agree on positions
    /// 2/3/4 even though the rest of their rows differ.
    CloseHighLow,
    /// Objects keyed by name - CoinEx v2.
    Named,
}

impl CandleShape {
    fn read(&self, row: &Value) -> Option<crate::stablecoin_grid::DailyBar> {
        let (timestamp, high, low, close) = match self {
            CandleShape::Named => (
                row.get("created_at").cloned(),
                decimal_value(row.get("high"))?,
                decimal_value(row.get("low"))?,
                decimal_value(row.get("close"))?,
            ),
            shape => {
                let values = row.as_array()?;
                let (high_i, low_i, close_i) = match shape {
                    CandleShape::CloseHighLow => (3, 4, 2),
                    _ => (2, 3, 4),
                };
                (
                    values.first().cloned(),
                    decimal_value(values.get(high_i))?,
                    decimal_value(values.get(low_i))?,
                    decimal_value(values.get(close_i))?,
                )
            }
        };
        Some(crate::stablecoin_grid::DailyBar {
            timestamp_ms: epoch_millis(timestamp.as_ref()?)?,
            high,
            low,
            close,
        })
    }
}

/// Venues disagree on seconds vs. milliseconds and on numeric vs. string. Any
/// value small enough to be a plausible second-precision epoch is scaled up.
fn epoch_millis(value: &Value) -> Option<i64> {
    let raw = value
        .as_i64()
        .or_else(|| value.as_str()?.trim().parse::<i64>().ok())?;
    if raw <= 0 {
        return None;
    }
    Some(if raw < 100_000_000_000 {
        raw * 1000
    } else {
        raw
    })
}

/// Where the candle array lives in the response body.
enum CandleContainer {
    Root,
    Pointer(&'static str),
    /// Kraken keys the series by its own canonical pair name, which is not
    /// always the name that was requested. Take the one array it returned.
    KrakenResult,
}

fn daily_history_url(
    venue: &str,
    symbol: &str,
) -> anyhow::Result<(String, CandleContainer, CandleShape)> {
    Ok(match venue {
        "binance" => {
            let base = resolve_base_url(ExchangeType::BinanceSpot, "https://api.binance.com");
            (
                format!(
                    "{base}/api/v3/klines?symbol={symbol}&interval=1d&limit={HISTORY_CANDLE_TARGET}"
                ),
                CandleContainer::Root,
                CandleShape::OpenHighLowClose,
            )
        }
        "mexc" => {
            let base = resolve_base_url(ExchangeType::MEXC, "https://api.mexc.com");
            (
                format!(
                    "{base}/api/v3/klines?symbol={symbol}&interval=1d&limit={HISTORY_CANDLE_TARGET}"
                ),
                CandleContainer::Root,
                CandleShape::OpenHighLowClose,
            )
        }
        "bybit" => {
            let base = resolve_base_url(ExchangeType::Bybit, "https://api.bybit.com");
            (
                format!(
                    "{base}/v5/market/kline?category=spot&symbol={symbol}&interval=D&limit={HISTORY_CANDLE_TARGET}"
                ),
                CandleContainer::Pointer("/result/list"),
                CandleShape::OpenHighLowClose,
            )
        }
        "gate" => {
            let base = std::env::var("STABLECOIN_SCREENER_GATE_BASE_URL")
                .unwrap_or_else(|_| "https://api.gateio.ws/api/v4".to_string());
            (
                format!(
                    "{base}/spot/candlesticks?currency_pair={symbol}&interval=1d&limit={HISTORY_CANDLE_TARGET}"
                ),
                CandleContainer::Root,
                CandleShape::CloseHighLow,
            )
        }
        "kucoin" => {
            let base = resolve_base_url(ExchangeType::KuCoin, "https://api.kucoin.com");
            let end = Utc::now().timestamp();
            let start = end - (HISTORY_CANDLE_TARGET as i64 * 86_400);
            (
                format!(
                    "{base}/api/v1/market/candles?type=1day&symbol={symbol}&startAt={start}&endAt={end}"
                ),
                CandleContainer::Pointer("/data"),
                CandleShape::CloseHighLow,
            )
        }
        "kraken" => {
            let base = resolve_base_url(ExchangeType::Kraken, "https://api.kraken.com");
            (
                format!("{base}/0/public/OHLC?pair={symbol}&interval=1440"),
                CandleContainer::KrakenResult,
                CandleShape::OpenHighLowClose,
            )
        }
        "coinex" => {
            let base = resolve_base_url(ExchangeType::CoinEx, "https://api.coinex.com");
            (
                format!(
                    "{base}/v2/spot/kline?market={symbol}&price_type=latest_price&period=1day&limit={HISTORY_CANDLE_TARGET}"
                ),
                CandleContainer::Pointer("/data"),
                CandleShape::Named,
            )
        }
        _ => anyhow::bail!("daily history is not implemented for {venue}"),
    })
}

/// Daily OHLC for one venue-native symbol.
///
/// Public because discovery is no longer the only consumer: the trading path
/// seeds its range measurement from the same bars (see
/// [`crate::grid_range_cache`]), and a second implementation of the venue
/// quirks below - seconds versus milliseconds, four different column orders,
/// OKX's 100-row page cap - would be a second set of them to get wrong.
pub async fn fetch_daily_bars(
    client: &Client,
    venue: &str,
    symbol: &str,
) -> anyhow::Result<Vec<crate::stablecoin_grid::DailyBar>> {
    if venue == "okx" {
        return fetch_okx_daily_bars(client, symbol).await;
    }
    let (url, container, shape) = daily_history_url(venue, symbol)?;
    let body = get_json(client, url).await?;
    let rows = match container {
        CandleContainer::Root => body.as_array().cloned(),
        CandleContainer::Pointer(pointer) => {
            body.pointer(pointer).and_then(Value::as_array).cloned()
        }
        CandleContainer::KrakenResult => body["result"]
            .as_object()
            .and_then(|result| result.values().find_map(Value::as_array).cloned()),
    }
    .ok_or_else(|| anyhow::anyhow!("{venue} daily history has no candle array"))?;
    Ok(rows.iter().filter_map(|row| shape.read(row)).collect())
}

/// OKX caps a single candle response at 100 rows, so a year needs paging. The
/// previous code rejected the venue outright, which quietly discarded every
/// OKX-only stablecoin market from discovery.
async fn fetch_okx_daily_bars(
    client: &Client,
    symbol: &str,
) -> anyhow::Result<Vec<crate::stablecoin_grid::DailyBar>> {
    const PAGE: usize = 100;
    let base = resolve_base_url(ExchangeType::OKX, "https://www.okx.com");
    let mut bars: Vec<crate::stablecoin_grid::DailyBar> = Vec::new();
    let mut after: Option<i64> = None;
    for _ in 0..HISTORY_CANDLE_TARGET.div_ceil(PAGE) {
        let mut url =
            format!("{base}/api/v5/market/history-candles?instId={symbol}&bar=1D&limit={PAGE}");
        if let Some(cursor) = after {
            // OKX pages backwards: `after` asks for candles older than this one.
            url.push_str(&format!("&after={cursor}"));
        }
        let body = get_json(client, url).await?;
        let rows = body["data"]
            .as_array()
            .ok_or_else(|| anyhow::anyhow!("okx daily history has no candle array"))?;
        let page = rows
            .iter()
            .filter_map(|row| CandleShape::OpenHighLowClose.read(row))
            .collect::<Vec<_>>();
        let Some(oldest) = page.iter().map(|bar| bar.timestamp_ms).min() else {
            break;
        };
        let exhausted = page.len() < PAGE;
        bars.extend(page);
        after = Some(oldest);
        if exhausted {
            break;
        }
    }
    anyhow::ensure!(
        !bars.is_empty(),
        "okx returned no daily candles for {symbol}"
    );
    Ok(bars)
}

async fn fetch_binance(client: &Client, config: &Config) -> anyhow::Result<Vec<VenueQuote>> {
    let base = resolve_base_url(ExchangeType::BinanceSpot, "https://api.binance.com");
    let (info, tickers, volumes) = tokio::join!(
        get_json_cached(
            client,
            format!("{base}/api/v3/exchangeInfo"),
            metadata_cache_ttl()
        ),
        get_json(client, format!("{base}/api/v3/ticker/bookTicker")),
        get_json(client, format!("{base}/api/v3/ticker/24hr")),
    );
    let info = info?;
    let tickers = tickers?;
    let volume_map = volumes
        .ok()
        .map(|value| parse_quote_volume_map(&value))
        .unwrap_or_default();
    let metadata = info["symbols"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|row| row["status"].as_str() == Some("TRADING"))
        .filter_map(|row| {
            Some((
                row["symbol"].as_str()?.to_string(),
                BinanceLikeSymbol {
                    base: normalize(row["baseAsset"].as_str()?),
                    quote: normalize(row["quoteAsset"].as_str()?),
                    reported_fees: binance_like_reported_fees(row),
                },
            ))
        })
        .collect::<HashMap<_, _>>();
    Ok(parse_binance_like(
        "binance",
        &tickers,
        &metadata,
        &volume_map,
        config,
        VenueFees {
            maker: dec!(10),
            taker: dec!(10),
        },
    ))
}

async fn fetch_mexc(client: &Client, config: &Config) -> anyhow::Result<Vec<VenueQuote>> {
    let base = resolve_base_url(ExchangeType::MEXC, "https://api.mexc.com");
    let (info, tickers, volumes) = tokio::join!(
        get_json_cached(
            client,
            format!("{base}/api/v3/exchangeInfo"),
            metadata_cache_ttl()
        ),
        get_json(client, format!("{base}/api/v3/ticker/bookTicker")),
        get_json(client, format!("{base}/api/v3/ticker/24hr")),
    );
    let info = info?;
    let tickers = tickers?;
    let volume_map = volumes
        .ok()
        .map(|value| parse_quote_volume_map(&value))
        .unwrap_or_default();
    let metadata = info["symbols"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|row| {
            row["isSpotTradingAllowed"].as_bool() == Some(true)
                || row["status"].as_str() == Some("1")
                || row["status"]
                    .as_str()
                    .map(|s| s.eq_ignore_ascii_case("ENABLED") || s.eq_ignore_ascii_case("TRADING"))
                    .unwrap_or(true)
        })
        .filter_map(|row| {
            Some((
                row["symbol"].as_str()?.to_string(),
                BinanceLikeSymbol {
                    base: normalize(row["baseAsset"].as_str()?),
                    quote: normalize(row["quoteAsset"].as_str()?),
                    reported_fees: binance_like_reported_fees(row),
                },
            ))
        })
        .collect::<HashMap<_, _>>();
    // MEXC publishes a real per-symbol rate in `exchangeInfo`, and on its
    // stablecoin markets that rate is the promotion the whole method rests on
    // (0 maker throughout, and 0 taker on several pairs). These defaults apply
    // only where it publishes nothing. Keeping maker and taker apart is what
    // lets a low-range pair qualify at all.
    Ok(parse_binance_like(
        "mexc",
        &tickers,
        &metadata,
        &volume_map,
        config,
        VenueFees {
            maker: Decimal::ZERO,
            taker: dec!(5),
        },
    ))
}

/// One market from a Binance-shaped `exchangeInfo`.
#[derive(Clone)]
struct BinanceLikeSymbol {
    base: String,
    quote: String,
    /// The rate the venue publishes for this exact market, where it publishes
    /// one. MEXC does, and its stablecoin markets are exactly where the
    /// zero-fee promotions this method depends on live. Binance does not (its
    /// `exchangeInfo` carries only commission *precision*), so it falls
    /// through to the venue default.
    reported_fees: Option<VenueFees>,
}

/// Per-symbol commissions arrive as fractions (0.0005 = 5 bps). Zero is a real
/// and meaningful value here - it *is* the promotion - so only a missing field
/// falls through to the venue default.
fn binance_like_reported_fees(row: &Value) -> Option<VenueFees> {
    match (
        decimal_value(row.get("makerCommission")),
        decimal_value(row.get("takerCommission")),
    ) {
        (Some(maker), Some(taker)) => Some(VenueFees {
            maker: maker * dec!(10_000),
            taker: taker * dec!(10_000),
        }),
        _ => None,
    }
}

fn parse_binance_like(
    venue: &str,
    tickers: &Value,
    metadata: &HashMap<String, BinanceLikeSymbol>,
    volumes: &HashMap<String, Decimal>,
    config: &Config,
    defaults: VenueFees,
) -> Vec<VenueQuote> {
    tickers
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|row| {
            let symbol = row["symbol"].as_str()?;
            let market = metadata.get(symbol)?.clone();
            make_quote(
                venue,
                symbol,
                market.base,
                market.quote,
                decimal_value(row.get("bidPrice"))?,
                decimal_value(row.get("askPrice"))?,
                decimal_value(row.get("bidQty")),
                decimal_value(row.get("askQty")),
                volumes
                    .get(symbol)
                    .copied()
                    .or_else(|| decimal_value(row.get("quoteVolume"))),
                resolve_fees(config, venue, symbol, defaults, market.reported_fees),
            )
        })
        .collect()
}

fn parse_quote_volume_map(value: &Value) -> HashMap<String, Decimal> {
    value
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|row| {
            let symbol = row.get("symbol")?.as_str()?.to_string();
            let volume = decimal_value(row.get("quoteVolume"))?;
            (volume > Decimal::ZERO).then_some((symbol, volume))
        })
        .collect()
}

async fn fetch_bybit(client: &Client, config: &Config) -> anyhow::Result<Vec<VenueQuote>> {
    let base = resolve_base_url(ExchangeType::Bybit, "https://api.bybit.com");
    let (info, tickers) = tokio::try_join!(
        get_json_cached(
            client,
            format!("{base}/v5/market/instruments-info?category=spot"),
            metadata_cache_ttl(),
        ),
        get_json(client, format!("{base}/v5/market/tickers?category=spot")),
    )?;
    let metadata = info["result"]["list"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|row| row["status"].as_str() == Some("Trading"))
        .filter_map(|row| {
            Some((
                row["symbol"].as_str()?.to_string(),
                (
                    normalize(row["baseCoin"].as_str()?),
                    normalize(row["quoteCoin"].as_str()?),
                ),
            ))
        })
        .collect::<HashMap<_, _>>();
    let defaults = VenueFees {
        maker: dec!(10),
        taker: dec!(10),
    };
    Ok(tickers["result"]["list"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|row| {
            let symbol = row["symbol"].as_str()?;
            let (base, quote) = metadata.get(symbol)?.clone();
            make_quote(
                "bybit",
                symbol,
                base,
                quote,
                decimal_value(row.get("bid1Price"))?,
                decimal_value(row.get("ask1Price"))?,
                decimal_value(row.get("bid1Size")),
                decimal_value(row.get("ask1Size")),
                decimal_value(row.get("turnover24h")),
                resolve_fees(config, "bybit", symbol, defaults, None),
            )
        })
        .collect())
}

async fn fetch_okx(client: &Client, config: &Config) -> anyhow::Result<Vec<VenueQuote>> {
    let base = resolve_base_url(ExchangeType::OKX, "https://www.okx.com");
    let (info, tickers) = tokio::try_join!(
        get_json_cached(
            client,
            format!("{base}/api/v5/public/instruments?instType=SPOT"),
            metadata_cache_ttl(),
        ),
        get_json(
            client,
            format!("{base}/api/v5/market/tickers?instType=SPOT")
        ),
    )?;
    let metadata = info["data"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|row| row["state"].as_str() == Some("live"))
        .filter_map(|row| {
            Some((
                row["instId"].as_str()?.to_string(),
                (
                    normalize(row["baseCcy"].as_str()?),
                    normalize(row["quoteCcy"].as_str()?),
                ),
            ))
        })
        .collect::<HashMap<_, _>>();
    let defaults = VenueFees {
        maker: dec!(8),
        taker: dec!(10),
    };
    Ok(tickers["data"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|row| {
            let symbol = row["instId"].as_str()?;
            let (base, quote) = metadata.get(symbol)?.clone();
            make_quote(
                "okx",
                symbol,
                base,
                quote,
                decimal_value(row.get("bidPx"))?,
                decimal_value(row.get("askPx"))?,
                decimal_value(row.get("bidSz")),
                decimal_value(row.get("askSz")),
                decimal_value(row.get("volCcy24h")),
                resolve_fees(config, "okx", symbol, defaults, None),
            )
        })
        .collect())
}

async fn fetch_gate(client: &Client, config: &Config) -> anyhow::Result<Vec<VenueQuote>> {
    let base = std::env::var("STABLECOIN_SCREENER_GATE_BASE_URL")
        .unwrap_or_else(|_| "https://api.gateio.ws/api/v4".to_string());
    let (info, tickers) = tokio::try_join!(
        get_json_cached(
            client,
            format!("{base}/spot/currency_pairs"),
            metadata_cache_ttl()
        ),
        get_json(client, format!("{base}/spot/tickers")),
    )?;
    let metadata = info
        .as_array()
        .into_iter()
        .flatten()
        .filter(|row| {
            row["trade_status"]
                .as_str()
                .map(|s| s == "tradable")
                .unwrap_or(true)
        })
        .filter_map(|row| {
            Some((
                row["id"].as_str()?.to_string(),
                (
                    normalize(row["base"].as_str()?),
                    normalize(row["quote"].as_str()?),
                ),
            ))
        })
        .collect::<HashMap<_, _>>();
    let defaults = VenueFees {
        maker: dec!(20),
        taker: dec!(20),
    };
    Ok(tickers
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|row| {
            let symbol = row["currency_pair"].as_str()?;
            let (base, quote) = metadata.get(symbol)?.clone();
            make_quote(
                "gate",
                symbol,
                base,
                quote,
                decimal_value(row.get("highest_bid"))?,
                decimal_value(row.get("lowest_ask"))?,
                decimal_value(row.get("highest_size")),
                decimal_value(row.get("lowest_size")),
                decimal_value(row.get("quote_volume")),
                resolve_fees(config, "gate", symbol, defaults, None),
            )
        })
        .collect())
}

/// KuCoin publishes a per-symbol maker/taker rate in the bulk ticker, which is
/// exactly the zero-fee promotion this method hunts for. Use it in preference
/// to any venue-wide default.
async fn fetch_kucoin(client: &Client, config: &Config) -> anyhow::Result<Vec<VenueQuote>> {
    let base = resolve_base_url(ExchangeType::KuCoin, "https://api.kucoin.com");
    let tickers = get_json(client, format!("{base}/api/v1/market/allTickers")).await?;
    let defaults = VenueFees {
        maker: dec!(10),
        taker: dec!(10),
    };
    Ok(tickers
        .pointer("/data/ticker")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(|row| {
            let symbol = row["symbol"].as_str()?;
            let (base_asset, quote_asset) = symbol.split_once('-')?;
            // Rates arrive as fractions (0.001 = 10 bps); zero is a real value
            // here, so only a missing field falls through to the default.
            let reported = match (
                decimal_value(row.get("makerFeeRate")),
                decimal_value(row.get("takerFeeRate")),
            ) {
                (Some(maker), Some(taker)) => Some(VenueFees {
                    maker: maker * dec!(10_000),
                    taker: taker * dec!(10_000),
                }),
                _ => None,
            };
            make_quote(
                "kucoin",
                symbol,
                normalize(base_asset),
                normalize(quote_asset),
                decimal_value(row.get("buy"))?,
                decimal_value(row.get("sell"))?,
                decimal_value(row.get("bestBidSize")),
                decimal_value(row.get("bestAskSize")),
                decimal_value(row.get("volValue")),
                resolve_fees(config, "kucoin", symbol, defaults, reported),
            )
        })
        .collect())
}

/// Kraken quotes most stablecoins against fiat USD rather than USDT, which is
/// the venue the source method originally used. `wsname` carries the readable
/// `BASE/QUOTE` form; the raw pair id keeps its X/Z asset-class prefixes.
async fn fetch_kraken(client: &Client, config: &Config) -> anyhow::Result<Vec<VenueQuote>> {
    let base = resolve_base_url(ExchangeType::Kraken, "https://api.kraken.com");
    let (info, tickers) = tokio::try_join!(
        get_json_cached(
            client,
            format!("{base}/0/public/AssetPairs"),
            metadata_cache_ttl()
        ),
        get_json(client, format!("{base}/0/public/Ticker")),
    )?;
    let metadata = info["result"]
        .as_object()
        .into_iter()
        .flatten()
        .filter(|(_, row)| row["status"].as_str().unwrap_or("online") == "online")
        .filter_map(|(pair, row)| {
            let wsname = row["wsname"].as_str()?;
            let (base_asset, quote_asset) = wsname.split_once('/')?;
            Some((
                pair.clone(),
                (normalize(base_asset), normalize(quote_asset)),
            ))
        })
        .collect::<HashMap<_, _>>();
    let defaults = VenueFees {
        maker: dec!(16),
        taker: dec!(26),
    };
    Ok(tickers["result"]
        .as_object()
        .into_iter()
        .flatten()
        .filter_map(|(pair, row)| {
            let (base_asset, quote_asset) = metadata.get(pair)?.clone();
            let level = |field: &str| decimal_value(row.get(field)?.as_array()?.first());
            let size = |field: &str| decimal_value(row.get(field)?.as_array()?.get(2));
            // `v[1]`/`p[1]` are the rolling 24h base volume and VWAP.
            let volume_quote = match (
                decimal_value(row.get("v").and_then(|v| v.as_array()?.get(1))),
                decimal_value(row.get("p").and_then(|p| p.as_array()?.get(1))),
            ) {
                (Some(volume), Some(vwap)) => Some(volume * vwap),
                _ => None,
            };
            make_quote(
                "kraken",
                pair,
                base_asset,
                quote_asset,
                level("b")?,
                level("a")?,
                size("b"),
                size("a"),
                volume_quote,
                resolve_fees(config, "kraken", pair, defaults, None),
            )
        })
        .collect())
}

/// CoinEx needs both API versions: v2 carries the market catalog and the
/// per-market fee rates, but its bulk ticker publishes only trade prices. The
/// v1 bulk ticker is the one that carries an executable book, and a last-trade
/// price is never accepted as a price you could have bought at.
async fn fetch_coinex(client: &Client, config: &Config) -> anyhow::Result<Vec<VenueQuote>> {
    let base = resolve_base_url(ExchangeType::CoinEx, "https://api.coinex.com");
    let (info, tickers) = tokio::try_join!(
        get_json_cached(
            client,
            format!("{base}/v2/spot/market"),
            metadata_cache_ttl()
        ),
        get_json(client, format!("{base}/v1/market/ticker/all")),
    )?;
    let metadata = info["data"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|row| {
            let market = row["market"].as_str()?.to_string();
            let reported = match (
                decimal_value(row.get("maker_fee_rate")),
                decimal_value(row.get("taker_fee_rate")),
            ) {
                (Some(maker), Some(taker)) => Some(VenueFees {
                    maker: maker * dec!(10_000),
                    taker: taker * dec!(10_000),
                }),
                _ => None,
            };
            Some((
                market,
                (
                    normalize(row["base_ccy"].as_str()?),
                    normalize(row["quote_ccy"].as_str()?),
                    reported,
                ),
            ))
        })
        .collect::<HashMap<_, _>>();
    let defaults = VenueFees {
        maker: dec!(20),
        taker: dec!(20),
    };
    Ok(tickers
        .pointer("/data/ticker")
        .and_then(Value::as_object)
        .into_iter()
        .flatten()
        .filter_map(|(symbol, row)| {
            let (base_asset, quote_asset, reported) = metadata.get(symbol)?.clone();
            let bid = decimal_value(row.get("buy"))?;
            let ask = decimal_value(row.get("sell"))?;
            // v1 reports base volume; the rest of the screen compares quote.
            let volume_quote = match (
                decimal_value(row.get("vol")),
                decimal_value(row.get("last")),
            ) {
                (Some(volume), Some(last)) => Some(volume * last),
                _ => None,
            };
            make_quote(
                "coinex",
                symbol,
                base_asset,
                quote_asset,
                bid,
                ask,
                decimal_value(row.get("buy_amount")),
                decimal_value(row.get("sell_amount")),
                volume_quote,
                resolve_fees(config, "coinex", symbol, defaults, reported),
            )
        })
        .collect())
}

#[allow(clippy::too_many_arguments)]
fn make_quote(
    venue: &str,
    symbol: &str,
    base: String,
    quote: String,
    bid: Decimal,
    ask: Decimal,
    bid_qty: Option<Decimal>,
    ask_qty: Option<Decimal>,
    volume_24h_quote: Option<Decimal>,
    fees: VenueFees,
) -> Option<VenueQuote> {
    if bid <= Decimal::ZERO || ask <= Decimal::ZERO || ask < bid {
        return None;
    }
    Some(VenueQuote {
        venue: venue.to_string(),
        symbol: symbol.to_string(),
        base,
        quote,
        bid,
        ask,
        bid_qty: bid_qty.filter(|value| *value > Decimal::ZERO),
        ask_qty: ask_qty.filter(|value| *value > Decimal::ZERO),
        volume_24h_quote: volume_24h_quote.filter(|value| *value > Decimal::ZERO),
        taker_fee_bps: fees.taker,
        maker_fee_bps: fees.maker,
    })
}

/// Batch ticker endpoints omit top-level quantities on Gate. Enrich only the
/// discounted stablecoin rows that could survive the economics gate, bounded
/// per cycle so a wide venue never turns into an unbounded REST fan-out.
async fn enrich_missing_depth(
    client: &Client,
    catalog: &HashMap<String, StableAsset>,
    quotes: &mut [VenueQuote],
    config: &Config,
) {
    if config.depth_enrichment_limit == 0 {
        return;
    }
    let mut targets = quotes
        .iter()
        .enumerate()
        .filter(|(_, row)| {
            row.venue == "gate"
                && (row.bid_qty.is_none() || row.ask_qty.is_none())
                && catalog.contains_key(&row.base)
                && catalog.contains_key(&row.quote)
                && row.ask < Decimal::ONE
                && bps(Decimal::ONE - row.ask) >= config.min_discount_bps
        })
        .map(|(index, row)| (index, row.symbol.clone(), bps(Decimal::ONE - row.ask)))
        .collect::<Vec<_>>();
    targets.sort_by(|a, b| b.2.cmp(&a.2));
    targets.truncate(config.depth_enrichment_limit);

    let base = std::env::var("STABLECOIN_SCREENER_GATE_BASE_URL")
        .unwrap_or_else(|_| "https://api.gateio.ws/api/v4".to_string());
    let urls = targets
        .iter()
        .map(|(_, symbol, _)| format!("{base}/spot/order_book?currency_pair={symbol}&limit=5"))
        .collect::<Vec<_>>();
    let requests = urls.into_iter().map(|url| async move {
        get_json(client, url)
            .await
            .ok()
            .and_then(parse_gate_top_quantities)
    });
    let results = join_all(requests).await;
    for ((index, _, _), result) in targets.into_iter().zip(results) {
        if let Some((bid_qty, ask_qty)) = result {
            quotes[index].bid_qty = Some(bid_qty);
            quotes[index].ask_qty = Some(ask_qty);
        }
    }
}

fn parse_gate_top_quantities(book: Value) -> Option<(Decimal, Decimal)> {
    let quantity = |side: &str| -> Option<Decimal> {
        book.get(side)?
            .as_array()?
            .first()?
            .as_array()?
            .get(1)
            .and_then(|value| decimal_value(Some(value)))
            .filter(|value| *value > Decimal::ZERO)
    };
    Some((quantity("bids")?, quantity("asks")?))
}

#[derive(Default)]
struct ScreeningOutcome {
    stablecoin_markets_considered: usize,
    qualified: Vec<ScreenCandidate>,
    rejected_preview: Vec<ScreenCandidate>,
    rejection_summary: Vec<RejectionSummary>,
}

/// Build the strategy watchlist independently of whether an entry happens to
/// exist in the current ticker. The source method screens recurring historical
/// movement and leaves limit orders near verified support walls; requiring a
/// live discount here made the discovery list empty during normal peg periods.
fn rank_grid_watchlist(
    catalog: &HashMap<String, StableAsset>,
    quotes: &[VenueQuote],
    config: &Config,
) -> ScreeningOutcome {
    let eligible = quotes
        .iter()
        .filter(|row| {
            row.base != row.quote
                && catalog.contains_key(&row.base)
                && catalog.contains_key(&row.quote)
        })
        .collect::<Vec<_>>();

    let mut mids: HashMap<(String, String), Vec<Decimal>> = HashMap::new();
    for row in &eligible {
        mids.entry((row.base.clone(), row.quote.clone()))
            .or_default()
            .push((row.bid + row.ask) / dec!(2));
    }

    let stablecoin_markets_considered = eligible.len();
    let mut qualified = Vec::new();
    let mut rejected_preview = Vec::new();
    let mut rejection_counts: HashMap<String, usize> = HashMap::new();
    for row in eligible {
        let base_asset = &catalog[&row.base];
        let quote_asset = &catalog[&row.quote];
        let catalog_ratio = match (base_asset.price_usd, quote_asset.price_usd) {
            (Some(base), Some(quote)) if base > Decimal::ZERO && quote > Decimal::ZERO => {
                Some(base / quote)
            }
            _ => None,
        };
        let reference_ratio = Decimal::ONE;
        let group = &mids[&(row.base.clone(), row.quote.clone())];
        let cross_venue_mid = median(group);
        let venues_observed = group.len();

        // Identity failures used to be counted and dropped. That left the
        // operator reading "candidates 0, rejected preview 0" while every row
        // in the universe had in fact been eliminated for one stated reason -
        // indistinguishable from a scanner that found nothing to look at. Keep
        // a bounded sample so the funnel can always show its own first stage.
        let identity_failure = if config.require_catalog_price && catalog_ratio.is_none() {
            Some("catalog_price_missing")
        } else {
            match (cross_venue_mid, catalog_ratio) {
                (Some(market_mid), Some(catalog_mid))
                    if bps((market_mid - catalog_mid).abs() / catalog_mid)
                        > config.max_catalog_divergence_bps =>
                {
                    Some("identity_price_mismatch")
                }
                _ => None,
            }
        };
        if let Some(reason) = identity_failure {
            count_rejection(&mut rejection_counts, reason);
            // Half the preview budget at most: the historical audit rejects
            // rows later and both stages need to stay visible.
            let identity_budget =
                (config.max_rejected_preview / 2).max(usize::from(config.max_rejected_preview > 0));
            if rejected_preview.len() < identity_budget {
                rejected_preview.push(identity_rejection_row(
                    row,
                    base_asset,
                    quote_asset,
                    reference_ratio,
                    catalog_ratio,
                    cross_venue_mid,
                    venues_observed,
                    config,
                    reason,
                ));
            }
            continue;
        }

        // May be negative while the pair is above one. That is useful context:
        // the watchlist remains visible and the executor simply waits.
        let gross_discount_bps = bps((reference_ratio - row.ask) / reference_ratio);
        let spread_bps = bps((row.ask - row.bid) / row.ask);
        let net_edge_bps =
            gross_discount_bps - row.taker_fee_bps * dec!(2) - config.slippage_buffer_bps;
        let round_trip_cost_bps = config.round_trip_cost_bps(row);
        let ask_top_notional = row.ask_qty.map(|qty| qty * row.ask);
        let bid_top_notional = row.bid_qty.map(|qty| qty * row.bid);
        let market_depeg = cross_venue_mid
            .map(|mid| {
                (mid - reference_ratio).abs()
                    > reference_ratio * config.global_depeg_bps / dec!(10000)
            })
            .unwrap_or(true)
            || catalog_ratio
                .map(|ratio| {
                    (ratio - reference_ratio).abs()
                        > reference_ratio * config.global_depeg_bps / dec!(10000)
                })
                .unwrap_or(false);
        let local_outlier = cross_venue_mid
            .map(|mid| row.ask < mid * (Decimal::ONE - config.min_discount_bps / dec!(10000)))
            .unwrap_or(false);

        let mut risk_flags = Vec::new();
        if gross_discount_bps >= config.min_discount_bps {
            risk_flags.push("at_or_below_buy_threshold_now".to_string());
        } else {
            risk_flags.push("waiting_for_buy_level".to_string());
        }
        if market_depeg {
            risk_flags.push("market_wide_depeg".to_string());
        }
        if local_outlier {
            risk_flags.push("venue_local_discount".to_string());
        }
        if venues_observed < 2 {
            risk_flags.push("single_venue_observation".to_string());
        }
        if spread_bps > config.wide_spread_bps {
            risk_flags.push("current_spread_wide".to_string());
        }
        match ask_top_notional {
            Some(value) if value < config.min_top_notional_usd => {
                risk_flags.push("current_entry_depth_thin".to_string())
            }
            None => risk_flags.push("current_entry_depth_unverified".to_string()),
            _ => {}
        }
        match bid_top_notional {
            Some(value) if value < config.min_top_notional_usd => {
                risk_flags.push("current_exit_depth_thin".to_string())
            }
            None => risk_flags.push("current_exit_depth_unverified".to_string()),
            _ => {}
        }
        match row.volume_24h_quote {
            Some(value) if value < config.min_volume_24h_usd => {
                risk_flags.push("low_24h_volume_high_variation".to_string())
            }
            None => risk_flags.push("volume_unverified".to_string()),
            _ => {}
        }

        let score = score_watchlist_row(
            gross_discount_bps,
            round_trip_cost_bps,
            row.volume_24h_quote,
            venues_observed,
            &risk_flags,
            config,
        );
        qualified.push(ScreenCandidate {
            rank: 0,
            score,
            venue: row.venue.clone(),
            symbol: row.symbol.clone(),
            base: base_asset.symbol.clone(),
            base_name: base_asset.name.clone(),
            quote: quote_asset.symbol.clone(),
            bid: row.bid,
            ask: row.ask,
            reference_ratio,
            catalog_ratio,
            cross_venue_mid,
            gross_discount_bps,
            net_edge_bps,
            spread_bps,
            taker_fee_bps_each_side: row.taker_fee_bps,
            maker_fee_bps: row.maker_fee_bps,
            round_trip_cost_bps,
            slippage_buffer_bps: config.slippage_buffer_bps,
            ask_top_notional,
            bid_top_notional,
            volume_24h_quote: row.volume_24h_quote,
            venues_observed,
            risk_flags,
            rejection_reasons: Vec::new(),
            grid_assessment: None,
        });
    }

    qualified.sort_by(|left, right| right.score.cmp(&left.score));
    let mut rejection_summary = rejection_counts
        .into_iter()
        .map(|(reason, count)| RejectionSummary { reason, count })
        .collect::<Vec<_>>();
    rejection_summary.sort_by(|a, b| b.count.cmp(&a.count).then_with(|| a.reason.cmp(&b.reason)));
    ScreeningOutcome {
        stablecoin_markets_considered,
        qualified,
        rejected_preview,
        rejection_summary,
    }
}

/// A funnel row for a market eliminated before it could be measured. The
/// economics fields stay at zero on purpose: nothing was computed for a row
/// whose identity could not be established.
#[allow(clippy::too_many_arguments)]
fn identity_rejection_row(
    row: &VenueQuote,
    base_asset: &StableAsset,
    quote_asset: &StableAsset,
    reference_ratio: Decimal,
    catalog_ratio: Option<Decimal>,
    cross_venue_mid: Option<Decimal>,
    venues_observed: usize,
    config: &Config,
    reason: &str,
) -> ScreenCandidate {
    ScreenCandidate {
        rank: 0,
        score: 0,
        venue: row.venue.clone(),
        symbol: row.symbol.clone(),
        base: base_asset.symbol.clone(),
        base_name: base_asset.name.clone(),
        quote: quote_asset.symbol.clone(),
        bid: row.bid,
        ask: row.ask,
        reference_ratio,
        catalog_ratio,
        cross_venue_mid,
        gross_discount_bps: Decimal::ZERO,
        net_edge_bps: Decimal::ZERO,
        spread_bps: Decimal::ZERO,
        taker_fee_bps_each_side: row.taker_fee_bps,
        maker_fee_bps: row.maker_fee_bps,
        round_trip_cost_bps: config.round_trip_cost_bps(row),
        slippage_buffer_bps: config.slippage_buffer_bps,
        ask_top_notional: row.ask_qty.map(|qty| qty * row.ask),
        bid_top_notional: row.bid_qty.map(|qty| qty * row.bid),
        volume_24h_quote: row.volume_24h_quote,
        venues_observed,
        risk_flags: Vec::new(),
        rejection_reasons: vec![reason.to_string()],
        grid_assessment: None,
    }
}

/// Gate's batch ticker omits quantities. Enrich only Gate markets that form a
/// currently positive cross-venue route, ordered by reported quote volume and
/// bounded per cycle to avoid an unbounded REST fan-out.
async fn enrich_volatile_missing_depth(
    client: &Client,
    stable_catalog: &HashMap<String, StableAsset>,
    quotes: &mut [VenueQuote],
    config: &VolatileConfig,
) {
    if config.depth_enrichment_limit == 0 {
        return;
    }
    let mut targets = quotes
        .iter()
        .enumerate()
        .filter(|(_, row)| {
            row.venue == "gate"
                && (row.bid_qty.is_none() || row.ask_qty.is_none())
                && config.quote_assets.contains(&row.quote)
                && !stable_catalog.contains_key(&row.base)
                && quotes.iter().any(|other| {
                    other.venue != row.venue
                        && other.base == row.base
                        && other.quote == row.quote
                        && (other.bid > row.ask || row.bid > other.ask)
                })
        })
        .map(|(index, row)| {
            (
                index,
                row.symbol.clone(),
                row.volume_24h_quote.unwrap_or(Decimal::ZERO),
            )
        })
        .collect::<Vec<_>>();
    targets.sort_by(|a, b| b.2.cmp(&a.2));
    targets.truncate(config.depth_enrichment_limit);

    let base = std::env::var("STABLECOIN_SCREENER_GATE_BASE_URL")
        .unwrap_or_else(|_| "https://api.gateio.ws/api/v4".to_string());
    let requests = targets.iter().map(|(_, symbol, _)| {
        let url = format!("{base}/spot/order_book?currency_pair={symbol}&limit=5");
        async move {
            get_json(client, url)
                .await
                .ok()
                .and_then(parse_gate_top_quantities)
        }
    });
    let results = join_all(requests).await;
    for ((index, _, _), result) in targets.into_iter().zip(results) {
        if let Some((bid_qty, ask_qty)) = result {
            quotes[index].bid_qty = Some(bid_qty);
            quotes[index].ask_qty = Some(ask_qty);
        }
    }
}

#[derive(Default)]
struct VolatileScreeningOutcome {
    volatile_markets_considered: usize,
    positive_routes_considered: usize,
    qualified: Vec<VolatileCandidate>,
    rejected_preview: Vec<VolatileCandidate>,
    rejection_summary: Vec<RejectionSummary>,
}

fn rank_volatile_candidates(
    stable_catalog: &HashMap<String, StableAsset>,
    quotes: &[VenueQuote],
    config: &VolatileConfig,
) -> VolatileScreeningOutcome {
    let mut groups: HashMap<(String, String), Vec<&VenueQuote>> = HashMap::new();
    for row in quotes.iter().filter(|row| {
        row.base != row.quote
            && config.quote_assets.contains(&row.quote)
            && !stable_catalog.contains_key(&row.base)
    }) {
        groups
            .entry((row.base.clone(), row.quote.clone()))
            .or_default()
            .push(row);
    }

    let mut volatile_markets_considered = 0;
    let mut positive_routes_considered = 0;
    let mut qualified = Vec::new();
    let mut rejected_preview = Vec::new();
    let mut rejection_counts: HashMap<String, usize> = HashMap::new();

    for ((base, quote), rows) in groups {
        let venues_observed = rows
            .iter()
            .map(|row| row.venue.as_str())
            .collect::<HashSet<_>>()
            .len();
        if venues_observed < 2 {
            continue;
        }
        volatile_markets_considered += rows.len();

        for buy in &rows {
            for sell in &rows {
                if buy.venue == sell.venue || sell.bid <= buy.ask {
                    continue;
                }
                positive_routes_considered += 1;
                let gross_edge_bps = bps((sell.bid - buy.ask) / buy.ask);
                let net_edge_bps = gross_edge_bps
                    - buy.taker_fee_bps
                    - sell.taker_fee_bps
                    - config.slippage_buffer_bps;
                let buy_local_spread_bps = bps((buy.ask - buy.bid) / buy.ask);
                let sell_local_spread_bps = bps((sell.ask - sell.bid) / sell.ask);
                let buy_top_notional = buy.ask_qty.map(|quantity| quantity * buy.ask);
                let sell_top_notional = sell.bid_qty.map(|quantity| quantity * sell.bid);

                let mut risk_flags = vec![
                    "prefunded_sell_inventory_required".to_string(),
                    "transfer_route_unverified".to_string(),
                ];
                if venues_observed == 2 {
                    risk_flags.push("two_venue_observation".to_string());
                }
                if gross_edge_bps > config.max_gross_edge_bps {
                    risk_flags.push("possible_symbol_collision_or_stale_quote".to_string());
                }

                let mut rejection_reasons = Vec::new();
                if net_edge_bps < config.min_net_edge_bps {
                    rejection_reasons.push("net_edge_below_threshold".to_string());
                }
                if gross_edge_bps > config.max_gross_edge_bps {
                    rejection_reasons.push("price_dislocation_too_large".to_string());
                }
                if buy_local_spread_bps > config.max_local_spread_bps {
                    rejection_reasons.push("buy_spread_too_wide".to_string());
                }
                if sell_local_spread_bps > config.max_local_spread_bps {
                    rejection_reasons.push("sell_spread_too_wide".to_string());
                }
                match buy_top_notional {
                    Some(value) if value < config.min_top_notional_usd => {
                        rejection_reasons.push("insufficient_buy_depth".to_string())
                    }
                    None if config.require_verified_depth => {
                        rejection_reasons.push("buy_depth_unverified".to_string())
                    }
                    _ => {}
                }
                match sell_top_notional {
                    Some(value) if value < config.min_top_notional_usd => {
                        rejection_reasons.push("insufficient_sell_depth".to_string())
                    }
                    None if config.require_verified_depth => {
                        rejection_reasons.push("sell_depth_unverified".to_string())
                    }
                    _ => {}
                }
                match buy.volume_24h_quote {
                    Some(value) if value < config.min_volume_24h_usd => {
                        rejection_reasons.push("low_buy_24h_volume".to_string())
                    }
                    None if config.require_verified_volume => {
                        rejection_reasons.push("buy_volume_unverified".to_string())
                    }
                    _ => {}
                }
                match sell.volume_24h_quote {
                    Some(value) if value < config.min_volume_24h_usd => {
                        rejection_reasons.push("low_sell_24h_volume".to_string())
                    }
                    None if config.require_verified_volume => {
                        rejection_reasons.push("sell_volume_unverified".to_string())
                    }
                    _ => {}
                }

                let score = score_volatile_candidate(net_edge_bps, venues_observed, &risk_flags);
                let candidate = VolatileCandidate {
                    rank: 0,
                    score,
                    base: base.clone(),
                    quote: quote.clone(),
                    buy_venue: buy.venue.clone(),
                    buy_symbol: buy.symbol.clone(),
                    buy_ask: buy.ask,
                    sell_venue: sell.venue.clone(),
                    sell_symbol: sell.symbol.clone(),
                    sell_bid: sell.bid,
                    gross_edge_bps,
                    net_edge_bps,
                    buy_fee_bps: buy.taker_fee_bps,
                    sell_fee_bps: sell.taker_fee_bps,
                    slippage_buffer_bps: config.slippage_buffer_bps,
                    buy_local_spread_bps,
                    sell_local_spread_bps,
                    buy_top_notional,
                    sell_top_notional,
                    buy_volume_24h_quote: buy.volume_24h_quote,
                    sell_volume_24h_quote: sell.volume_24h_quote,
                    venues_observed,
                    risk_flags,
                    rejection_reasons: rejection_reasons.clone(),
                };
                if rejection_reasons.is_empty() {
                    qualified.push(candidate);
                } else {
                    for reason in &rejection_reasons {
                        count_rejection(&mut rejection_counts, reason);
                    }
                    rejected_preview.push(candidate);
                }
            }
        }
    }

    qualified.sort_by(|a, b| {
        b.score
            .cmp(&a.score)
            .then_with(|| b.net_edge_bps.cmp(&a.net_edge_bps))
    });
    rejected_preview.sort_by(|a, b| {
        a.rejection_reasons
            .len()
            .cmp(&b.rejection_reasons.len())
            .then_with(|| b.net_edge_bps.cmp(&a.net_edge_bps))
    });
    let mut rejection_summary = rejection_counts
        .into_iter()
        .map(|(reason, count)| RejectionSummary { reason, count })
        .collect::<Vec<_>>();
    rejection_summary.sort_by(|a, b| b.count.cmp(&a.count).then_with(|| a.reason.cmp(&b.reason)));

    VolatileScreeningOutcome {
        volatile_markets_considered,
        positive_routes_considered,
        qualified,
        rejected_preview,
        rejection_summary,
    }
}

fn score_volatile_candidate(
    net_edge_bps: Decimal,
    venues_observed: usize,
    flags: &[String],
) -> i32 {
    let mut score = ((net_edge_bps.max(Decimal::ZERO).min(dec!(200)) / dec!(200)) * dec!(80))
        .round()
        .to_i32()
        .unwrap_or(0);
    score += ((venues_observed.saturating_sub(2)).min(4) as i32) * 5;
    if flags
        .iter()
        .any(|flag| flag == "possible_symbol_collision_or_stale_quote")
    {
        score -= 40;
    }
    score.clamp(0, 100)
}

fn count_rejection(counts: &mut HashMap<String, usize>, reason: &str) {
    *counts.entry(reason.to_string()).or_default() += 1;
}

/// Discovery priority, not a return forecast. It decides two things: what an
/// operator reads first, and which markets get this cycle's bounded history
/// budget. Historical daily range takes over as the primary sort once the
/// audit has run.
///
/// The signs follow the method: movement and cheapness are what make a pair
/// tradeable, obscurity is where the movement lives, and a market-wide depeg
/// is the one deviation that is a warning rather than an opportunity.
fn score_watchlist_row(
    gross_discount_bps: Decimal,
    round_trip_cost_bps: Decimal,
    volume_24h_quote: Option<Decimal>,
    venues_observed: usize,
    risk_flags: &[String],
    config: &Config,
) -> i32 {
    let deviation = gross_discount_bps
        .abs()
        .min(dec!(500))
        .round()
        .to_i32()
        .unwrap_or(0);
    let obscurity_bonus = match volume_24h_quote {
        None => 50,
        Some(value) if value < dec!(100000) => 40,
        Some(value) if value < dec!(1000000) => 30,
        Some(value) if value < dec!(10000000) => 20,
        _ => 0,
    };
    // The method's second filter after movement is cost: a cheap market turns
    // a small daily range into profit, an expensive one cannot.
    let cost_bonus = match round_trip_cost_bps {
        cost if cost <= config.grid_safety_margin_bps => 60,
        cost if cost <= dec!(10) => 40,
        cost if cost <= dec!(20) => 20,
        _ => 0,
    };
    // A pair quoted on several venues has cross-venue confirmation and a
    // second place to exit, which the method treats as a safety property.
    let breadth_bonus = (venues_observed.min(5) as i32 - 1).max(0) * 5;
    let flag_adjustment: i32 = risk_flags
        .iter()
        .map(|flag| match flag.as_str() {
            // Cheap everywhere means the peg itself is in question, which is
            // the case the method says to walk away from.
            "market_wide_depeg" => -120,
            // Cheap here but not elsewhere is the entry the method wants.
            "venue_local_discount" => 30,
            "single_venue_observation" => -20,
            "current_spread_wide" => -15,
            "current_entry_depth_thin" | "current_exit_depth_thin" => -10,
            "current_entry_depth_unverified" | "current_exit_depth_unverified" => -5,
            "volume_unverified" => -5,
            _ => 0,
        })
        .sum();
    deviation + obscurity_bonus + cost_bonus + breadth_bonus + flag_adjustment
}

fn median(values: &[Decimal]) -> Option<Decimal> {
    if values.is_empty() {
        return None;
    }
    let mut sorted = values.to_vec();
    sorted.sort();
    let middle = sorted.len() / 2;
    if sorted.len() % 2 == 0 {
        Some((sorted[middle - 1] + sorted[middle]) / dec!(2))
    } else {
        Some(sorted[middle])
    }
}

fn bps(fraction: Decimal) -> Decimal {
    (fraction * dec!(10000)).round_dp(2)
}

fn decimal_value(value: Option<&Value>) -> Option<Decimal> {
    let value = value?;
    if let Some(raw) = value.as_str() {
        return raw.parse().ok();
    }
    value.as_f64().and_then(Decimal::from_f64)
}

fn normalize(value: &str) -> String {
    value.trim().to_ascii_uppercase()
}

/// Maker and taker cost for one market, in basis points per side.
#[derive(Debug, Clone, Copy)]
struct VenueFees {
    maker: Decimal,
    taker: Decimal,
}

/// Resolve what this account actually pays, most specific source first: an
/// operator override for the exact market, then a rate the venue publishes per
/// symbol, then an operator override for the venue, then the retail default.
///
/// The per-market layer matters more here than anywhere else in the engine.
/// Zero-fee stablecoin promotions are granted to individual pairs, and the
/// whole method depends on knowing which ones are actually free right now.
fn resolve_fees(
    config: &Config,
    venue: &str,
    symbol: &str,
    defaults: VenueFees,
    reported: Option<VenueFees>,
) -> VenueFees {
    let key = format!("{venue}:{symbol}").to_ascii_lowercase();
    VenueFees {
        maker: config
            .pair_maker_fee_overrides
            .get(&key)
            .copied()
            .or_else(|| reported.map(|fees| fees.maker))
            .or_else(|| config.maker_fee_overrides.get(venue).copied())
            .unwrap_or(defaults.maker),
        taker: config
            .pair_taker_fee_overrides
            .get(&key)
            .copied()
            .or_else(|| reported.map(|fees| fees.taker))
            .or_else(|| config.fee_overrides.get(venue).copied())
            .unwrap_or(defaults.taker),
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

fn decimal_env(key: &str, fallback: Decimal) -> Decimal {
    std::env::var(key)
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(fallback)
}

fn csv_env(key: &str) -> HashSet<String> {
    std::env::var(key)
        .unwrap_or_default()
        .split(',')
        .map(normalize)
        .filter(|value| !value.is_empty())
        .collect()
}

fn json_decimal_map_env(key: &str) -> HashMap<String, Decimal> {
    let Ok(raw) = std::env::var(key) else {
        return HashMap::new();
    };
    let Ok(values) = serde_json::from_str::<HashMap<String, Value>>(&raw) else {
        return HashMap::new();
    };
    values
        .into_iter()
        .filter_map(|(name, value)| {
            decimal_value(Some(&value)).map(|fee| (name.to_ascii_lowercase(), fee))
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn config() -> Config {
        Config {
            enabled: true,
            interval: Duration::from_secs(60),
            min_discount_bps: dec!(20),
            min_top_notional_usd: dec!(250),
            min_volume_24h_usd: dec!(100000),
            wide_spread_bps: dec!(30),
            global_depeg_bps: dec!(100),
            max_catalog_divergence_bps: dec!(2000),
            require_catalog_price: true,
            slippage_buffer_bps: dec!(10),
            max_results: 100,
            max_rejected_preview: 20,
            depth_enrichment_limit: 25,
            catalog_url: String::new(),
            extra_symbols: HashSet::new(),
            fee_overrides: HashMap::new(),
            maker_fee_overrides: HashMap::new(),
            pair_taker_fee_overrides: HashMap::new(),
            pair_maker_fee_overrides: HashMap::new(),
            grid_history_days: 365,
            grid_min_daily_range_bps: dec!(25),
            grid_max_peg_breach_days: 5,
            grid_history_limit: 25,
            grid_min_support_levels: 2,
            grid_support_lookback_days: 90,
            grid_support_tolerance_bps: dec!(10),
            grid_min_net_daily_range_bps: dec!(10),
            grid_forward_swing_horizon_days: 3,
            grid_safety_margin_bps: dec!(5),
            grid_history_cache_secs: 43_200,
            venues: ALL_VENUES.iter().map(|venue| venue.to_string()).collect(),
            include_fiat_usd_quote: true,
        }
    }

    fn asset(symbol: &str, price: Decimal) -> StableAsset {
        StableAsset {
            symbol: symbol.to_string(),
            name: None,
            price_usd: Some(price),
        }
    }

    fn volatile_config() -> VolatileConfig {
        VolatileConfig {
            enabled: true,
            interval: Duration::from_secs(30),
            min_net_edge_bps: dec!(15),
            max_gross_edge_bps: dec!(500),
            min_top_notional_usd: dec!(250),
            min_volume_24h_usd: dec!(100000),
            max_local_spread_bps: dec!(30),
            require_verified_depth: true,
            require_verified_volume: true,
            slippage_buffer_bps: dec!(10),
            max_results: 100,
            max_rejected_preview: 20,
            depth_enrichment_limit: 25,
            quote_assets: HashSet::from(["USDT".to_string()]),
            market_config: config(),
        }
    }

    fn volatile_quote(
        venue: &str,
        bid: Decimal,
        ask: Decimal,
        quantity: Decimal,
        fee: Decimal,
    ) -> VenueQuote {
        VenueQuote {
            venue: venue.to_string(),
            symbol: format!("BTCUSDT-{venue}"),
            base: "BTC".to_string(),
            quote: "USDT".to_string(),
            bid,
            ask,
            bid_qty: Some(quantity),
            ask_qty: Some(quantity),
            volume_24h_quote: Some(dec!(1000000)),
            taker_fee_bps: fee,
            maker_fee_bps: fee,
        }
    }

    /// A market that is on peg, liquid and cheap: the shape the watchlist is
    /// supposed to keep even when there is nothing to buy this second.
    fn stable_quote(
        venue: &str,
        symbol: &str,
        base: &str,
        bid: Decimal,
        ask: Decimal,
    ) -> VenueQuote {
        VenueQuote {
            venue: venue.to_string(),
            symbol: symbol.to_string(),
            base: base.to_string(),
            quote: "USDT".to_string(),
            bid,
            ask,
            bid_qty: Some(dec!(1000)),
            ask_qty: Some(dec!(1000)),
            volume_24h_quote: Some(dec!(1000000)),
            taker_fee_bps: dec!(5),
            maker_fee_bps: dec!(5),
        }
    }

    #[test]
    fn parser_uses_executable_bid_ask_and_metadata() {
        let tickers = serde_json::json!([{
            "symbol": "USD1USDT", "bidPrice": "0.969", "bidQty": "500",
            "askPrice": "0.970", "askQty": "400"
        }]);
        let metadata = HashMap::from([(
            "USD1USDT".to_string(),
            BinanceLikeSymbol {
                base: "USD1".to_string(),
                quote: "USDT".to_string(),
                reported_fees: None,
            },
        )]);
        let rows = parse_binance_like(
            "mexc",
            &tickers,
            &metadata,
            &HashMap::new(),
            &config(),
            VenueFees {
                maker: Decimal::ZERO,
                taker: dec!(5),
            },
        );
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].ask, dec!(0.970));
        assert_eq!(rows[0].ask_qty, Some(dec!(400)));
        assert_eq!(rows[0].maker_fee_bps, Decimal::ZERO);
    }

    /// MEXC publishes a per-symbol rate and its stablecoin markets carry the
    /// zero-fee promotion the method depends on. Reading it wrong is not a
    /// rounding error: pricing a 0/0 pair at the 0/5 venue default adds 5 bps
    /// to a trade whose entire edge is ~20 bps.
    #[test]
    fn a_published_per_symbol_rate_beats_the_venue_default() {
        let tickers = serde_json::json!([{
            "symbol": "USDCUSDT", "bidPrice": "0.9985", "bidQty": "500",
            "askPrice": "0.9986", "askQty": "400"
        }]);
        let metadata = HashMap::from([(
            "USDCUSDT".to_string(),
            BinanceLikeSymbol {
                base: "USDC".to_string(),
                quote: "USDT".to_string(),
                // Zero is the promotion, not a missing field.
                reported_fees: binance_like_reported_fees(&serde_json::json!({
                    "makerCommission": "0", "takerCommission": "0"
                })),
            },
        )]);
        let rows = parse_binance_like(
            "mexc",
            &tickers,
            &metadata,
            &HashMap::new(),
            &config(),
            VenueFees {
                maker: Decimal::ZERO,
                taker: dec!(5),
            },
        );
        assert_eq!(
            rows[0].taker_fee_bps,
            Decimal::ZERO,
            "venue default must not win"
        );
        assert_eq!(rows[0].maker_fee_bps, Decimal::ZERO);
    }

    /// A venue that publishes nothing per symbol (Binance's `exchangeInfo`
    /// carries only commission *precision*) must not be read as fee-free.
    #[test]
    fn a_venue_that_publishes_no_per_symbol_rate_keeps_its_default() {
        assert!(
            binance_like_reported_fees(&serde_json::json!({
                "baseCommissionPrecision": 8, "quoteCommissionPrecision": 8
            }))
            .is_none()
        );
    }

    #[test]
    fn an_exact_market_fee_override_beats_the_venue_default() {
        let mut zero_fee = config();
        zero_fee
            .pair_taker_fee_overrides
            .insert("bybit:pyusdusdt".to_string(), Decimal::ZERO);
        zero_fee
            .pair_maker_fee_overrides
            .insert("bybit:pyusdusdt".to_string(), Decimal::ZERO);
        let defaults = VenueFees {
            maker: dec!(10),
            taker: dec!(10),
        };
        let promoted = resolve_fees(&zero_fee, "bybit", "PYUSDUSDT", defaults, None);
        assert_eq!(promoted.maker, Decimal::ZERO);
        assert_eq!(promoted.taker, Decimal::ZERO);
        // Any other market on the same venue keeps the standard rate.
        let ordinary = resolve_fees(&zero_fee, "bybit", "FDUSDUSDT", defaults, None);
        assert_eq!(ordinary.taker, dec!(10));
    }

    #[test]
    fn a_rate_the_venue_publishes_per_symbol_beats_the_venue_default() {
        let reported = Some(VenueFees {
            maker: Decimal::ZERO,
            taker: dec!(1),
        });
        let fees = resolve_fees(
            &config(),
            "kucoin",
            "PYUSD-USDT",
            VenueFees {
                maker: dec!(10),
                taker: dec!(10),
            },
            reported,
        );
        assert_eq!(fees.maker, Decimal::ZERO);
        assert_eq!(fees.taker, dec!(1));
    }

    #[test]
    fn venue_local_discount_ranks_above_market_wide_depeg() {
        let catalog = HashMap::from([
            ("USD1".to_string(), asset("USD1", dec!(1))),
            ("USDT".to_string(), asset("USDT", dec!(1))),
        ]);
        let quote = |venue: &str, bid: Decimal, ask: Decimal| {
            stable_quote(venue, "USD1USDT", "USD1", bid, ask)
        };
        let local = vec![
            quote("cheap", dec!(0.969), dec!(0.970)),
            quote("fair-a", dec!(0.999), dec!(1.000)),
            quote("fair-b", dec!(0.998), dec!(0.999)),
        ];
        let local_ranked = rank_grid_watchlist(&catalog, &local, &config()).qualified;
        assert_eq!(local_ranked[0].venue, "cheap");
        assert!(
            local_ranked[0]
                .risk_flags
                .contains(&"venue_local_discount".to_string())
        );
        assert!(
            !local_ranked[0]
                .risk_flags
                .contains(&"market_wide_depeg".to_string())
        );

        let global = vec![
            quote("a", dec!(0.969), dec!(0.970)),
            quote("b", dec!(0.968), dec!(0.970)),
            quote("c", dec!(0.967), dec!(0.969)),
        ];
        let global_ranked = rank_grid_watchlist(&catalog, &global, &config()).qualified;
        assert!(
            global_ranked[0]
                .risk_flags
                .contains(&"market_wide_depeg".to_string())
        );
        assert!(local_ranked[0].score > global_ranked[0].score);
    }

    #[test]
    fn fees_and_slippage_are_removed_from_displayed_discount() {
        let catalog = HashMap::from([
            ("FRAX".to_string(), asset("FRAX", dec!(1))),
            ("USDT".to_string(), asset("USDT", dec!(1))),
        ]);
        let mut row = stable_quote("gate", "FRAX_USDT", "FRAX", dec!(0.969), dec!(0.970));
        row.taker_fee_bps = dec!(20);
        row.maker_fee_bps = dec!(20);
        let ranked = rank_grid_watchlist(&catalog, &[row], &config()).qualified;
        assert_eq!(ranked[0].gross_discount_bps, dec!(300));
        assert_eq!(ranked[0].net_edge_bps, dec!(250));
        // Maker entry + taker exit + the configured safety margin.
        assert_eq!(ranked[0].round_trip_cost_bps, dec!(45));
    }

    #[test]
    fn a_zero_fee_market_outranks_an_identical_expensive_one() {
        let catalog = HashMap::from([
            ("PYUSD".to_string(), asset("PYUSD", dec!(1))),
            ("USDT".to_string(), asset("USDT", dec!(1))),
        ]);
        let mut free = stable_quote("bybit", "PYUSDUSDT", "PYUSD", dec!(0.998), dec!(0.999));
        free.taker_fee_bps = Decimal::ZERO;
        free.maker_fee_bps = Decimal::ZERO;
        let mut costly = stable_quote("gate", "PYUSD_USDT", "PYUSD", dec!(0.998), dec!(0.999));
        costly.taker_fee_bps = dec!(20);
        costly.maker_fee_bps = dec!(20);
        let ranked = rank_grid_watchlist(&catalog, &[costly, free], &config()).qualified;
        assert_eq!(ranked[0].venue, "bybit");
        assert!(ranked[0].round_trip_cost_bps < ranked[1].round_trip_cost_bps);
    }

    #[test]
    fn non_catalog_tokens_are_not_misclassified_by_one_dollar_price() {
        let catalog = HashMap::from([("USDT".to_string(), asset("USDT", dec!(1)))]);
        let quotes = vec![stable_quote(
            "x",
            "RANDOMUSDT",
            "RANDOM",
            dec!(0.95),
            dec!(0.96),
        )];
        assert!(
            rank_grid_watchlist(&catalog, &quotes, &config())
                .qualified
                .is_empty()
        );
    }

    #[test]
    fn reused_symbol_with_incompatible_market_price_is_rejected() {
        let catalog = HashMap::from([
            ("XAI".to_string(), asset("XAI", dec!(1))),
            ("USDT".to_string(), asset("USDT", dec!(1))),
        ]);
        let quotes = vec![stable_quote(
            "bybit",
            "XAIUSDT",
            "XAI",
            dec!(0.0069),
            dec!(0.0070),
        )];
        let outcome = rank_grid_watchlist(&catalog, &quotes, &config());
        assert!(outcome.qualified.is_empty());
        assert!(
            outcome
                .rejection_summary
                .iter()
                .any(|row| row.reason == "identity_price_mismatch")
        );
    }

    #[test]
    fn thin_and_low_volume_markets_stay_on_the_watchlist_as_flags() {
        // The method deliberately hunts obscure pairs, so thin books and low
        // volume are warnings the executor re-checks live, not discovery
        // rejections. Dropping them here is what emptied the watchlist before.
        let catalog = HashMap::from([
            ("USD1".to_string(), asset("USD1", dec!(1))),
            ("USDT".to_string(), asset("USDT", dec!(1))),
        ]);
        let mut row = stable_quote("gate", "USD1_USDT", "USD1", dec!(0.969), dec!(0.970));
        row.bid_qty = Some(dec!(10));
        row.ask_qty = Some(dec!(5));
        row.volume_24h_quote = Some(dec!(100));
        let outcome = rank_grid_watchlist(&catalog, &[row], &config());
        assert_eq!(outcome.qualified.len(), 1);
        assert!(outcome.qualified[0].rejection_reasons.is_empty());
        for flag in [
            "current_entry_depth_thin",
            "current_exit_depth_thin",
            "low_24h_volume_high_variation",
        ] {
            assert!(
                outcome.qualified[0].risk_flags.contains(&flag.to_string()),
                "missing {flag}"
            );
        }
    }

    #[test]
    fn the_offline_fallback_catalog_can_still_qualify_a_market() {
        // Without a reference price every row dies on `catalog_price_missing`
        // the moment the external catalog is unreachable, which empties the
        // screen and reports it as "no opportunities".
        let catalog = fallback_catalog(&HashSet::new(), true);
        for symbol in ["USDT", "PYUSD", "USD"] {
            assert_eq!(
                catalog.get(symbol).and_then(|asset| asset.price_usd),
                Some(Decimal::ONE),
                "{symbol} has no reference price"
            );
        }
        let quotes = vec![stable_quote(
            "bybit",
            "PYUSDUSDT",
            "PYUSD",
            dec!(0.998),
            dec!(0.999),
        )];
        let outcome = rank_grid_watchlist(&catalog, &quotes, &config());
        assert_eq!(outcome.qualified.len(), 1);
        // The stated peg is still a real identity check, not a bypass.
        let collision = vec![stable_quote(
            "bybit",
            "XAIUSDT",
            "XAI",
            dec!(0.0069),
            dec!(0.0070),
        )];
        let mut with_collision = catalog.clone();
        with_collision.insert(
            "XAI".to_string(),
            StableAsset {
                symbol: "XAI".to_string(),
                name: None,
                price_usd: Some(Decimal::ONE),
            },
        );
        assert!(
            rank_grid_watchlist(&with_collision, &collision, &config())
                .qualified
                .is_empty()
        );
    }

    #[test]
    fn a_universe_wide_identity_failure_is_visible_in_the_funnel() {
        // The failure this reproduces: every row eliminated at the identity
        // stage, and a dashboard reading "candidates 0, rejected preview 0" -
        // indistinguishable from a scanner that found nothing to look at.
        let catalog = HashMap::from([
            (
                "USD1".to_string(),
                StableAsset {
                    symbol: "USD1".to_string(),
                    name: None,
                    price_usd: None,
                },
            ),
            (
                "USDT".to_string(),
                StableAsset {
                    symbol: "USDT".to_string(),
                    name: None,
                    price_usd: None,
                },
            ),
        ]);
        let quotes = vec![stable_quote(
            "gate",
            "USD1_USDT",
            "USD1",
            dec!(0.998),
            dec!(0.999),
        )];
        let outcome = rank_grid_watchlist(&catalog, &quotes, &config());
        assert!(outcome.qualified.is_empty());
        assert_eq!(outcome.rejected_preview.len(), 1);
        assert_eq!(
            outcome.rejected_preview[0].rejection_reasons,
            vec!["catalog_price_missing"]
        );
        assert!(
            outcome
                .rejection_summary
                .iter()
                .any(|row| row.reason == "catalog_price_missing" && row.count == 1)
        );
    }

    #[test]
    fn identity_rejections_cannot_crowd_out_the_historical_ones() {
        let catalog = HashMap::from([
            (
                "USD1".to_string(),
                StableAsset {
                    symbol: "USD1".to_string(),
                    name: None,
                    price_usd: None,
                },
            ),
            (
                "USDT".to_string(),
                StableAsset {
                    symbol: "USDT".to_string(),
                    name: None,
                    price_usd: None,
                },
            ),
        ]);
        let quotes = (0..50)
            .map(|index| {
                stable_quote(
                    "gate",
                    &format!("USD1_USDT_{index}"),
                    "USD1",
                    dec!(0.998),
                    dec!(0.999),
                )
            })
            .collect::<Vec<_>>();
        let outcome = rank_grid_watchlist(&catalog, &quotes, &config());
        assert_eq!(
            outcome.rejected_preview.len(),
            config().max_rejected_preview / 2
        );
    }

    #[test]
    fn cached_history_frees_the_next_cycles_budget_for_new_markets() {
        let mut cache = HistoryCache::default();
        let key = ("bybit".to_string(), "PYUSDUSDT".to_string());
        assert!(cache.fresh(&key, Duration::from_secs(60)).is_none());
        cache.insert(key.clone(), Ok(Vec::new()));
        assert!(cache.fresh(&key, Duration::from_secs(60)).is_some());
        // An expired entry is treated as absent, so the market is re-downloaded.
        assert!(cache.fresh(&key, Duration::ZERO).is_none());
        // Failures are remembered too: a delisted market must not consume the
        // budget on every tick at the expense of markets never looked at.
        let broken = ("gate".to_string(), "DELISTED_USDT".to_string());
        cache.insert(broken.clone(), Err("404".to_string()));
        assert!(cache.fresh(&broken, Duration::from_secs(60)).is_some());
    }

    #[test]
    fn the_history_cache_evicts_its_oldest_entry_when_full() {
        let mut cache = HistoryCache::default();
        for index in 0..HistoryCache::CAPACITY {
            cache.insert(
                ("venue".to_string(), format!("PAIR{index}")),
                Ok(Vec::new()),
            );
        }
        cache.insert(("venue".to_string(), "NEWEST".to_string()), Ok(Vec::new()));
        assert_eq!(cache.entries.len(), HistoryCache::CAPACITY);
        assert!(
            cache
                .fresh(
                    &("venue".to_string(), "NEWEST".to_string()),
                    Duration::from_secs(60)
                )
                .is_some()
        );
    }

    #[test]
    fn a_pair_sitting_on_peg_is_kept_and_marked_as_waiting() {
        let catalog = HashMap::from([
            ("PYUSD".to_string(), asset("PYUSD", dec!(1))),
            ("USDT".to_string(), asset("USDT", dec!(1))),
        ]);
        let quotes = vec![stable_quote(
            "bybit",
            "PYUSDUSDT",
            "PYUSD",
            dec!(0.9999),
            dec!(1.0000),
        )];
        let outcome = rank_grid_watchlist(&catalog, &quotes, &config());
        assert_eq!(outcome.qualified.len(), 1);
        assert!(
            outcome.qualified[0]
                .risk_flags
                .contains(&"waiting_for_buy_level".to_string())
        );
    }
    #[test]
    fn volatile_route_uses_different_venue_ask_and_bid() {
        let catalog = HashMap::from([("USDT".to_string(), asset("USDT", dec!(1)))]);
        let quotes = vec![
            volatile_quote("buy", dec!(99.9), dec!(100), dec!(20), dec!(10)),
            volatile_quote("sell", dec!(101), dec!(101.1), dec!(20), dec!(10)),
        ];
        let outcome = rank_volatile_candidates(&catalog, &quotes, &volatile_config());
        assert_eq!(outcome.qualified.len(), 1);
        assert_eq!(outcome.qualified[0].buy_venue, "buy");
        assert_eq!(outcome.qualified[0].sell_venue, "sell");
        assert_eq!(outcome.qualified[0].gross_edge_bps, dec!(100));
        assert_eq!(outcome.qualified[0].net_edge_bps, dec!(70));
    }

    #[test]
    fn volatile_scanner_never_builds_a_same_venue_route() {
        let catalog = HashMap::from([("USDT".to_string(), asset("USDT", dec!(1)))]);
        let quotes = vec![volatile_quote(
            "only",
            dec!(101),
            dec!(100),
            dec!(20),
            dec!(10),
        )];
        let outcome = rank_volatile_candidates(&catalog, &quotes, &volatile_config());
        assert_eq!(outcome.positive_routes_considered, 0);
        assert!(outcome.qualified.is_empty());
    }

    #[test]
    fn volatile_fees_can_remove_an_apparent_cross_venue_edge() {
        let catalog = HashMap::from([("USDT".to_string(), asset("USDT", dec!(1)))]);
        let quotes = vec![
            volatile_quote("buy", dec!(99.9), dec!(100), dec!(20), dec!(10)),
            volatile_quote("sell", dec!(100.3), dec!(100.4), dec!(20), dec!(10)),
        ];
        let outcome = rank_volatile_candidates(&catalog, &quotes, &volatile_config());
        assert!(outcome.qualified.is_empty());
        assert_eq!(outcome.rejected_preview.len(), 1);
        assert!(
            outcome.rejected_preview[0]
                .rejection_reasons
                .contains(&"net_edge_below_threshold".to_string())
        );
    }

    #[test]
    fn volatile_thin_leg_and_implausible_gap_are_rejected() {
        let catalog = HashMap::from([("USDT".to_string(), asset("USDT", dec!(1)))]);
        let quotes = vec![
            volatile_quote("buy", dec!(99.9), dec!(100), dec!(1), dec!(10)),
            volatile_quote("sell", dec!(120), dec!(120.1), dec!(20), dec!(10)),
        ];
        let outcome = rank_volatile_candidates(&catalog, &quotes, &volatile_config());
        assert!(outcome.qualified.is_empty());
        let reasons = &outcome.rejected_preview[0].rejection_reasons;
        assert!(reasons.contains(&"insufficient_buy_depth".to_string()));
        assert!(reasons.contains(&"price_dislocation_too_large".to_string()));
    }

    #[test]
    fn stablecoin_bases_are_excluded_from_volatile_routes() {
        let catalog = HashMap::from([
            ("USDT".to_string(), asset("USDT", dec!(1))),
            ("USDC".to_string(), asset("USDC", dec!(1))),
        ]);
        let mut buy = volatile_quote("buy", dec!(0.98), dec!(0.981), dec!(1000), dec!(10));
        let mut sell = volatile_quote("sell", dec!(1), dec!(1.001), dec!(1000), dec!(10));
        for row in [&mut buy, &mut sell] {
            row.base = "USDC".to_string();
            row.symbol = format!("USDCUSDT-{}", row.venue);
        }
        let outcome = rank_volatile_candidates(&catalog, &[buy, sell], &volatile_config());
        assert_eq!(outcome.volatile_markets_considered, 0);
        assert!(outcome.qualified.is_empty());
    }
}
