//! Polymarket prediction-market arbitrage - detection (paper-first).
//!
//! Two settlement-guaranteed arbitrages, both keyed off the fact that a full
//! set of a market's outcome shares is *always* redeemable for exactly \$1:
//!
//! 1. **Binary "YES + NO < \$1"** - a market has a YES token and a NO token;
//!    exactly one settles to \$1. If `ask(YES) + ask(NO) < \$1` (net of fees)
//!    you buy both and lock in the difference at resolution. The mirror case,
//!    `bid(YES) + bid(NO) > \$1`, lets you sell/merge a set for more than \$1.
//!
//! 2. **Neg-risk basket** - a multi-candidate event ("who wins?") is modelled
//!    on Polymarket as a *group* of binary markets sharing a neg-risk id, with
//!    exactly one YES resolving to \$1. If `sum of  ask(YESi) < \$1` across the group
//!    you buy every outcome's YES. This is the "one side is falling drags the
//!    basket sum under \$1" case - it re-triggers whenever any leg cheapens.
//!
//! The engine here is **pure and synchronous** (no I/O) so the math is fully
//! unit-tested; [`PolymarketExchange`] supplies the live books, and
//! [`spawn_scanner`] wires the two together as a background paper scanner. No
//! orders are ever placed - live execution (EIP-712 CLOB signing + CTF
//! split/merge) is a deliberate phase-2 follow-up.

use std::collections::HashMap;
use std::time::{Duration, Instant};

use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use serde::{Deserialize, Serialize};
use tokio::sync::watch;
use tracing::{info, warn};

use crate::database::PgClient;
use crate::exchanges::PolymarketExchange;
use crate::exchanges::polymarket::PredictionMarket;
use crate::exchanges::traits::OrderBookData;

/// Which mispricing an opportunity captures.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PredictionStrategy {
    /// Binary market: `ask(YES) + ask(NO) < $1` - buy the set.
    BinaryUnderpriced,
    /// Binary market: `bid(YES) + bid(NO) > $1` - sell/merge the set.
    BinaryOverpriced,
    /// Neg-risk group: `sum of  ask(YESi) < $1` - buy every outcome's YES.
    NegRiskBasket,
}

impl PredictionStrategy {
    pub fn as_str(self) -> &'static str {
        match self {
            PredictionStrategy::BinaryUnderpriced => "binary_underpriced",
            PredictionStrategy::BinaryOverpriced => "binary_overpriced",
            PredictionStrategy::NegRiskBasket => "neg_risk_basket",
        }
    }
}

/// Which direction the set trade goes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum PredictionSide {
    /// Acquire a full set of shares (pay `cost`, redeem for \$1 at resolution).
    Buy,
    /// Dispose of a full set (sell each leg, or split \$1 -> set and sell).
    Sell,
}

/// One leg of a set trade - a single CLOB token to buy or sell.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PredictionLeg {
    pub token_id: String,
    pub label: String,
    pub side: PredictionSide,
    /// The touch price this leg would execute at (best ask for a buy leg,
    /// best bid for a sell leg).
    pub price: Decimal,
    /// Size available at that touch - the binding constraint on how many sets
    /// we can fill at the detected edge.
    pub size: Decimal,
}

/// A detected, settlement-guaranteed arbitrage on Polymarket.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PredictionOpportunity {
    pub strategy: PredictionStrategy,
    pub side: PredictionSide,
    /// Market condition id (binary) or neg-risk group id (basket).
    pub market_id: String,
    pub question: String,
    pub neg_risk: bool,
    pub legs: Vec<PredictionLeg>,
    /// Total price of one full set across all legs.
    pub cost_per_set: Decimal,
    /// Edge before fees, in bps of the \$1 set notional.
    pub gross_edge_bps: Decimal,
    /// Edge after the Polymarket winner fee, in bps of \$1.
    pub net_edge_bps: Decimal,
    /// Sets executable at the detected touch (min leg size, capped by notional).
    pub sets: Decimal,
    /// USD notional deployed (`cost_per_set x sets` for a buy).
    pub notional_usd: Decimal,
    /// Estimated profit after fees and the gas cushion.
    pub est_profit_usd: Decimal,
    /// Depth-aware fillable size: complete sets that clear \$1 walking the
    /// *whole* book, not just the touch. This is the size you could really put
    /// on; `sets` above is the optimistic touch figure kept for comparison.
    pub depth_sets: Decimal,
    /// Average price per set across that depth fill (>= `cost_per_set` on a
    /// buy - deeper levels are worse).
    pub depth_avg_price: Decimal,
    /// Net edge after fees on the *average* depth price. The honest edge to
    /// judge the strategy on: `net_edge_bps` is the first-share number, this is
    /// the real-position number.
    pub depth_net_edge_bps: Decimal,
}

/// Tunable thresholds for the detector. Defaults are conservative because the
/// Polymarket ~2% winner fee eats most naive "sum < \$1" edges - `min_edge_bps`
/// is the edge required *after* the fee, so it must be comfortably positive.
///
/// Also the persisted per-bot config: it round-trips as the `config` jsonb of a
/// `prediction_bots` row, so `#[serde(default)]` lets older/partial payloads
/// fall back to [`Default`] field-by-field.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct PredictionArbConfig {
    /// Minimum net edge (after fee) required to emit, in bps of \$1.
    pub min_edge_bps: Decimal,
    /// Polymarket winner fee in bps (default 200 = 2%). Subtracted from the
    /// gross edge on every opportunity.
    pub fee_bps: Decimal,
    /// Fixed USD cushion for gas / on-chain settlement, subtracted from the
    /// per-opportunity profit. An opportunity whose profit can't clear this is
    /// dropped.
    pub gas_cushion_usd: Decimal,
    /// Max USD notional to size any single opportunity at.
    pub max_notional_usd: Decimal,
    /// Skip markets thinner than this (Gamma liquidity, USD).
    pub min_liquidity_usd: Decimal,
    /// How many markets to pull from the Gamma catalog per scan.
    pub universe_limit: usize,
    pub enable_binary: bool,
    pub enable_neg_risk: bool,
    /// Also detect the `bid-sum > $1` merge/sell side of a binary market.
    pub include_sell_side: bool,
}

impl Default for PredictionArbConfig {
    fn default() -> Self {
        Self {
            // 2% fee + a real cushion: only surface edges that actually clear.
            min_edge_bps: dec!(50),
            fee_bps: dec!(200),
            gas_cushion_usd: dec!(1),
            max_notional_usd: dec!(500),
            min_liquidity_usd: dec!(1000),
            universe_limit: 300,
            enable_binary: true,
            enable_neg_risk: true,
            include_sell_side: true,
        }
    }
}

impl PredictionArbConfig {
    /// Build from `POLYMARKET_*` env vars, falling back to [`Default`].
    pub fn from_env() -> Self {
        let base = Self::default();
        let dec_env = |key: &str, fallback: Decimal| -> Decimal {
            std::env::var(key)
                .ok()
                .and_then(|v| v.parse::<Decimal>().ok())
                .unwrap_or(fallback)
        };
        let bool_env = |key: &str, fallback: bool| -> bool {
            std::env::var(key)
                .ok()
                .map(|v| matches!(v.trim().to_ascii_lowercase().as_str(), "1" | "true" | "yes"))
                .unwrap_or(fallback)
        };
        Self {
            min_edge_bps: dec_env("POLYMARKET_MIN_EDGE_BPS", base.min_edge_bps),
            fee_bps: dec_env("POLYMARKET_FEE_BPS", base.fee_bps),
            gas_cushion_usd: dec_env("POLYMARKET_GAS_CUSHION_USD", base.gas_cushion_usd),
            max_notional_usd: dec_env("POLYMARKET_MAX_NOTIONAL_USD", base.max_notional_usd),
            min_liquidity_usd: dec_env("POLYMARKET_MIN_LIQUIDITY_USD", base.min_liquidity_usd),
            universe_limit: std::env::var("POLYMARKET_UNIVERSE_LIMIT")
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(base.universe_limit),
            enable_binary: bool_env("POLYMARKET_ENABLE_BINARY", base.enable_binary),
            enable_neg_risk: bool_env("POLYMARKET_ENABLE_NEG_RISK", base.enable_neg_risk),
            include_sell_side: bool_env("POLYMARKET_INCLUDE_SELL_SIDE", base.include_sell_side),
        }
    }
}

/// A user-owned Polymarket prediction-arb bot. Config is the detector's
/// thresholds; `paper` gates whether the runner may execute (paper = detect
/// only). Even a live bot still requires the server-side operator creds +
/// `POLYMARKET_LIVE_ENABLED` before any order is placed - the form can't put a
/// bot into live trading on its own.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PredictionBot {
    pub bot_id: uuid::Uuid,
    pub user_id: String,
    pub name: String,
    pub is_active: bool,
    /// True = detection only (no execution). Default for new bots.
    pub paper: bool,
    pub config: PredictionArbConfig,
    pub created_at_ms: i64,
    pub updated_at_ms: i64,
}

/// Create/update payload from the dashboard form.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PredictionBotRequest {
    /// Present on update; server assigns one on create.
    #[serde(default)]
    pub bot_id: Option<uuid::Uuid>,
    pub name: String,
    #[serde(default = "default_true")]
    pub paper: bool,
    #[serde(default)]
    pub is_active: bool,
    #[serde(default)]
    pub config: PredictionArbConfig,
}

fn default_true() -> bool {
    true
}

/// How long a standing (market, strategy) opportunity has been continuously
/// observed. This is the other half of the honesty picture: a fat edge that
/// vanishes in one scan cannot be filled in practice, so persistence is what
/// separates a real, workable arb from a flicker in a stale book.
#[derive(Debug, Clone, Copy)]
pub struct OppPersistence {
    /// Unix ms the current episode was first observed.
    pub first_seen_ms: i64,
    /// Consecutive scans (this one included) the opportunity has survived.
    pub scans_seen: i32,
}

/// Tracks opportunity episodes across scan cycles so each recorded row knows
/// how long its arb has stood. An opportunity that disappears for a cycle and
/// returns starts a fresh episode - a re-opened arb is a new fill chance, not a
/// continuation of the old one.
#[derive(Debug, Default)]
pub struct PersistenceTracker {
    episodes: HashMap<String, OppPersistence>,
}

impl PersistenceTracker {
    fn key(opp: &PredictionOpportunity) -> String {
        format!("{}:{}", opp.market_id, opp.strategy.as_str())
    }

    /// Register everything seen this cycle, incrementing survivors and starting
    /// episodes for the new ones. Anything not seen this cycle is dropped so a
    /// later reappearance counts as a fresh episode. Returns the persistence to
    /// stamp on each opportunity, in the same order as `opps`.
    pub fn observe(&mut self, opps: &[PredictionOpportunity], now_ms: i64) -> Vec<OppPersistence> {
        let mut next: HashMap<String, OppPersistence> = HashMap::new();
        let mut out = Vec::with_capacity(opps.len());
        for opp in opps {
            let key = Self::key(opp);
            let persistence = match self.episodes.get(&key) {
                Some(prev) => OppPersistence {
                    first_seen_ms: prev.first_seen_ms,
                    scans_seen: prev.scans_seen + 1,
                },
                None => OppPersistence {
                    first_seen_ms: now_ms,
                    scans_seen: 1,
                },
            };
            // A market can legitimately surface two opportunities in one cycle
            // (buy + sell); key includes the strategy so they don't collide.
            next.insert(key, persistence);
            out.push(persistence);
        }
        self.episodes = next;
        out
    }
}

/// Best (price, size) at the top of each side of a book. `None` when that side
/// is empty.
fn best_bid(book: &OrderBookData) -> Option<(Decimal, Decimal)> {
    book.bids.first().copied()
}
fn best_ask(book: &OrderBookData) -> Option<(Decimal, Decimal)> {
    book.asks.first().copied()
}

/// One dollar - the guaranteed redemption value of a full outcome set.
const ONE: Decimal = Decimal::ONE;

/// Basis-point scale (10 000). A local fn rather than a `const` so it doesn't
/// depend on `dec!` being const-evaluable on the pinned rust_decimal version.
fn bps() -> Decimal {
    Decimal::from(10_000u32)
}

/// The pure detection engine. Holds only config; every method is a total
/// function of its inputs, which is why the arb math is exhaustively unit
/// tested below.
#[derive(Debug, Clone)]
pub struct PredictionArbEngine {
    pub config: PredictionArbConfig,
}

impl PredictionArbEngine {
    pub fn new(config: PredictionArbConfig) -> Self {
        Self { config }
    }

    /// Scan a set of markets against their current books and return every
    /// opportunity clearing the configured thresholds.
    pub fn scan(
        &self,
        markets: &[PredictionMarket],
        books: &HashMap<String, OrderBookData>,
    ) -> Vec<PredictionOpportunity> {
        let mut out = Vec::new();

        if self.config.enable_binary {
            for market in markets {
                if market.liquidity_usd < self.config.min_liquidity_usd {
                    continue;
                }
                out.extend(self.scan_binary(market, books));
            }
        }

        if self.config.enable_neg_risk {
            out.extend(self.scan_neg_risk(markets, books));
        }

        out
    }

    /// Binary market: check both the buy (`ask_yes + ask_no < 1`) and, when
    /// enabled, sell (`bid_yes + bid_no > 1`) sides.
    fn scan_binary(
        &self,
        market: &PredictionMarket,
        books: &HashMap<String, OrderBookData>,
    ) -> Vec<PredictionOpportunity> {
        let mut out = Vec::new();
        let (Some(yes), Some(no)) = (market.yes(), market.no()) else {
            return out;
        };
        let (Some(yes_book), Some(no_book)) = (books.get(&yes.token_id), books.get(&no.token_id))
        else {
            return out;
        };

        // Buy side: pay ask(YES)+ask(NO) now, redeem the set for $1 later.
        if let (Some((ya, ys)), Some((na, ns))) = (best_ask(yes_book), best_ask(no_book)) {
            let cost = ya + na;
            let gross_bps = (ONE - cost) * bps();
            // Depth: walk both ask ladders to see the fillable size and honest
            // average edge, not just the touch.
            let depth = crate::prediction_quality::buy_fill_quality(
                &[&yes_book.asks, &no_book.asks],
                self.config.fee_bps,
                self.config.max_notional_usd,
            );
            if let Some(opp) = self.finalize(
                PredictionStrategy::BinaryUnderpriced,
                PredictionSide::Buy,
                &market.condition_id,
                &market.question,
                market.neg_risk,
                vec![
                    leg(yes, PredictionSide::Buy, ya, ys),
                    leg(no, PredictionSide::Buy, na, ns),
                ],
                cost,
                gross_bps,
                ys.min(ns),
                depth,
            ) {
                out.push(opp);
            }
        }

        // Sell side: sell each leg for more than $1 total (or split $1 and
        // sell). Proceeds = bid(YES)+bid(NO); edge = proceeds - $1.
        if self.config.include_sell_side {
            if let (Some((yb, ys)), Some((nb, ns))) = (best_bid(yes_book), best_bid(no_book)) {
                let proceeds = yb + nb;
                let gross_bps = (proceeds - ONE) * bps();
                let depth = crate::prediction_quality::sell_fill_quality(
                    &[&yes_book.bids, &no_book.bids],
                    self.config.fee_bps,
                    self.config.max_notional_usd,
                );
                if let Some(opp) = self.finalize(
                    PredictionStrategy::BinaryOverpriced,
                    PredictionSide::Sell,
                    &market.condition_id,
                    &market.question,
                    market.neg_risk,
                    vec![
                        leg(yes, PredictionSide::Sell, yb, ys),
                        leg(no, PredictionSide::Sell, nb, ns),
                    ],
                    // For sizing/notional, the set's reference value is $1.
                    ONE,
                    gross_bps,
                    ys.min(ns),
                    depth,
                ) {
                    out.push(opp);
                }
            }
        }

        out
    }

    /// Neg-risk basket: group binary markets by their neg-risk id and check
    /// whether buying every outcome's YES costs less than the guaranteed \$1
    /// payout. Groups with fewer than two priced legs are skipped (a single
    /// binary is already covered by [`Self::scan_binary`]).
    fn scan_neg_risk(
        &self,
        markets: &[PredictionMarket],
        books: &HashMap<String, OrderBookData>,
    ) -> Vec<PredictionOpportunity> {
        let mut groups: HashMap<&str, Vec<&PredictionMarket>> = HashMap::new();
        for market in markets {
            if !market.neg_risk {
                continue;
            }
            if let Some(group_id) = market.neg_risk_market_id.as_deref() {
                groups.entry(group_id).or_default().push(market);
            }
        }

        let mut out = Vec::new();
        for (group_id, members) in groups {
            let mut legs = Vec::new();
            let mut ladders: Vec<&[(Decimal, Decimal)]> = Vec::new();
            let mut cost = Decimal::ZERO;
            let mut min_size: Option<Decimal> = None;
            let mut priced = true;
            for market in &members {
                let Some(yes) = market.yes() else {
                    priced = false;
                    break;
                };
                let Some(book) = books.get(&yes.token_id) else {
                    priced = false;
                    break;
                };
                let Some((ask, size)) = best_ask(book) else {
                    priced = false;
                    break;
                };
                cost += ask;
                min_size = Some(min_size.map_or(size, |m: Decimal| m.min(size)));
                legs.push(leg(yes, PredictionSide::Buy, ask, size));
                ladders.push(&book.asks);
            }

            if !priced || legs.len() < 2 {
                continue;
            }
            let sets_cap = min_size.unwrap_or(Decimal::ZERO);
            let gross_bps = (ONE - cost) * bps();
            // Depth across every outcome's ask ladder.
            let depth = crate::prediction_quality::buy_fill_quality(
                &ladders,
                self.config.fee_bps,
                self.config.max_notional_usd,
            );
            let question = format!("Neg-risk basket ({} outcomes)", members.len());
            if let Some(opp) = self.finalize(
                PredictionStrategy::NegRiskBasket,
                PredictionSide::Buy,
                group_id,
                &question,
                true,
                legs,
                cost,
                gross_bps,
                sets_cap,
                depth,
            ) {
                out.push(opp);
            }
        }

        out
    }

    /// Apply the fee, the min-edge gate, notional-based sizing and the gas
    /// cushion. Returns `None` when the opportunity doesn't clear every gate.
    #[allow(clippy::too_many_arguments)]
    fn finalize(
        &self,
        strategy: PredictionStrategy,
        side: PredictionSide,
        market_id: &str,
        question: &str,
        neg_risk: bool,
        legs: Vec<PredictionLeg>,
        cost_per_set: Decimal,
        gross_edge_bps: Decimal,
        size_cap: Decimal,
        depth: crate::prediction_quality::FillQuality,
    ) -> Option<PredictionOpportunity> {
        let net_edge_bps = gross_edge_bps - self.config.fee_bps;
        if net_edge_bps < self.config.min_edge_bps {
            return None;
        }
        if size_cap <= Decimal::ZERO {
            return None;
        }
        // The reference notional per set is the cost basis ($ deployed). For a
        // sell we normalized cost_per_set to $1.
        let per_set = if cost_per_set > Decimal::ZERO {
            cost_per_set
        } else {
            ONE
        };
        // Cap sets so notional stays within budget.
        let notional_cap_sets = self.config.max_notional_usd / per_set;
        let sets = size_cap.min(notional_cap_sets);
        if sets <= Decimal::ZERO {
            return None;
        }
        let notional_usd = per_set * sets;
        let est_profit_usd = (net_edge_bps / bps()) * sets - self.config.gas_cushion_usd;
        if est_profit_usd <= Decimal::ZERO {
            return None;
        }

        Some(PredictionOpportunity {
            strategy,
            side,
            market_id: market_id.to_string(),
            question: question.to_string(),
            neg_risk,
            legs,
            cost_per_set,
            gross_edge_bps,
            net_edge_bps,
            sets,
            notional_usd,
            est_profit_usd,
            depth_sets: depth.sets,
            depth_avg_price: depth.avg_price_per_set,
            depth_net_edge_bps: depth.net_edge_bps,
        })
    }
}

fn leg(
    outcome: &crate::exchanges::polymarket::PredictionOutcome,
    side: PredictionSide,
    price: Decimal,
    size: Decimal,
) -> PredictionLeg {
    PredictionLeg {
        token_id: outcome.token_id.clone(),
        label: outcome.label.clone(),
        side,
        price,
        size,
    }
}

/// Run one scan cycle: discover the market universe, fetch every YES/NO book,
/// and return the opportunities the engine finds. Read-only - no orders.
pub async fn run_scan_cycle(
    exchange: &PolymarketExchange,
    engine: &PredictionArbEngine,
) -> anyhow::Result<Vec<PredictionOpportunity>> {
    let markets = exchange
        .discover_markets(engine.config.universe_limit)
        .await
        .map_err(|e| anyhow::anyhow!("discover_markets failed: {e}"))?;

    // Only fetch books for markets liquid enough to bother with.
    let liquid: Vec<&PredictionMarket> = markets
        .iter()
        .filter(|m| m.liquidity_usd >= engine.config.min_liquidity_usd)
        .collect();

    let token_ids: Vec<String> = liquid
        .iter()
        .flat_map(|m| m.outcomes.iter().map(|o| o.token_id.clone()))
        .collect();

    let books = exchange
        .fetch_books(&token_ids)
        .await
        .map_err(|e| anyhow::anyhow!("fetch_books failed: {e}"))?;

    Ok(engine.scan(&markets, &books))
}

/// Background scanner. Opt-in via `POLYMARKET_SCANNER_ENABLED=true`; runs only
/// on the trading leader so opportunities aren't double-recorded. Persists what
/// it finds to `prediction_opportunities` for the API/dashboard.
///
/// Paper by default. Live auto-execution turns on ONLY when the full operator
/// credential set is present AND `POLYMARKET_LIVE_ENABLED=true` AND
/// `POLYMARKET_AUTO_EXECUTE=true` - see [`maybe_execute`].
pub fn spawn_scanner(pg: PgClient, mut shutdown: watch::Receiver<bool>) {
    if !std::env::var("POLYMARKET_SCANNER_ENABLED")
        .map(|v| matches!(v.trim().to_ascii_lowercase().as_str(), "1" | "true" | "yes"))
        .unwrap_or(false)
    {
        info!("polymarket prediction scanner disabled (POLYMARKET_SCANNER_ENABLED)");
        return;
    }

    let poll_secs = std::env::var("POLYMARKET_SCAN_INTERVAL_SECS")
        .ok()
        .and_then(|v| v.parse::<u64>().ok())
        .unwrap_or(30)
        .max(5);

    // Live auto-execution is a SEPARATE, deliberate opt-in on top of the
    // scanner: it needs the full operator credential set, POLYMARKET_LIVE_ENABLED,
    // AND POLYMARKET_AUTO_EXECUTE=true. Absent any of those, the scanner stays
    // strictly paper (records opportunities, places no orders).
    let auto_execute = std::env::var("POLYMARKET_AUTO_EXECUTE")
        .map(|v| matches!(v.trim().to_ascii_lowercase().as_str(), "1" | "true" | "yes"))
        .unwrap_or(false);
    let live_cfg = crate::exchanges::polymarket_exec::PolymarketLiveConfig::from_env()
        .filter(|c| c.live_enabled && auto_execute);
    // Don't re-fire a still-standing opportunity every cycle: a (market,strategy)
    // executed once is on cooldown for this long.
    let exec_cooldown = Duration::from_secs(
        std::env::var("POLYMARKET_EXEC_COOLDOWN_SECS")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(600),
    );

    tokio::spawn(async move {
        let exchange = PolymarketExchange::new();
        let engine = PredictionArbEngine::new(PredictionArbConfig::from_env());
        let live = live_cfg;
        let mut last_exec: HashMap<String, Instant> = HashMap::new();
        let mut persistence = PersistenceTracker::default();
        info!(
            poll_secs,
            min_edge_bps = %engine.config.min_edge_bps,
            auto_execute = live.is_some(),
            "polymarket prediction scanner started{}",
            if live.is_some() { " (LIVE auto-execute ON)" } else { " (paper - no orders placed)" }
        );
        let mut interval = tokio::time::interval(Duration::from_secs(poll_secs));
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            tokio::select! {
                _ = interval.tick() => {}
                changed = shutdown.changed() => {
                    if changed.is_err() || *shutdown.borrow() {
                        info!("polymarket prediction scanner shutting down");
                        return;
                    }
                    continue;
                }
            }

            match run_scan_cycle(&exchange, &engine).await {
                Ok(opps) => {
                    if !opps.is_empty() {
                        info!(
                            count = opps.len(),
                            "polymarket: recording arb opportunities"
                        );
                    }
                    let now = chrono::Utc::now().timestamp_millis();
                    let seen = persistence.observe(&opps, now);
                    for (opp, seen) in opps.iter().zip(&seen) {
                        if let Err(error) = pg
                            .record_prediction_opportunity(opp, None, None, Some(seen))
                            .await
                        {
                            warn!(?error, "failed to record prediction opportunity");
                        }
                    }
                    if let Some(cfg) = &live {
                        maybe_execute(&exchange, cfg, &opps, &mut last_exec, exec_cooldown).await;
                    }
                }
                Err(error) => warn!(?error, "polymarket scan cycle failed"),
            }
        }
    });
}

/// Execute freshly-detected opportunities live, at most once per
/// (market,strategy) within `cooldown` so a standing arb isn't re-fired each
/// cycle. Best-effort: an execution error is logged and the cooldown is NOT
/// set, so a transient failure can retry next cycle.
async fn maybe_execute(
    exchange: &PolymarketExchange,
    cfg: &crate::exchanges::polymarket_exec::PolymarketLiveConfig,
    opps: &[PredictionOpportunity],
    last_exec: &mut HashMap<String, Instant>,
    cooldown: Duration,
) {
    for opp in opps {
        let key = format!("{}:{}", opp.market_id, opp.strategy.as_str());
        if last_exec.get(&key).is_some_and(|t| t.elapsed() < cooldown) {
            continue;
        }
        match crate::exchanges::polymarket_exec::execute(exchange, cfg, opp).await {
            Ok(report) => {
                last_exec.insert(key, Instant::now());
                info!(
                    market = %opp.market_id,
                    strategy = opp.strategy.as_str(),
                    steps = report.steps.len(),
                    "polymarket: executed live arb"
                );
            }
            Err(error) => {
                warn!(?error, market = %opp.market_id, "polymarket live execution failed")
            }
        }
    }
}

/// Per-user prediction-bot runner. Every cycle it loads all *active* bots,
/// fetches the market universe + books **once**, then runs each bot's own
/// engine over that snapshot and records opportunities scoped to the bot.
///
/// Paper bots record only. A non-paper bot additionally executes - but ONLY if
/// the server-side operator creds + `POLYMARKET_LIVE_ENABLED` are present; if
/// they aren't, a live bot silently degrades to paper (logged once per cycle).
/// Runs on the leader; opt-in via `POLYMARKET_BOTS_ENABLED=true`.
pub fn spawn_bot_manager(pg: PgClient, mut shutdown: watch::Receiver<bool>) {
    if !std::env::var("POLYMARKET_BOTS_ENABLED")
        .map(|v| matches!(v.trim().to_ascii_lowercase().as_str(), "1" | "true" | "yes"))
        .unwrap_or(false)
    {
        info!("polymarket per-bot manager disabled (POLYMARKET_BOTS_ENABLED)");
        return;
    }
    let poll_secs = std::env::var("POLYMARKET_BOT_SCAN_INTERVAL_SECS")
        .ok()
        .and_then(|v| v.parse::<u64>().ok())
        .unwrap_or(30)
        .max(5);
    let exec_cooldown = Duration::from_secs(
        std::env::var("POLYMARKET_EXEC_COOLDOWN_SECS")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(600),
    );

    tokio::spawn(async move {
        let exchange = PolymarketExchange::new();
        let mut last_exec: HashMap<String, Instant> = HashMap::new();
        info!(poll_secs, "polymarket per-bot manager started");
        let mut interval = tokio::time::interval(Duration::from_secs(poll_secs));
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            tokio::select! {
                _ = interval.tick() => {}
                changed = shutdown.changed() => {
                    if changed.is_err() || *shutdown.borrow() {
                        info!("polymarket per-bot manager shutting down");
                        return;
                    }
                    continue;
                }
            }

            let bots = match pg.active_prediction_bots().await {
                Ok(bots) => bots,
                Err(error) => {
                    warn!(?error, "failed to load active prediction bots");
                    continue;
                }
            };
            if bots.is_empty() {
                continue;
            }
            // One shared universe snapshot for every bot this cycle. Discover as
            // broadly as the greediest bot asks for; fetch books for every token.
            let universe_limit = bots
                .iter()
                .map(|b| b.config.universe_limit)
                .max()
                .unwrap_or(300);
            let markets = match exchange.discover_markets(universe_limit).await {
                Ok(markets) => markets,
                Err(error) => {
                    warn!(?error, "polymarket bot manager: discover failed");
                    continue;
                }
            };
            let token_ids: Vec<String> = markets
                .iter()
                .flat_map(|m| m.outcomes.iter().map(|o| o.token_id.clone()))
                .collect();
            let books = match exchange.fetch_books(&token_ids).await {
                Ok(books) => books,
                Err(error) => {
                    warn!(?error, "polymarket bot manager: fetch_books failed");
                    continue;
                }
            };

            for bot in &bots {
                let engine = PredictionArbEngine::new(bot.config.clone());
                let opps = engine.scan(&markets, &books);
                for opp in &opps {
                    // Per-bot rows don't carry persistence - the market-wide
                    // scanner feed (bot_id NULL) is the one the edge summary
                    // measures, and tracking episodes per bot as well would
                    // duplicate that for no added signal.
                    if let Err(error) = pg
                        .record_prediction_opportunity(
                            opp,
                            Some(bot.bot_id),
                            Some(&bot.user_id),
                            None,
                        )
                        .await
                    {
                        warn!(?error, bot = %bot.bot_id, "failed to record bot opportunity");
                    }
                }
                if !bot.paper {
                    // Resolve THIS user's own authority - never the house wallet
                    // and never another user's. A user who hasn't completed the
                    // non-custodial delegation stays paper (logged inside).
                    match crate::polymarket_authority::live_config_for(&bot.user_id, &pg).await {
                        Some(cfg) => {
                            // Dedup keyed by bot so two bots on the same market
                            // don't share a cooldown.
                            let scoped: Vec<PredictionOpportunity> = opps.clone();
                            execute_for_bot(
                                &exchange,
                                &cfg,
                                bot,
                                &scoped,
                                &mut last_exec,
                                exec_cooldown,
                            )
                            .await;
                        }
                        None => warn!(
                            bot = %bot.bot_id,
                            "bot is live but no per-user delegation / live authority - staying paper"
                        ),
                    }
                }
            }
        }
    });
}

/// Live-execute a single bot's opportunities, cooldown-deduped per
/// (bot, market, strategy).
async fn execute_for_bot(
    exchange: &PolymarketExchange,
    cfg: &crate::exchanges::polymarket_exec::PolymarketLiveConfig,
    bot: &PredictionBot,
    opps: &[PredictionOpportunity],
    last_exec: &mut HashMap<String, Instant>,
    cooldown: Duration,
) {
    for opp in opps {
        let key = format!("{}:{}:{}", bot.bot_id, opp.market_id, opp.strategy.as_str());
        if last_exec.get(&key).is_some_and(|t| t.elapsed() < cooldown) {
            continue;
        }
        match crate::exchanges::polymarket_exec::execute(exchange, cfg, opp).await {
            Ok(report) => {
                last_exec.insert(key, Instant::now());
                info!(bot = %bot.bot_id, market = %opp.market_id, steps = report.steps.len(),
                    "polymarket bot: executed live arb");
            }
            Err(error) => {
                warn!(?error, bot = %bot.bot_id, market = %opp.market_id, "polymarket bot execution failed")
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::exchanges::polymarket::{PredictionMarket, PredictionOutcome};

    fn book(bids: &[(f64, f64)], asks: &[(f64, f64)]) -> OrderBookData {
        let conv = |levels: &[(f64, f64)]| {
            levels
                .iter()
                .map(|(p, s)| {
                    (
                        Decimal::try_from(*p).unwrap(),
                        Decimal::try_from(*s).unwrap(),
                    )
                })
                .collect()
        };
        OrderBookData {
            symbol: "m".into(),
            bids: conv(bids),
            asks: conv(asks),
        }
    }

    fn binary_market(id: &str, yes: &str, no: &str, liq: f64) -> PredictionMarket {
        PredictionMarket {
            condition_id: id.into(),
            question: "Q?".into(),
            neg_risk: false,
            neg_risk_market_id: None,
            liquidity_usd: Decimal::try_from(liq).unwrap(),
            outcomes: vec![
                PredictionOutcome {
                    token_id: yes.into(),
                    label: "Yes".into(),
                },
                PredictionOutcome {
                    token_id: no.into(),
                    label: "No".into(),
                },
            ],
        }
    }

    fn engine() -> PredictionArbEngine {
        PredictionArbEngine::new(PredictionArbConfig {
            min_edge_bps: dec!(50),
            fee_bps: dec!(200),
            gas_cushion_usd: dec!(0),
            max_notional_usd: dec!(100000),
            min_liquidity_usd: dec!(1000),
            universe_limit: 300,
            enable_binary: true,
            enable_neg_risk: true,
            include_sell_side: true,
        })
    }

    #[test]
    fn binary_underpriced_fires_when_sum_clears_fee_and_edge() {
        // ask sum 0.94 -> gross 600 bps - 200 fee = 400 net >= 50 min.
        let m = binary_market("c1", "yes1", "no1", 5000.0);
        let mut books = HashMap::new();
        books.insert("yes1".into(), book(&[(0.44, 100.0)], &[(0.46, 100.0)]));
        books.insert("no1".into(), book(&[(0.46, 100.0)], &[(0.48, 80.0)]));
        let opps = engine().scan(&[m], &books);
        let buy: Vec<_> = opps
            .iter()
            .filter(|o| o.strategy == PredictionStrategy::BinaryUnderpriced)
            .collect();
        assert_eq!(buy.len(), 1);
        let o = buy[0];
        assert_eq!(o.cost_per_set, dec!(0.94));
        assert_eq!(o.gross_edge_bps, dec!(600));
        assert_eq!(o.net_edge_bps, dec!(400));
        // sets capped by the thinner ask (NO @ 80).
        assert_eq!(o.sets, dec!(80));
    }

    #[test]
    fn fee_eats_a_marginal_edge_no_false_positive() {
        // ask sum 0.985 -> gross 150 bps - 200 fee = -50 net < 50 min -> skip.
        let m = binary_market("c1", "yes1", "no1", 5000.0);
        let mut books = HashMap::new();
        books.insert("yes1".into(), book(&[(0.49, 100.0)], &[(0.49, 100.0)]));
        books.insert("no1".into(), book(&[(0.49, 100.0)], &[(0.495, 100.0)]));
        let opps = engine().scan(&[m], &books);
        assert!(
            !opps
                .iter()
                .any(|o| o.strategy == PredictionStrategy::BinaryUnderpriced),
            "a sub-fee edge must not be reported"
        );
    }

    #[test]
    fn no_fire_when_sum_at_or_above_one() {
        let m = binary_market("c1", "yes1", "no1", 5000.0);
        let mut books = HashMap::new();
        books.insert("yes1".into(), book(&[(0.5, 100.0)], &[(0.51, 100.0)]));
        books.insert("no1".into(), book(&[(0.5, 100.0)], &[(0.52, 100.0)]));
        let opps = engine().scan(&[m], &books);
        assert!(
            !opps
                .iter()
                .any(|o| o.strategy == PredictionStrategy::BinaryUnderpriced)
        );
    }

    #[test]
    fn binary_overpriced_sell_side_fires_when_bids_exceed_one() {
        // bid sum 1.06 -> gross 600 bps - 200 fee = 400 net.
        let m = binary_market("c1", "yes1", "no1", 5000.0);
        let mut books = HashMap::new();
        books.insert("yes1".into(), book(&[(0.53, 50.0)], &[(0.55, 100.0)]));
        books.insert("no1".into(), book(&[(0.53, 70.0)], &[(0.55, 100.0)]));
        let opps = engine().scan(&[m], &books);
        let sell: Vec<_> = opps
            .iter()
            .filter(|o| o.strategy == PredictionStrategy::BinaryOverpriced)
            .collect();
        assert_eq!(sell.len(), 1);
        assert_eq!(sell[0].side, PredictionSide::Sell);
        assert_eq!(sell[0].sets, dec!(50));
    }

    #[test]
    fn thin_liquidity_market_is_skipped() {
        let m = binary_market("c1", "yes1", "no1", 10.0); // below 1000 min
        let mut books = HashMap::new();
        books.insert("yes1".into(), book(&[(0.44, 100.0)], &[(0.44, 100.0)]));
        books.insert("no1".into(), book(&[(0.46, 100.0)], &[(0.46, 100.0)]));
        assert!(engine().scan(&[m], &books).is_empty());
    }

    #[test]
    fn neg_risk_basket_fires_when_group_sum_below_one() {
        // Three candidates, YES asks 0.30 + 0.30 + 0.34 = 0.94 -> gross 600 bps.
        let mk = |id: &str, yes: &str| {
            let mut m = binary_market(id, yes, &format!("{yes}_no"), 5000.0);
            m.neg_risk = true;
            m.neg_risk_market_id = Some("evt".into());
            m
        };
        let markets = vec![mk("a", "ya"), mk("b", "yb"), mk("c", "yc")];
        let mut books = HashMap::new();
        books.insert("ya".into(), book(&[(0.29, 100.0)], &[(0.30, 40.0)]));
        books.insert("yb".into(), book(&[(0.29, 100.0)], &[(0.30, 60.0)]));
        books.insert("yc".into(), book(&[(0.33, 100.0)], &[(0.34, 50.0)]));
        let opps = engine().scan(&markets, &books);
        let basket: Vec<_> = opps
            .iter()
            .filter(|o| o.strategy == PredictionStrategy::NegRiskBasket)
            .collect();
        assert_eq!(basket.len(), 1);
        let o = basket[0];
        assert_eq!(o.legs.len(), 3);
        assert_eq!(o.cost_per_set, dec!(0.94));
        assert_eq!(o.net_edge_bps, dec!(400));
        // capped by thinnest leg (ya @ 40).
        assert_eq!(o.sets, dec!(40));
    }

    #[test]
    fn neg_risk_one_leg_falling_opens_the_arb() {
        // Sum starts at 1.02 (no arb); one leg falls to 0.28 -> sum 0.98 -> arb.
        let mk = |id: &str, yes: &str| {
            let mut m = binary_market(id, yes, &format!("{yes}_no"), 5000.0);
            m.neg_risk = true;
            m.neg_risk_market_id = Some("evt".into());
            m
        };
        let markets = vec![mk("a", "ya"), mk("b", "yb")];
        // Before: 0.52 + 0.50 = 1.02 -> no basket arb.
        let mut before = HashMap::new();
        before.insert("ya".into(), book(&[(0.51, 100.0)], &[(0.52, 100.0)]));
        before.insert("yb".into(), book(&[(0.49, 100.0)], &[(0.50, 100.0)]));
        assert!(
            !engine()
                .scan(&markets, &before)
                .iter()
                .any(|o| o.strategy == PredictionStrategy::NegRiskBasket)
        );
        // After: leg A falls to 0.48 -> 0.48 + 0.50 = 0.98 -> gross 200 bps.
        let mut after = HashMap::new();
        after.insert("ya".into(), book(&[(0.47, 100.0)], &[(0.48, 100.0)]));
        after.insert("yb".into(), book(&[(0.49, 100.0)], &[(0.50, 100.0)]));
        // gross 200 - 200 fee = 0 net < 50 min -> still no arb (fee-honest).
        assert!(
            !engine()
                .scan(&markets, &after)
                .iter()
                .any(|o| o.strategy == PredictionStrategy::NegRiskBasket)
        );
        // Fall further to 0.44 -> 0.94 sum -> gross 600 - 200 = 400 net -> arb.
        let mut deep = HashMap::new();
        deep.insert("ya".into(), book(&[(0.43, 100.0)], &[(0.44, 100.0)]));
        deep.insert("yb".into(), book(&[(0.49, 100.0)], &[(0.50, 100.0)]));
        assert!(
            deep_arb(&markets, &deep),
            "a deep enough fall must open the basket arb"
        );
    }

    fn deep_arb(markets: &[PredictionMarket], books: &HashMap<String, OrderBookData>) -> bool {
        engine()
            .scan(markets, books)
            .iter()
            .any(|o| o.strategy == PredictionStrategy::NegRiskBasket)
    }

    #[test]
    fn gas_cushion_drops_a_tiny_profit() {
        let eng = PredictionArbEngine::new(PredictionArbConfig {
            gas_cushion_usd: dec!(100), // absurdly high -> nukes the profit
            ..engine().config
        });
        let m = binary_market("c1", "yes1", "no1", 5000.0);
        let mut books = HashMap::new();
        // small size so profit is tiny relative to the cushion.
        books.insert("yes1".into(), book(&[(0.44, 1.0)], &[(0.46, 1.0)]));
        books.insert("no1".into(), book(&[(0.46, 1.0)], &[(0.48, 1.0)]));
        assert!(eng.scan(&[m], &books).is_empty());
    }

    #[test]
    fn missing_book_is_skipped_not_paniced() {
        let m = binary_market("c1", "yes1", "no1", 5000.0);
        let mut books = HashMap::new();
        // Only the YES book present.
        books.insert("yes1".into(), book(&[(0.44, 100.0)], &[(0.46, 100.0)]));
        assert!(engine().scan(&[m], &books).is_empty());
    }

    #[test]
    fn depth_edge_is_honest_when_the_touch_is_thin() {
        // Touch is a fat 0.90 set (500 bps net) but only 3 shares deep; the
        // book then jumps to 1.06. The touch fields stay optimistic while the
        // depth fields tell the truth: you can fill 3 sets, and the average
        // edge past that collapses.
        let m = binary_market("c1", "yes1", "no1", 5000.0);
        let mut books = HashMap::new();
        books.insert(
            "yes1".into(),
            book(&[(0.44, 100.0)], &[(0.45, 3.0), (0.53, 500.0)]),
        );
        books.insert(
            "no1".into(),
            book(&[(0.44, 100.0)], &[(0.45, 3.0), (0.53, 500.0)]),
        );
        let opps = engine().scan(&[m], &books);
        let o = opps
            .iter()
            .find(|o| o.strategy == PredictionStrategy::BinaryUnderpriced)
            .expect("fires on the touch");
        // Touch: 0.90 set -> gross 1000, net 800 after the 200 fee. The touch
        // `sets` is the optimistic 3-share cap.
        assert_eq!(o.cost_per_set, dec!(0.90));
        assert_eq!(o.net_edge_bps, dec!(800));
        // Depth: only 3 sets clear $1 (the 1.06 level is skipped). Here the 3
        // fillable sets are all at the touch, so the edge matches - but the
        // *size* is the honest 3, not the "100" the touch level implied.
        assert_eq!(o.depth_sets, dec!(3));
        assert_eq!(o.depth_avg_price, dec!(0.90));
        assert_eq!(o.depth_net_edge_bps, dec!(800));
    }

    #[test]
    fn depth_average_worsens_as_you_size_in() {
        // A deeper, gently-worsening book: the touch says one thing, the
        // depth-weighted average says the real, smaller number.
        let m = binary_market("c1", "yes1", "no1", 5000.0);
        let mut books = HashMap::new();
        // 10 sets at 0.90, then 40 at 0.98 (still profitable), then a wall.
        books.insert(
            "yes1".into(),
            book(
                &[(0.4, 100.0)],
                &[(0.45, 10.0), (0.49, 40.0), (0.60, 999.0)],
            ),
        );
        books.insert(
            "no1".into(),
            book(
                &[(0.4, 100.0)],
                &[(0.45, 10.0), (0.49, 40.0), (0.60, 999.0)],
            ),
        );
        let o = engine()
            .scan(&[m], &books)
            .into_iter()
            .find(|o| o.strategy == PredictionStrategy::BinaryUnderpriced)
            .expect("fires");
        assert_eq!(o.depth_sets, dec!(50), "fills both profitable tiers");
        // avg (10*0.90 + 40*0.98)/50 = 0.964 -> gross 360, net 160 after the fee.
        assert_eq!(o.depth_avg_price, dec!(0.964));
        assert_eq!(o.depth_net_edge_bps, dec!(160));
        // Touch net is 800 (0.90 set); the honest depth edge is a fifth of it.
        assert_eq!(o.net_edge_bps, dec!(800));
        assert!(
            o.depth_net_edge_bps < o.net_edge_bps,
            "depth edge must be no rosier than the touch"
        );
    }

    fn opp_for(market_id: &str) -> PredictionOpportunity {
        let m = binary_market(market_id, "yes1", "no1", 5000.0);
        let mut books = HashMap::new();
        books.insert("yes1".into(), book(&[(0.44, 100.0)], &[(0.46, 100.0)]));
        books.insert("no1".into(), book(&[(0.46, 100.0)], &[(0.48, 100.0)]));
        engine()
            .scan(&[m], &books)
            .into_iter()
            .find(|o| o.strategy == PredictionStrategy::BinaryUnderpriced)
            .expect("fires")
    }

    #[test]
    fn persistence_counts_consecutive_scans_and_resets_on_a_gap() {
        let mut tracker = PersistenceTracker::default();
        let a = opp_for("mkt-a");

        // Three consecutive scans of the same arb -> episode grows 1, 2, 3.
        assert_eq!(tracker.observe(&[a.clone()], 1_000)[0].scans_seen, 1);
        let second = tracker.observe(&[a.clone()], 2_000)[0];
        assert_eq!(second.scans_seen, 2);
        assert_eq!(second.first_seen_ms, 1_000, "episode keeps its origin");
        assert_eq!(tracker.observe(&[a.clone()], 3_000)[0].scans_seen, 3);

        // A scan where it's absent ends the episode...
        tracker.observe(&[], 4_000);
        // ...so its return is a fresh episode, not scan #4.
        let reborn = tracker.observe(&[a.clone()], 5_000)[0];
        assert_eq!(reborn.scans_seen, 1);
        assert_eq!(reborn.first_seen_ms, 5_000);
    }

    #[test]
    fn persistence_tracks_two_markets_independently() {
        let mut tracker = PersistenceTracker::default();
        let a = opp_for("mkt-a");
        let b = opp_for("mkt-b");
        tracker.observe(&[a.clone()], 1_000);
        tracker.observe(&[a.clone()], 2_000);
        // b is new this cycle; a is on its third - they don't share a counter.
        let out = tracker.observe(&[a.clone(), b.clone()], 3_000);
        assert_eq!(out[0].scans_seen, 3);
        assert_eq!(out[1].scans_seen, 1);
    }
}
