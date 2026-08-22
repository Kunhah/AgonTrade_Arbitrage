//! Cross-venue **perp-to-perp spread convergence**: model, scoring, and signal
//! detection.
//!
//! The trade: the same perpetual contract trades at different prices on two
//! venues. Go **long the cheap venue and short the rich one** in equal
//! notional, hold the delta-neutral pair while the gap closes, then unwind both
//! legs. Net price exposure ~ 0, so the direction the asset takes is
//! irrelevant; what you are betting on is that the two venues' quotes come back
//! together.
//!
//! # Why this is a separate strategy and not "arbitrage"
//!
//! The aggregator deliberately refuses to pair a derivative leg into an instant
//! cross-venue arb (see [`crate::venue::Venue::is_derivative`]): a "buy" on a
//! perp opens a position rather than acquiring the asset, so the gap is not
//! capturable-now edge and booking it as a completed round trip mints P&L that
//! was never realized. This module is the honest version of that same gap - it
//! treats the spread as something you *hold until it converges*, on the same
//! footing as [`crate::carry`], rather than something you bank instantly.
//!
//! # The part the scanner screenshots leave out
//!
//! A raw cross-venue perp spread is mostly **not** a dislocation. Two venues
//! routinely quote the same contract at a persistent offset - different funding
//! regimes, different dominant flow, a listing one venue got weeks earlier.
//! That offset does not converge; it *is* where the pair lives. Scoring the raw
//! spread as edge is the derivatives version of the mistake the outlier gate
//! already polices on spot, and it is why a table full of "7% spreads" mostly
//! is not tradeable.
//!
//! So the scorer measures each pair against **its own baseline**: a slow EWMA
//! of the venues' mid-to-mid offset. Capturable edge is the *deviation from
//! that baseline*, because the position exits when the pair returns to normal,
//! not when the spread hits zero. A pair whose baseline is not yet warm is
//! rejected rather than guessed at.
//!
//! # What the trade actually pays
//!
//! ```text
//! net = |deviation from baseline|          gross, mid-to-mid
//!       - round-trip taker fees            4 fills: open + close, both legs
//!       - each venue's own bid/ask         crossed once entering, once exiting
//!       - slippage cushion
//!       + net funding carried              short leg collects, long leg pays
//! ```
//!
//! Funding is signed and can dominate: an 8h print on a second-tier alt perp is
//! routinely larger than the spread being traded, so a leg with no funding
//! reading is rejected instead of assumed flat.
//!
//! This module is the **scoring + signal** layer only. It opens no positions
//! and places no orders - it reads live quotes plus the funding cache and emits
//! scored [`PerpSpreadOpportunity`] values, the same way [`crate::carry`]
//! started before its position manager existed.

use crate::domain::{ExchangeId, Symbol};
use crate::funding::FundingCache;
use crate::venue::Venue;
use rust_decimal::Decimal;
use rust_decimal::prelude::ToPrimitive;
use rust_decimal_macros::dec;
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::time::{MissedTickBehavior, interval};
use tracing::{debug, info};

const BPS: Decimal = dec!(10000);
/// Stand-in local spread for a leg with no usable mid (100% of price). Wide
/// enough that every gate rejects it, small enough to stay in arithmetic range.
const UNQUOTED_SPREAD_BPS: Decimal = dec!(1000000);

/// Tunables for the perp-spread scorer. Defaults are deliberately strict: this
/// strategy's failure mode is trading a persistent offset as though it were a
/// dislocation, and every gate here exists to refuse one.
#[derive(Debug, Clone)]
pub struct PerpSpreadConfig {
    /// Minimum *net* edge (bps) a candidate must clear after fees, both
    /// venues' spreads, the slippage cushion, and funding carry.
    pub min_net_edge_bps: Decimal,
    /// Hold horizon used to price funding carry. One 8h funding interval is
    /// the natural unit: a convergence that needs longer than that is paying
    /// (or collecting) a settlement it must be scored for.
    pub assumed_hold_hours: Decimal,
    /// Reject a pair whose *baseline* offset exceeds this. A large persistent
    /// gap means the two contracts aren't really the same market (different
    /// settlement, a stale listing, or one venue's book is ornamental), so
    /// deviations around it aren't convergence bets.
    pub max_baseline_bps: Decimal,
    /// Reject a leg whose own bid/ask is wider than this - the "edge" would
    /// just be that venue's spread, which the position pays twice.
    pub max_local_spread_bps: Decimal,
    /// Quotes older than this are refused rather than scored. A convergence
    /// hold is not a latency race, but a stale quote still misprices entry.
    pub max_quote_age: Duration,
    /// Minimum top-of-book notional (USD) required on *both* legs. Depth below
    /// this means the displayed price isn't the price the position gets.
    pub min_top_notional_usd: Decimal,
    /// Notional (USD) per side of a candidate position.
    pub per_position_notional_usd: Decimal,
    /// Extra bps subtracted for the fill quality the top of book won't deliver
    /// across four legs.
    pub slippage_cushion_bps: Decimal,
    /// Observations a pair's baseline needs before its deviations are trusted.
    pub baseline_warmup_samples: usize,
    /// Half-life of the baseline EWMA. Long on purpose: a fast baseline chases
    /// the dislocation and erases the very deviation being measured.
    pub baseline_half_life: Duration,
    /// Refuse a candidate when either leg has no funding reading. The position
    /// is held across at least one settlement by construction, and unknown
    /// funding on an alt perp can exceed the whole spread.
    pub require_funding_data: bool,
}

impl Default for PerpSpreadConfig {
    fn default() -> Self {
        Self {
            min_net_edge_bps: dec!(15),
            assumed_hold_hours: dec!(8),
            max_baseline_bps: dec!(150),
            max_local_spread_bps: dec!(20),
            max_quote_age: Duration::from_secs(5),
            min_top_notional_usd: dec!(200),
            per_position_notional_usd: dec!(100),
            slippage_cushion_bps: dec!(5),
            baseline_warmup_samples: 30,
            baseline_half_life: Duration::from_secs(3_600),
            require_funding_data: true,
        }
    }
}

impl PerpSpreadConfig {
    /// Operator overrides for the scanner's gates. Every knob keeps its
    /// [`Default`] value unless its variable is set, so an unconfigured
    /// deployment runs the strict defaults.
    pub fn from_env() -> Self {
        let base = Self::default();
        Self {
            min_net_edge_bps: decimal_env("ARB_PERP_SPREAD_MIN_NET_BPS", base.min_net_edge_bps),
            assumed_hold_hours: decimal_env("ARB_PERP_SPREAD_HOLD_HOURS", base.assumed_hold_hours),
            max_baseline_bps: decimal_env(
                "ARB_PERP_SPREAD_MAX_BASELINE_BPS",
                base.max_baseline_bps,
            ),
            max_local_spread_bps: decimal_env(
                "ARB_PERP_SPREAD_MAX_LOCAL_SPREAD_BPS",
                base.max_local_spread_bps,
            ),
            max_quote_age: Duration::from_millis(u64_env(
                "ARB_PERP_SPREAD_MAX_QUOTE_AGE_MS",
                base.max_quote_age.as_millis() as u64,
            )),
            min_top_notional_usd: decimal_env(
                "ARB_PERP_SPREAD_MIN_TOP_NOTIONAL_USD",
                base.min_top_notional_usd,
            ),
            per_position_notional_usd: decimal_env(
                "ARB_PERP_SPREAD_NOTIONAL_USD",
                base.per_position_notional_usd,
            ),
            slippage_cushion_bps: decimal_env(
                "ARB_PERP_SPREAD_SLIPPAGE_BPS",
                base.slippage_cushion_bps,
            ),
            baseline_warmup_samples: u64_env(
                "ARB_PERP_SPREAD_WARMUP_SAMPLES",
                base.baseline_warmup_samples as u64,
            ) as usize,
            baseline_half_life: Duration::from_secs(u64_env(
                "ARB_PERP_SPREAD_BASELINE_HALF_LIFE_SECS",
                base.baseline_half_life.as_secs(),
            )),
            require_funding_data: bool_env(
                "ARB_PERP_SPREAD_REQUIRE_FUNDING",
                base.require_funding_data,
            ),
        }
    }
}

fn decimal_env(key: &str, fallback: Decimal) -> Decimal {
    std::env::var(key)
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(fallback)
}

fn u64_env(key: &str, fallback: u64) -> u64 {
    std::env::var(key)
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(fallback)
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

/// A scored convergence candidate: long `long_venue`, short `short_venue`, hold
/// until the pair returns to its baseline offset. Every economic term is
/// surfaced so an operator can see exactly which one killed a route.
#[derive(Debug, Clone)]
pub struct PerpSpreadOpportunity {
    pub symbol: Symbol,
    /// Venue for the long leg (the one quoting unusually cheap).
    pub long_venue: ExchangeId,
    /// Venue for the short leg (the one quoting unusually rich).
    pub short_venue: ExchangeId,
    /// Executable prices: the long leg pays this ask, the short leg hits this
    /// bid.
    pub long_ask: Decimal,
    pub short_bid: Decimal,
    /// The gap a scanner table would display: `(short_bid - long_ask) / mid`.
    /// Shown for comparison only - it is *not* the capturable amount, because
    /// most of it is usually this pair's persistent offset.
    pub entry_spread_bps: Decimal,
    /// This pair's normal mid-to-mid offset, signed in the direction of the
    /// trade (positive = short venue normally trades above the long venue).
    pub baseline_spread_bps: Decimal,
    /// How far today's offset sits beyond the baseline. This is the gross
    /// amount that can actually converge.
    pub deviation_bps: Decimal,
    /// Four taker fills: open and close, both legs.
    pub roundtrip_fee_bps: Decimal,
    /// Each venue's own bid/ask, crossed once on entry and once on exit.
    pub long_local_spread_bps: Decimal,
    pub short_local_spread_bps: Decimal,
    /// Net funding over the assumed hold. Positive = the short leg collects
    /// more than the long leg pays.
    pub funding_carry_bps: Decimal,
    /// True when both legs reported a funding rate.
    pub funding_observed: bool,
    /// `deviation - fees - both local spreads - cushion + funding carry`.
    pub net_edge_bps: Decimal,
    pub notional_usd: Decimal,
    /// Baseline samples behind this pair, so a thinly-observed route is
    /// visibly thin.
    pub observations: usize,
    pub recommended: bool,
    /// Why it isn't recommended (`None` when it is).
    pub reject_reason: Option<String>,
}

/// One pair's rolling mid-to-mid offset. Keyed by `(symbol, venue_low,
/// venue_high)` with the venues in lexical order so the sign of the stored
/// offset is stable no matter which way a given tick is scored.
#[derive(Debug, Clone)]
struct Baseline {
    /// EWMA of `(mid_high - mid_low) / mid_avg` in bps, where `low`/`high`
    /// refer to the lexical ordering of the venue ids, not to price.
    ewma_bps: Decimal,
    samples: usize,
    updated_at: Instant,
}

/// Per-pair baseline store, shared between the detector task and any caller
/// scoring on demand. Cloning shares the same map.
#[derive(Clone, Default)]
pub struct SpreadBaselines {
    inner: Arc<Mutex<HashMap<(Symbol, ExchangeId, ExchangeId), Baseline>>>,
}

impl SpreadBaselines {
    pub fn new() -> Self {
        Self::default()
    }

    /// Fold one observation into a pair's baseline and return the state *after*
    /// the update. `offset_bps` must already be expressed in the canonical
    /// (lexically-ordered) venue direction.
    fn observe(
        &self,
        key: (Symbol, ExchangeId, ExchangeId),
        offset_bps: Decimal,
        half_life: Duration,
        now: Instant,
    ) -> (Decimal, usize) {
        let Ok(mut map) = self.inner.lock() else {
            // A poisoned lock must not take the scanner down; the caller sees
            // a cold baseline and the candidate is rejected as un-warm.
            return (offset_bps, 0);
        };
        let entry = map.entry(key).or_insert(Baseline {
            ewma_bps: offset_bps,
            samples: 0,
            updated_at: now,
        });
        // Time-based smoothing rather than per-sample: the scan cadence is a
        // deployment detail and must not change how much history the baseline
        // remembers.
        let alpha = ewma_alpha(now.saturating_duration_since(entry.updated_at), half_life);
        entry.ewma_bps += alpha * (offset_bps - entry.ewma_bps);
        entry.samples += 1;
        entry.updated_at = now;
        (entry.ewma_bps, entry.samples)
    }

    /// Fold one observation into a pair's baseline as of now, returning the
    /// updated `(baseline_bps, samples)`. The entry point for callers outside
    /// this module - the standalone screener sweeps venues itself and needs the
    /// same baselines the detector maintains.
    pub fn observe_offset(
        &self,
        key: (Symbol, ExchangeId, ExchangeId),
        offset_bps: Decimal,
        half_life: Duration,
    ) -> (Decimal, usize) {
        self.observe(key, offset_bps, half_life, Instant::now())
    }

    /// Pairs currently tracked - used by the reporter to say how much of the
    /// universe has a usable baseline yet.
    pub fn tracked_pairs(&self) -> usize {
        self.inner.lock().map(|map| map.len()).unwrap_or(0)
    }
}

/// Decay factor for an EWMA with the given half-life: `1 - 0.5^(elapsed/half)`.
/// Returns 1 (fully replace) when the half-life is degenerate, and is clamped
/// into `[0, 1]` so a long gap can't overshoot into a negative weight.
fn ewma_alpha(elapsed: Duration, half_life: Duration) -> Decimal {
    let half_secs = half_life.as_secs_f64();
    if half_secs <= 0.0 {
        return Decimal::ONE;
    }
    let ratio = elapsed.as_secs_f64() / half_secs;
    let alpha = 1.0 - 0.5_f64.powf(ratio);
    Decimal::try_from(alpha.clamp(0.0, 1.0)).unwrap_or(Decimal::ONE)
}

/// Live top-of-book for one leg, plus the venue's fee - everything the scorer
/// needs about a single side.
#[derive(Debug, Clone)]
pub struct PerpLeg {
    pub venue: ExchangeId,
    pub best_bid: Decimal,
    pub best_ask: Decimal,
    pub bid_size: Decimal,
    pub ask_size: Decimal,
    pub taker_bps: Decimal,
    pub age: Duration,
    /// Funding rate as a fraction per interval, with its interval, when the
    /// venue reported one.
    pub funding: Option<(Decimal, u32)>,
}

impl PerpLeg {
    /// Mid price of this leg's top of book.
    pub fn mid_price(&self) -> Decimal {
        (self.best_bid + self.best_ask) / Decimal::TWO
    }

    fn mid(&self) -> Decimal {
        self.mid_price()
    }

    fn local_spread_bps(&self) -> Decimal {
        let mid = self.mid();
        if mid <= Decimal::ZERO {
            // A finite sentinel, not `Decimal::MAX`: this value is subtracted
            // from the net edge, and `MAX` would overflow that subtraction into
            // a panic. Two orders of magnitude past any real spread is enough
            // to guarantee rejection.
            return UNQUOTED_SPREAD_BPS;
        }
        (self.best_ask - self.best_bid) / mid * BPS
    }
}

/// Net funding (bps of notional) carried over `hold_hours` by a long/short pair.
/// The short leg collects its venue's funding when that rate is positive; the
/// long leg pays its own venue's. They are separate venues with separate rates
/// and separate settlement cadences, so both are annualized independently -
/// this term *is* the funding-differential trade riding along inside the
/// convergence trade.
fn funding_carry_bps(
    long_funding: Option<(Decimal, u32)>,
    short_funding: Option<(Decimal, u32)>,
    hold_hours: Decimal,
) -> Option<Decimal> {
    let (long_rate, long_interval) = long_funding?;
    let (short_rate, short_interval) = short_funding?;
    if long_interval == 0 || short_interval == 0 {
        return None;
    }
    let long_intervals = hold_hours / Decimal::from(long_interval);
    let short_intervals = hold_hours / Decimal::from(short_interval);
    Some((short_rate * short_intervals - long_rate * long_intervals) * BPS)
}

/// Score one already-oriented candidate. `deviation_bps` is how far the pair's
/// current offset sits beyond `baseline_bps`, measured mid-to-mid in the
/// long->short direction, and must be non-negative for the orientation the
/// caller chose.
#[allow(clippy::too_many_arguments)]
pub fn score_perp_spread(
    symbol: &Symbol,
    long: &PerpLeg,
    short: &PerpLeg,
    baseline_bps: Decimal,
    deviation_bps: Decimal,
    observations: usize,
    cfg: &PerpSpreadConfig,
) -> PerpSpreadOpportunity {
    let mid = (long.mid() + short.mid()) / Decimal::TWO;
    let entry_spread_bps = if mid > Decimal::ZERO {
        (short.best_bid - long.best_ask) / mid * BPS
    } else {
        Decimal::ZERO
    };

    let roundtrip_fee_bps = Decimal::TWO * (long.taker_bps + short.taker_bps);
    let long_local_spread_bps = long.local_spread_bps();
    let short_local_spread_bps = short.local_spread_bps();
    let carry = funding_carry_bps(long.funding, short.funding, cfg.assumed_hold_hours);
    let funding_observed = carry.is_some();
    let funding_carry_bps = carry.unwrap_or(Decimal::ZERO);

    // Entry crosses half of each venue's spread and the exit crosses the other
    // half, so a full local spread per venue is the honest charge.
    let net_edge_bps = deviation_bps - roundtrip_fee_bps - long_local_spread_bps
        + funding_carry_bps
        - short_local_spread_bps
        - cfg.slippage_cushion_bps;

    let long_top_notional = long.ask_size * long.best_ask;
    let short_top_notional = short.bid_size * short.best_bid;

    // First failing gate wins, ordered cheapest-to-check and most-fundamental
    // first so the reason an operator reads is the real one.
    let reject_reason = if long.age > cfg.max_quote_age || short.age > cfg.max_quote_age {
        Some(format!(
            "stale quote (long {}ms, short {}ms, max {}ms)",
            long.age.as_millis(),
            short.age.as_millis(),
            cfg.max_quote_age.as_millis()
        ))
    } else if observations < cfg.baseline_warmup_samples {
        Some(format!(
            "baseline not warm ({observations}/{} samples) - offset unproven",
            cfg.baseline_warmup_samples
        ))
    } else if baseline_bps.abs() > cfg.max_baseline_bps {
        Some(format!(
            "persistent offset {:.1} bps exceeds max {:.1} - venues price this contract differently, not temporarily apart",
            baseline_bps, cfg.max_baseline_bps
        ))
    } else if long_local_spread_bps > cfg.max_local_spread_bps
        || short_local_spread_bps > cfg.max_local_spread_bps
    {
        Some(format!(
            "local spread too wide (long {:.1}, short {:.1} bps, max {:.1})",
            long_local_spread_bps, short_local_spread_bps, cfg.max_local_spread_bps
        ))
    } else if cfg.min_top_notional_usd > Decimal::ZERO
        && (long.ask_size <= Decimal::ZERO || short.bid_size <= Decimal::ZERO)
    {
        // Not the same as a thin book, and reporting it as one would send an
        // operator hunting for liquidity that is actually there. Some venues
        // (MEXC's contract ticker) publish no top-of-book size at all, so depth
        // simply cannot be judged from the quote stream - it needs an order-book
        // fetch, which the standalone screener does for its best candidates.
        Some(format!(
            "top-of-book size not published by {} - depth unverifiable from quotes alone",
            if long.ask_size <= Decimal::ZERO {
                &long.venue
            } else {
                &short.venue
            }
        ))
    } else if long_top_notional < cfg.min_top_notional_usd
        || short_top_notional < cfg.min_top_notional_usd
    {
        Some(format!(
            "top-of-book too thin (long ${:.0}, short ${:.0}, min ${:.0})",
            long_top_notional, short_top_notional, cfg.min_top_notional_usd
        ))
    } else if cfg.require_funding_data && !funding_observed {
        Some(
            "no funding reading on one or both legs - the hold spans a settlement of unknown size"
                .to_string(),
        )
    } else if net_edge_bps < cfg.min_net_edge_bps {
        Some(format!(
            "net {:.1} bps below floor {:.1} (deviation {:.1} - fees {:.1} - spreads {:.1} - cushion {:.1} + funding {:.1})",
            net_edge_bps,
            cfg.min_net_edge_bps,
            deviation_bps,
            roundtrip_fee_bps,
            long_local_spread_bps + short_local_spread_bps,
            cfg.slippage_cushion_bps,
            funding_carry_bps
        ))
    } else {
        None
    };

    PerpSpreadOpportunity {
        symbol: symbol.clone(),
        long_venue: long.venue.clone(),
        short_venue: short.venue.clone(),
        long_ask: long.best_ask,
        short_bid: short.best_bid,
        entry_spread_bps,
        baseline_spread_bps: baseline_bps,
        deviation_bps,
        roundtrip_fee_bps,
        long_local_spread_bps,
        short_local_spread_bps,
        funding_carry_bps,
        funding_observed,
        net_edge_bps,
        notional_usd: cfg.per_position_notional_usd,
        observations,
        recommended: reject_reason.is_none(),
        reject_reason,
    }
}

/// Build a scoring leg from a venue's cached top-of-book, or `None` when the
/// venue has no usable two-sided quote for the symbol yet.
fn leg_of(
    venue: &Arc<dyn Venue>,
    symbol: &Symbol,
    funding: &FundingCache,
    now: Instant,
) -> Option<PerpLeg> {
    let quote = venue.latest_quote(symbol)?;
    if quote.best_bid <= Decimal::ZERO || quote.best_ask <= Decimal::ZERO {
        return None;
    }
    Some(PerpLeg {
        venue: venue.id().clone(),
        best_bid: quote.best_bid,
        best_ask: quote.best_ask,
        bid_size: quote.bid_size,
        ask_size: quote.ask_size,
        taker_bps: venue.fees().taker_bps,
        age: now.saturating_duration_since(quote.observed_at),
        funding: funding
            .get(venue.id(), symbol)
            .map(|rate| (rate.rate, rate.interval_hours)),
    })
}

/// Score every perp-to-perp pair the configured venues currently quote in
/// common, updating each pair's baseline along the way. Returns all candidates
/// (recommended or not) so the caller can report rejections too.
///
/// Only venues reporting [`Venue::is_derivative`] participate: pairing a perp
/// against spot is the carry trade, which [`crate::carry`] already owns.
pub fn detect_perp_spreads(
    venues: &[Arc<dyn Venue>],
    funding: &FundingCache,
    baselines: &SpreadBaselines,
    cfg: &PerpSpreadConfig,
) -> Vec<PerpSpreadOpportunity> {
    let perps: Vec<&Arc<dyn Venue>> = venues.iter().filter(|v| v.is_derivative()).collect();
    if perps.len() < 2 {
        return Vec::new();
    }
    let now = Instant::now();
    let mut out = Vec::new();

    for (index, first) in perps.iter().enumerate() {
        for second in perps.iter().skip(index + 1) {
            // Lexical ordering keys the baseline so the stored offset's sign
            // means the same thing on every tick.
            let (low, high) = if first.id() <= second.id() {
                (*first, *second)
            } else {
                (*second, *first)
            };
            for symbol in low.symbols() {
                if !high.symbols().contains(symbol) {
                    continue;
                }
                let (Some(low_leg), Some(high_leg)) = (
                    leg_of(low, symbol, funding, now),
                    leg_of(high, symbol, funding, now),
                ) else {
                    continue;
                };
                let mid = (low_leg.mid() + high_leg.mid()) / Decimal::TWO;
                if mid <= Decimal::ZERO {
                    continue;
                }
                let offset_bps = (high_leg.mid() - low_leg.mid()) / mid * BPS;
                let (baseline_bps, observations) = baselines.observe(
                    (symbol.clone(), low.id().clone(), high.id().clone()),
                    offset_bps,
                    cfg.baseline_half_life,
                    now,
                );
                let deviation = offset_bps - baseline_bps;

                // Positive deviation: the lexically-high venue is unusually
                // rich, so short it and go long the other. Negative flips the
                // orientation; the scorer always sees a non-negative gross.
                let (long_leg, short_leg, oriented_baseline) = if deviation >= Decimal::ZERO {
                    (&low_leg, &high_leg, baseline_bps)
                } else {
                    (&high_leg, &low_leg, -baseline_bps)
                };
                out.push(score_perp_spread(
                    symbol,
                    long_leg,
                    short_leg,
                    oriented_baseline,
                    deviation.abs(),
                    observations,
                    cfg,
                ));
            }
        }
    }
    out
}

/// Default cadence for scoring and logging convergence signals. Slower than the
/// instant-arb loop on purpose: this trade is held for hours, so a tick every
/// 15 seconds is ample and keeps the baselines cheap to maintain.
pub const DEFAULT_PERP_SPREAD_SCAN_EVERY: Duration = Duration::from_secs(15);

/// Spawn the perp-spread signal task. Pure observability: it scores, logs, and
/// maintains baselines, and opens nothing. Lets an operator see whether real
/// convergence edge exists on their venue set before any capital or position
/// manager is built on top - the same order [`crate::carry`] was validated in.
pub fn spawn_perp_spread_detector(
    venues: Vec<Arc<dyn Venue>>,
    funding: FundingCache,
    baselines: SpreadBaselines,
    cfg: PerpSpreadConfig,
    every: Duration,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let perp_count = venues.iter().filter(|v| v.is_derivative()).count();
        if perp_count < 2 {
            info!(
                perp_venues = perp_count,
                "perp-spread scanner idle: needs at least two derivative venues (e.g. BybitFutures + MEXCFutures)"
            );
            return;
        }
        let mut ticker = interval(every);
        ticker.set_missed_tick_behavior(MissedTickBehavior::Skip);
        ticker.tick().await; // skip the immediate t=0 tick
        loop {
            ticker.tick().await;
            let candidates = detect_perp_spreads(&venues, &funding, &baselines, &cfg);
            if candidates.is_empty() {
                // Not the same as "nothing qualified": it means no venue pair
                // had a live two-sided quote for a shared symbol this tick.
                // Silence here would be indistinguishable from a healthy
                // scanner finding no edge, so say which one it is.
                debug!(
                    target: "perp_spread_signal",
                    "perp-spread scan found no comparable pair (no shared symbol with live quotes on both venues)"
                );
                continue;
            }
            let recommended: Vec<&PerpSpreadOpportunity> =
                candidates.iter().filter(|c| c.recommended).collect();
            for c in &recommended {
                info!(
                    target: "perp_spread_signal",
                    symbol = %c.symbol,
                    long = %c.long_venue,
                    short = %c.short_venue,
                    entry_spread_bps = %c.entry_spread_bps.round_dp(1),
                    baseline_bps = %c.baseline_spread_bps.round_dp(1),
                    deviation_bps = %c.deviation_bps.round_dp(1),
                    funding_carry_bps = %c.funding_carry_bps.round_dp(1),
                    net_edge_bps = %c.net_edge_bps.round_dp(1),
                    "PERP SPREAD recommended: long cheap venue / short rich venue, hold to baseline"
                );
            }
            for c in candidates.iter().filter(|c| !c.recommended) {
                debug!(
                    target: "perp_spread_signal",
                    symbol = %c.symbol,
                    long = %c.long_venue,
                    short = %c.short_venue,
                    net_edge_bps = %c.net_edge_bps.round_dp(1),
                    reason = %c.reject_reason.as_deref().unwrap_or(""),
                    "perp spread rejected"
                );
            }
            // The headline number an operator should watch is how much of the
            // raw spread survives the baseline: that ratio is the difference
            // between this scanner and one that reports gross gaps.
            let widest_raw = candidates
                .iter()
                .map(|c| c.entry_spread_bps)
                .max()
                .unwrap_or(Decimal::ZERO);
            info!(
                target: "perp_spread_signal",
                scanned = candidates.len(),
                recommended = recommended.len(),
                pairs_tracked = baselines.tracked_pairs(),
                widest_raw_spread_bps = %widest_raw.round_dp(1),
                "perp-spread scan complete"
            );
        }
    })
}

/// Human-readable statement of what this scanner does and refuses to do.
/// Mirrors the screener methodology strings so the same honesty shows up
/// wherever the signals are surfaced.
pub fn methodology() -> String {
    "Pairs the same perpetual contract across two derivative venues, goes long the cheaper and \
     short the richer in equal notional, and holds delta-neutral until the pair returns to its \
     own baseline offset. Capturable edge is the deviation from a slow EWMA baseline, not the raw \
     spread, because most of a cross-venue perp gap is a persistent offset that never converges. \
     Net edge subtracts four taker fills, both venues' bid/ask crossed twice, and a slippage \
     cushion, then adds signed funding carried over the assumed hold; a leg with no funding \
     reading is refused. Signals only: no position is opened and no order is placed."
        .to_string()
}

/// Convenience for reporting: bps as an f64 for display-only formatting.
pub fn bps_to_f64(value: Decimal) -> f64 {
    value.to_f64().unwrap_or(0.0)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn leg(venue: &str, bid: Decimal, ask: Decimal, taker_bps: Decimal) -> PerpLeg {
        PerpLeg {
            venue: ExchangeId::new(venue),
            best_bid: bid,
            best_ask: ask,
            bid_size: dec!(100000),
            ask_size: dec!(100000),
            taker_bps,
            age: Duration::from_millis(200),
            funding: Some((dec!(0.0001), 8)),
        }
    }

    fn warm() -> usize {
        PerpSpreadConfig::default().baseline_warmup_samples
    }

    #[test]
    fn deviation_beyond_costs_is_recommended() {
        // 100 bps of deviation against ~24 bps of cost (4 x 5.5 bps fees + two
        // 1 bp spreads + 5 bps cushion) clears the 15 bps floor comfortably.
        let long = leg("mexc_futures", dec!(0.99995), dec!(1.00005), dec!(2));
        let short = leg("bybit_futures", dec!(1.00995), dec!(1.01005), dec!(5.5));
        let candidate = score_perp_spread(
            &Symbol::new("XPL/USDT"),
            &long,
            &short,
            dec!(0),
            dec!(100),
            warm(),
            &PerpSpreadConfig::default(),
        );
        assert!(
            candidate.recommended,
            "reason: {:?}",
            candidate.reject_reason
        );
        assert_eq!(candidate.roundtrip_fee_bps, dec!(15));
        assert!(candidate.net_edge_bps > dec!(15));
    }

    /// The core claim of the module: a fat raw spread that is entirely this
    /// pair's normal offset produces no capturable edge.
    #[test]
    fn persistent_offset_is_not_edge() {
        let long = leg("mexc_futures", dec!(0.99995), dec!(1.00005), dec!(2));
        let short = leg("bybit_futures", dec!(1.00995), dec!(1.01005), dec!(5.5));
        let candidate = score_perp_spread(
            &Symbol::new("XPL/USDT"),
            &long,
            &short,
            // The whole 100 bps gap is where this pair always sits.
            dec!(100),
            dec!(0),
            warm(),
            &PerpSpreadConfig::default(),
        );
        assert!(!candidate.recommended);
        // The raw spread still displays ~100 bps - which is exactly the number
        // a naive scanner would advertise as profit.
        assert!(candidate.entry_spread_bps > dec!(95));
        assert!(candidate.net_edge_bps < Decimal::ZERO);
        assert!(candidate.reject_reason.unwrap().contains("below floor"));
    }

    #[test]
    fn structurally_divergent_pair_is_refused_outright() {
        let long = leg("mexc_futures", dec!(0.99995), dec!(1.00005), dec!(2));
        let short = leg("bybit_futures", dec!(1.04995), dec!(1.05005), dec!(5.5));
        let candidate = score_perp_spread(
            &Symbol::new("GHOST/USDT"),
            &long,
            &short,
            dec!(500),
            dec!(200),
            warm(),
            &PerpSpreadConfig::default(),
        );
        assert!(!candidate.recommended);
        assert!(
            candidate
                .reject_reason
                .unwrap()
                .contains("persistent offset")
        );
    }

    #[test]
    fn cold_baseline_is_refused_rather_than_guessed() {
        let long = leg("mexc_futures", dec!(0.99995), dec!(1.00005), dec!(2));
        let short = leg("bybit_futures", dec!(1.00995), dec!(1.01005), dec!(5.5));
        let candidate = score_perp_spread(
            &Symbol::new("NEW/USDT"),
            &long,
            &short,
            dec!(0),
            dec!(100),
            3,
            &PerpSpreadConfig::default(),
        );
        assert!(!candidate.recommended);
        assert!(
            candidate
                .reject_reason
                .unwrap()
                .contains("baseline not warm")
        );
    }

    #[test]
    fn missing_funding_on_a_leg_is_refused() {
        let mut long = leg("mexc_futures", dec!(0.99995), dec!(1.00005), dec!(2));
        long.funding = None;
        let short = leg("bybit_futures", dec!(1.00995), dec!(1.01005), dec!(5.5));
        let candidate = score_perp_spread(
            &Symbol::new("XPL/USDT"),
            &long,
            &short,
            dec!(0),
            dec!(100),
            warm(),
            &PerpSpreadConfig::default(),
        );
        assert!(!candidate.recommended);
        assert!(!candidate.funding_observed);
        assert!(
            candidate
                .reject_reason
                .unwrap()
                .contains("no funding reading")
        );
    }

    #[test]
    fn adverse_funding_can_swallow_a_healthy_deviation() {
        // The long leg pays 50 bps per 8h interval while the short leg collects
        // nothing: over one assumed hold that is a 50 bps drag on a 60 bps
        // deviation, leaving nothing after fees.
        let mut long = leg("mexc_futures", dec!(0.99995), dec!(1.00005), dec!(2));
        long.funding = Some((dec!(0.005), 8));
        let mut short = leg("bybit_futures", dec!(1.00595), dec!(1.00605), dec!(5.5));
        short.funding = Some((dec!(0), 8));
        let candidate = score_perp_spread(
            &Symbol::new("XPL/USDT"),
            &long,
            &short,
            dec!(0),
            dec!(60),
            warm(),
            &PerpSpreadConfig::default(),
        );
        assert_eq!(candidate.funding_carry_bps, dec!(-50));
        assert!(!candidate.recommended);
    }

    #[test]
    fn favourable_funding_differential_adds_to_the_edge() {
        // Short leg collects 30 bps over the hold, long leg pays nothing.
        let mut long = leg("mexc_futures", dec!(0.99995), dec!(1.00005), dec!(2));
        long.funding = Some((dec!(0), 8));
        let mut short = leg("bybit_futures", dec!(1.00295), dec!(1.00305), dec!(5.5));
        short.funding = Some((dec!(0.003), 8));
        let candidate = score_perp_spread(
            &Symbol::new("XPL/USDT"),
            &long,
            &short,
            dec!(0),
            dec!(30),
            warm(),
            &PerpSpreadConfig::default(),
        );
        assert_eq!(candidate.funding_carry_bps, dec!(30));
        assert!(
            candidate.recommended,
            "reason: {:?}",
            candidate.reject_reason
        );
    }

    #[test]
    fn thin_top_of_book_is_refused() {
        let mut long = leg("mexc_futures", dec!(0.99995), dec!(1.00005), dec!(2));
        long.ask_size = dec!(10);
        let short = leg("bybit_futures", dec!(1.00995), dec!(1.01005), dec!(5.5));
        let candidate = score_perp_spread(
            &Symbol::new("XPL/USDT"),
            &long,
            &short,
            dec!(0),
            dec!(100),
            warm(),
            &PerpSpreadConfig::default(),
        );
        assert!(!candidate.recommended);
        assert!(candidate.reject_reason.unwrap().contains("too thin"));
    }

    /// A venue that publishes no size must say so, not be reported as thin -
    /// the operator's next move is completely different in each case.
    #[test]
    fn unpublished_size_is_distinguished_from_a_thin_book() {
        let long = leg("mexc_futures", dec!(0.99995), dec!(1.00005), dec!(2));
        let mut short = leg("bybit_futures", dec!(1.00995), dec!(1.01005), dec!(5.5));
        short.bid_size = Decimal::ZERO;
        let candidate = score_perp_spread(
            &Symbol::new("XPL/USDT"),
            &long,
            &short,
            dec!(0),
            dec!(100),
            warm(),
            &PerpSpreadConfig::default(),
        );
        assert!(!candidate.recommended);
        let reason = candidate.reject_reason.unwrap();
        assert!(
            reason.contains("not published by bybit_futures"),
            "{reason}"
        );
        assert!(!reason.contains("too thin"), "{reason}");
    }

    /// With the depth gate disabled - how the screener's first pass runs - an
    /// unpublished size must not block scoring at all.
    #[test]
    fn unpublished_size_passes_when_the_depth_gate_is_off() {
        let long = leg("mexc_futures", dec!(0.99995), dec!(1.00005), dec!(2));
        let mut short = leg("bybit_futures", dec!(1.00995), dec!(1.01005), dec!(5.5));
        short.bid_size = Decimal::ZERO;
        let mut cfg = PerpSpreadConfig::default();
        cfg.min_top_notional_usd = Decimal::ZERO;
        let candidate = score_perp_spread(
            &Symbol::new("XPL/USDT"),
            &long,
            &short,
            dec!(0),
            dec!(100),
            warm(),
            &cfg,
        );
        assert!(
            candidate.recommended,
            "reason: {:?}",
            candidate.reject_reason
        );
    }

    #[test]
    fn stale_quote_is_refused() {
        let mut long = leg("mexc_futures", dec!(0.99995), dec!(1.00005), dec!(2));
        long.age = Duration::from_secs(30);
        let short = leg("bybit_futures", dec!(1.00995), dec!(1.01005), dec!(5.5));
        let candidate = score_perp_spread(
            &Symbol::new("XPL/USDT"),
            &long,
            &short,
            dec!(0),
            dec!(100),
            warm(),
            &PerpSpreadConfig::default(),
        );
        assert!(!candidate.recommended);
        assert!(candidate.reject_reason.unwrap().contains("stale quote"));
    }

    #[test]
    fn wide_local_spread_is_refused() {
        // A venue whose own book is 60 bps wide offers a gap that is its
        // spread, not a dislocation.
        let long = leg("mexc_futures", dec!(0.997), dec!(1.003), dec!(2));
        let short = leg("bybit_futures", dec!(1.00995), dec!(1.01005), dec!(5.5));
        let candidate = score_perp_spread(
            &Symbol::new("XPL/USDT"),
            &long,
            &short,
            dec!(0),
            dec!(100),
            warm(),
            &PerpSpreadConfig::default(),
        );
        assert!(!candidate.recommended);
        assert!(candidate.reject_reason.unwrap().contains("local spread"));
    }

    #[test]
    fn baseline_converges_toward_the_observed_offset() {
        let baselines = SpreadBaselines::new();
        let key = (
            Symbol::new("XPL/USDT"),
            ExchangeId::new("bybit_futures"),
            ExchangeId::new("mexc_futures"),
        );
        let half_life = Duration::from_secs(3_600);
        let start = Instant::now();
        // First observation seeds the baseline exactly.
        let (first, samples) = baselines.observe(key.clone(), dec!(80), half_life, start);
        assert_eq!(first, dec!(80));
        assert_eq!(samples, 1);

        // An hour later at a new level, the half-life puts the baseline
        // halfway between the old and new values.
        let (second, samples) =
            baselines.observe(key.clone(), dec!(100), half_life, start + half_life);
        assert_eq!(samples, 2);
        assert!(
            (second - dec!(90)).abs() < dec!(0.5),
            "expected ~90, got {second}"
        );
    }

    #[test]
    fn baseline_barely_moves_within_one_scan_tick() {
        // The property that makes the baseline usable: a 15s tick must not let
        // the baseline chase the dislocation being measured.
        let baselines = SpreadBaselines::new();
        let key = (
            Symbol::new("XPL/USDT"),
            ExchangeId::new("a_futures"),
            ExchangeId::new("b_futures"),
        );
        let half_life = Duration::from_secs(3_600);
        let start = Instant::now();
        baselines.observe(key.clone(), dec!(0), half_life, start);
        let (after, _) = baselines.observe(
            key.clone(),
            dec!(500),
            half_life,
            start + Duration::from_secs(15),
        );
        assert!(
            after < dec!(2),
            "one tick moved the baseline to {after}, which would erase the deviation"
        );
    }

    /// `score_perp_spread` is public, so it must survive a leg the detector
    /// would never have built - scoring one must reject, not panic.
    #[test]
    fn an_unquoted_leg_rejects_without_overflowing() {
        let mut long = leg("mexc_futures", dec!(0.99995), dec!(1.00005), dec!(2));
        long.best_bid = Decimal::ZERO;
        long.best_ask = Decimal::ZERO;
        let short = leg("bybit_futures", dec!(1.00995), dec!(1.01005), dec!(5.5));
        let candidate = score_perp_spread(
            &Symbol::new("XPL/USDT"),
            &long,
            &short,
            dec!(0),
            dec!(100),
            warm(),
            &PerpSpreadConfig::default(),
        );
        assert!(!candidate.recommended);
        assert!(candidate.reject_reason.unwrap().contains("local spread"));
    }

    #[test]
    fn ewma_alpha_is_bounded() {
        let half = Duration::from_secs(3600);
        assert_eq!(ewma_alpha(Duration::ZERO, half), Decimal::ZERO);
        assert_eq!(
            ewma_alpha(Duration::from_secs(1), Duration::ZERO),
            Decimal::ONE
        );
        let long_gap = ewma_alpha(Duration::from_secs(86_400), half);
        assert!(long_gap <= Decimal::ONE && long_gap > dec!(0.99));
    }

    #[test]
    fn funding_carry_nets_both_legs_at_their_own_cadence() {
        // Short venue settles hourly at 1 bp (8 bps over an 8h hold); long
        // venue settles 8-hourly at 2 bps (2 bps over the same hold).
        let carry = funding_carry_bps(Some((dec!(0.0002), 8)), Some((dec!(0.0001), 1)), dec!(8))
            .expect("both legs report funding");
        assert_eq!(carry, dec!(6));
    }

    /// A stand-in venue with a fixed book, so the pairing walk can be exercised
    /// without a network. Proves `detect_perp_spreads` actually forms pairs -
    /// the scoring tests above all call `score_perp_spread` directly and would
    /// pass even if the walk found nothing.
    struct FakePerp {
        id: ExchangeId,
        fees: crate::domain::TradingFees,
        symbols: Vec<Symbol>,
        bid: Decimal,
        ask: Decimal,
        derivative: bool,
    }

    #[async_trait::async_trait]
    impl Venue for FakePerp {
        fn id(&self) -> &ExchangeId {
            &self.id
        }
        fn fees(&self) -> &crate::domain::TradingFees {
            &self.fees
        }
        fn symbols(&self) -> &[Symbol] {
            &self.symbols
        }
        fn is_derivative(&self) -> bool {
            self.derivative
        }
        fn latest_quote(&self, symbol: &Symbol) -> Option<crate::domain::Quote> {
            Some(crate::domain::Quote {
                exchange: self.id.clone(),
                symbol: symbol.clone(),
                best_bid: self.bid,
                best_ask: self.ask,
                bid_size: dec!(100000),
                ask_size: dec!(100000),
                observed_at: Instant::now(),
            })
        }
        async fn stream_quotes(
            &self,
            _tx: tokio::sync::mpsc::Sender<crate::domain::MarketEvent>,
        ) -> anyhow::Result<()> {
            Ok(())
        }
        async fn place_order(
            &self,
            _order: crate::domain::OrderRequest,
        ) -> anyhow::Result<crate::domain::OrderAck> {
            anyhow::bail!("not used")
        }
        async fn balances(&self) -> anyhow::Result<Vec<crate::domain::Balance>> {
            Ok(vec![])
        }
    }

    fn fake(id: &str, bid: Decimal, ask: Decimal, derivative: bool) -> Arc<dyn Venue> {
        Arc::new(FakePerp {
            id: ExchangeId::new(id),
            fees: crate::domain::TradingFees {
                taker_bps: dec!(5),
                maker_bps: dec!(2),
            },
            symbols: vec![Symbol::new("SOL/USDT")],
            bid,
            ask,
            derivative,
        })
    }

    #[test]
    fn detector_pairs_two_derivative_venues_on_a_shared_symbol() {
        let venues = vec![
            fake("bybit_futures", dec!(99.99), dec!(100.01), true),
            fake("mexc_futures", dec!(100.99), dec!(101.01), true),
        ];
        let candidates = detect_perp_spreads(
            &venues,
            &FundingCache::new(),
            &SpreadBaselines::new(),
            &PerpSpreadConfig::default(),
        );
        assert_eq!(
            candidates.len(),
            1,
            "one shared symbol across one venue pair"
        );
        let candidate = &candidates[0];
        // Cheap venue is long, rich venue is short, regardless of the lexical
        // key ordering used for the baseline.
        assert_eq!(candidate.long_venue, ExchangeId::new("bybit_futures"));
        assert_eq!(candidate.short_venue, ExchangeId::new("mexc_futures"));
        // First observation seeds the baseline at the current offset, so there
        // is no deviation yet and the route is refused as un-warm.
        assert!(!candidate.recommended);
        assert_eq!(candidate.observations, 1);
    }

    #[test]
    fn detector_ignores_spot_venues() {
        // A spot leg against a perp is the carry trade, not this one.
        let venues = vec![
            fake("bybit_futures", dec!(99.99), dec!(100.01), true),
            fake("binance", dec!(100.99), dec!(101.01), false),
        ];
        assert!(
            detect_perp_spreads(
                &venues,
                &FundingCache::new(),
                &SpreadBaselines::new(),
                &PerpSpreadConfig::default(),
            )
            .is_empty()
        );
    }

    #[test]
    fn detector_needs_a_shared_symbol() {
        let mut lonely = FakePerp {
            id: ExchangeId::new("mexc_futures"),
            fees: crate::domain::TradingFees {
                taker_bps: dec!(2),
                maker_bps: dec!(0),
            },
            symbols: vec![Symbol::new("XPL/USDT")],
            bid: dec!(1),
            ask: dec!(1.001),
            derivative: true,
        };
        lonely.symbols = vec![Symbol::new("XPL/USDT")];
        let venues: Vec<Arc<dyn Venue>> = vec![
            fake("bybit_futures", dec!(99.99), dec!(100.01), true),
            Arc::new(lonely),
        ];
        assert!(
            detect_perp_spreads(
                &venues,
                &FundingCache::new(),
                &SpreadBaselines::new(),
                &PerpSpreadConfig::default(),
            )
            .is_empty()
        );
    }

    #[test]
    fn funding_carry_needs_both_legs() {
        assert!(funding_carry_bps(None, Some((dec!(0.0001), 8)), dec!(8)).is_none());
        assert!(funding_carry_bps(Some((dec!(0.0001), 8)), None, dec!(8)).is_none());
        // A zero cadence would divide by zero rather than annualize.
        assert!(
            funding_carry_bps(Some((dec!(0.0001), 0)), Some((dec!(0.0001), 8)), dec!(8)).is_none()
        );
    }
}
