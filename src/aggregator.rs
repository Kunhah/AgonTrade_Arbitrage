use crate::config::{
    DelayedExitConfig, ExecutionStyle, SymbolConfig, TriangleConfig, min_price_scale_for,
    venue_max_price_scale, venue_max_quantity_scale, venue_min_notional_quote,
};
use crate::domain::{
    ArbOpportunity, ExchangeId, ExecutionFeedback, ExecutionPlan, ExecutionStatus, MarketEvent,
    PathKey, Quote, Side, Symbol,
};
use crate::gas_oracle::GasCostMap;
use crate::scoring::{PathStats, ScoringConfig};
use crate::venue_filters::SymbolFilters;
use rust_decimal::Decimal;
use rust_decimal::prelude::ToPrimitive;
use rust_decimal_macros::dec;
use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, Instant};

/// How often the maker near-miss diagnostic may log when no opportunity
/// clears the gate. Throttled because the detection path runs per quote tick.
const NEARMISS_LOG_EVERY: Duration = Duration::from_secs(15);

/// How often a near-miss may be *recorded to the dashboard* per symbol. Shorter
/// than the tracing-log cadence so the operator accumulates a richer history to
/// scroll through, while still keeping the per-tick hot path bounded.
const NEARMISS_RECORD_EVERY: Duration = Duration::from_secs(5);

/// How often the book-state fallback may be recorded per symbol. It carries no
/// prices, so it is a status line rather than something to scroll through, and
/// it gets its *own* budget: sharing `NEARMISS_RECORD_EVERY` would let a tick
/// with no usable pair spend the allowance that the next tick's real near-miss
/// needs, silently starving the rows that actually carry numbers.
const BOOK_STATE_RECORD_EVERY: Duration = Duration::from_secs(60);

/// Floor / ceiling for the per-symbol price-frozen threshold derived by
/// [`frozen_after`]. A fast liquid book is held to the tighter floor; a slow
/// feed never gets more than the ceiling of grace.
const FROZEN_AFTER_FLOOR: Duration = Duration::from_millis(1_500);
const FROZEN_AFTER_CEILING: Duration = Duration::from_secs(3);

/// How long a leg's top-of-book *price* may sit unchanged before it's treated
/// as a thin / heartbeating feed (not a live market) and excluded from
/// opportunities. Derived from the symbol's own freshness window
/// (`max_quote_age`): roughly 3× that window, clamped to
/// [`FROZEN_AFTER_FLOOR`, `FROZEN_AFTER_CEILING`].
///
/// The old flat 5s was far too loose: a venue (e.g. CoinEx) re-pricing a liquid
/// alt every 1-4s sailed through it while still feeding a persistent,
/// one-directional gap against every other venue — the classic phantom edge the
/// paper trader then "harvested" repeatedly. Scaling off `max_quote_age` holds a
/// fast liquid book to a tighter standard than a slow one and rejects a
/// genuinely frozen leg within a couple of seconds. A genuine cross-venue gap on
/// a liquid pair is constantly re-priced, so this never bites a real market.
fn frozen_after(max_quote_age: Duration) -> Duration {
    (max_quote_age * 3).clamp(FROZEN_AFTER_FLOOR, FROZEN_AFTER_CEILING)
}

/// Minimum combined top-of-book move (in bps, summed across the buy and sell
/// legs) required before a path may re-fire once its wall-clock cooldown has
/// lapsed. A byte-identical book used to be the only thing that suppressed a
/// re-fire, so a feed that jittered either touch by a single tick defeated the
/// gate and the same phantom edge re-fired every cooldown — the dominant cause
/// of implausible per-minute paper P&L. A move below this bar is treated as the
/// same opportunity re-quoted, not a new one. ~2 bps.
const REFIRE_MIN_MOVE_BPS: Decimal = dec!(2);

/// Companion floor to [`REFIRE_MIN_MOVE_BPS`], denominated in the symbol's own
/// price ticks (summed across both executing touches). The bps floor alone is
/// defeated on low-priced symbols: on a sub-dollar alt one tick already exceeds
/// 2 bps (WLD at ~$0.42 with a 0.0001 tick is ~2.4 bps/tick), so ordinary
/// single-tick top-of-book flicker re-armed the gate every cooldown and the
/// same displayed spread was harvested as a fresh trade each second — the
/// dominant inflation in weekly paper P&L. Requiring ≥2 ticks combined means a
/// lone one-tick jitter on either leg can never re-arm the path by itself.
/// Both floors must clear before a re-fire (the binding one is whichever is
/// larger for the symbol's price magnitude).
const REFIRE_MIN_MOVE_TICKS: Decimal = dec!(2);

/// How long a path is barred from re-firing after a trade on it actually
/// FILLED (any leg consumed book liquidity), regardless of price movement.
/// Models market impact that paper mode otherwise lacks: a real fill consumes
/// the displayed touch liquidity (and a real, visible cross-venue edge is
/// arbed away by competitors in well under a second), but the paper book is
/// untouched, so without this the same persistent dislocation is farmable
/// every cooldown. After the dwell the path additionally needs a genuine touch
/// move off the filled prices (see [`same_book_requote`]) before it may fire
/// again. Only armed by execution feedback (`on_execution_feedback`); the
/// backtester never feeds fills back, so its replay path is untouched.
const POST_FILL_DWELL: Duration = Duration::from_secs(5);

/// Safety timeout on the per-path in-flight guard. While a path has an
/// execution outstanding (emitted but no feedback yet), it is barred from
/// re-emitting — the executor runs paths concurrently, so without this a
/// persistent displayed dislocation is dispatched several times in the same
/// second (the burst pattern that survives the re-fire/dwell gates: the price
/// jitters enough to pass the move gate, but the first fill's feedback — which
/// arms the post-fill dwell — hasn't returned yet). Live, the first order's
/// fill moves the book before the second is sent; paper mode has no such
/// impact, so this guard stands in for it. The timeout only matters if a
/// feedback message is ever lost: it caps how long a path can stay wrongly
/// blocked, comfortably above any single execution (maker TTL + hedge +
/// latency).
const IN_FLIGHT_TIMEOUT: Duration = Duration::from_secs(15);

/// True when the combined top-of-book move between two `(buy ask, sell bid)`
/// touch snapshots clears NEITHER re-fire floor — i.e. we can prove this is the
/// same book re-quoted, not a fresh edge. Two floors, both required:
/// [`REFIRE_MIN_MOVE_BPS`] catches jitter on high-priced symbols (where one
/// tick is a tiny fraction of a bp) and [`REFIRE_MIN_MOVE_TICKS`] catches it on
/// low-priced ones (where one tick alone exceeds the bps bar). `false` when any
/// touch is unmeasurable — we only suppress what we can prove. Drives both the
/// re-fire gate and the post-fill dwell's price-move condition.
fn same_book_requote(
    prev: (Option<Decimal>, Option<Decimal>),
    cur: (Option<Decimal>, Option<Decimal>),
    price_scale: u32,
) -> bool {
    let (Some(pb), Some(cb), Some(ps), Some(cs)) = (prev.0, cur.0, prev.1, cur.1) else {
        return false;
    };
    let moved_bps = mid_move_bps(pb, cb) + mid_move_bps(ps, cs);
    // `price_scale` is the symbol's effective tick exponent (venue tickSize ∩
    // family cap), so 10^-scale is the real minimum price increment.
    let tick = Decimal::new(1, price_scale);
    let moved_ticks = ((cb - pb).abs() + (cs - ps).abs()) / tick;
    moved_bps < REFIRE_MIN_MOVE_BPS || moved_ticks < REFIRE_MIN_MOVE_TICKS
}

/// How far a single venue's mid may sit off the cross-venue consensus before it
/// is treated as a bad-data outlier and excluded from opportunity construction.
/// The price-frozen gate only catches an *unchanged* feed; a venue (e.g. CoinEx)
/// that re-prices every tick but sits persistently ~50 bps off every peer on a
/// liquid alt sails through it and manufactures a flood of phantom cross-venue
/// "edges". 30 bps is wider than a genuine transient cross-venue dislocation on
/// a liquid pair but tight enough to fence off a structurally mispriced feed.
const MAX_VENUE_DEVIATION_BPS: f64 = 30.0;

/// Minimum number of fresh venues quoting both sides before the outlier gate
/// can run at all. With fewer than this there is no consensus to judge a venue
/// against, so the gate stands down (flags nothing) — prefer ≥3 venues per
/// symbol for the gate to bite.
const MIN_CONSENSUS_VENUES: usize = 3;

/// Median of a set of integer tick mids. `None` for an empty set. For an even
/// count it averages the two middle values (floor), which is fine for the
/// coarse bps comparison the outlier gate makes.
fn median(mut values: Vec<i64>) -> Option<i64> {
    if values.is_empty() {
        return None;
    }
    values.sort_unstable();
    let n = values.len();
    Some(if n % 2 == 1 {
        values[n / 2]
    } else {
        (values[n / 2 - 1] + values[n / 2]) / 2
    })
}

/// How often the stale/off-peg rejection diagnostic may log. Throttled like
/// the near-miss log since the check runs per quote tick.
const STALE_LOG_EVERY: Duration = Duration::from_secs(15);

/// EWMA weight for the per-venue live-volatility estimate (see
/// [`QuoteLevel::vol_bps_per_sec`]). One observation contributes 25%, so a
/// single spike decays over ~4–5 subsequent calm updates and a lone jump can't
/// permanently poison a symbol's cushion.
const VOL_EWMA_ALPHA: Decimal = dec!(0.25);

/// Floor on the inter-update interval used when converting an observed mid
/// move into a per-second rate. Two updates that arrive (nearly)
/// back-to-back would otherwise divide by ~zero and register an absurd
/// rate; clamping to 50 ms (a realistic fast feed interval) bounds the
/// contribution of any single observation.
const VOL_SAMPLE_FLOOR_MS: i64 = 50;

/// How much of one second of measured volatility the adaptive cushion must
/// cover. The stranding window (buy fill → hedge IOC arrival) is a couple
/// hundred ms; half a second of drift is a conservative cover for it.
const VOL_CUSHION_WINDOW_SECS: Decimal = dec!(0.5);

/// Ceiling on the volatility-derived cushion term, in bps. Beyond this the
/// tape is moving so fast that no cushion honestly protects a sequential
/// two-leg fill — the breakeven gate (which scales with the cushion) will
/// demand a correspondingly huge edge, effectively pausing entries on that
/// symbol until it calms. Keeps a burst from demanding a 500 bps edge.
const VOL_CUSHION_MAX_BPS: Decimal = dec!(50);

/// Relative mid move (bps) between two prices for the live-volatility EWMA.
/// Self-contained (the crate's `move_bps` is an f64 two-leg helper for the
/// re-fire gate) so the cushion math stays in `Decimal`. `0` when the basis
/// is non-positive.
fn mid_move_bps(prev: Decimal, cur: Decimal) -> Decimal {
    if prev <= Decimal::ZERO {
        return Decimal::ZERO;
    }
    ((cur - prev).abs() / prev) * dec!(10_000)
}

/// Gas cost of a venue's leg expressed in bps against the trade notional.
/// On-chain venues carry a fixed per-fill gas cost (quote currency); a fixed
/// cost is a larger bps bite on smaller trades, so it must be amortized over
/// the notional. Returns 0 for CEX venues (no gas) and when no notional basis
/// is configured (we can't amortize a fixed cost without one).
fn gas_cost_bps(
    gas_costs_usd: &HashMap<ExchangeId, Decimal>,
    venue: &ExchangeId,
    config: &RuntimeSymbolConfig,
) -> i64 {
    let gas = gas_costs_usd.get(venue).copied().unwrap_or(Decimal::ZERO);
    if gas <= Decimal::ZERO {
        return 0;
    }
    match config.trade_notional_usd {
        Some(notional) if notional > Decimal::ZERO => ((gas / notional) * Decimal::from(10_000))
            .round_dp(0)
            .to_i64()
            .unwrap_or(0),
        _ => 0,
    }
}

/// True when a leg shouldn't be traded against: its price is frozen (stale
/// feed) or, for a stable/stable pair, it's quoting off-peg (bad/garbage
/// data — e.g. a testnet feed pricing a stablecoin at 9.49). Reason string
/// is for the throttled diagnostic log.
fn leg_untradeable_reason(
    level: &QuoteLevel,
    symbol: &Symbol,
    max_quote_age: Duration,
) -> Option<&'static str> {
    if level.price_changed_at.elapsed() > frozen_after(max_quote_age) {
        return Some("price frozen (stale/thin feed)");
    }
    same_venue_leg_untradeable_reason(level, symbol)
}

/// The subset of [`leg_untradeable_reason`] that applies to a *same-venue*
/// strategy - the stablecoin grid.
///
/// The price-frozen rule is deliberately absent. It exists to catch one venue's
/// dead feed being compared against another venue's live one, which manufactures
/// a persistent phantom cross-venue gap. A grid has no second venue to be fooled
/// by: it buys a support and sells resistance on one book.
///
/// Applying it there inverts its meaning. `frozen_after` caps out at three
/// seconds, and a stablecoin pegged at 1.0000 with a deep book routinely holds
/// the same top-of-book for minutes. That is not a dead feed - it is the sticky,
/// tight market the whole strategy is premised on, and the grid was rejecting
/// every tick of exactly the condition it exists to trade. Feed liveness is
/// still enforced, by `observed_at` against `max_quote_age`: that timestamp
/// advances on every poll whether or not the price moved, which is what actually
/// distinguishes a live quote from a dead one. The off-peg sanity check stays -
/// a stablecoin quoted at 9.49 is bad data on any path.
fn same_venue_leg_untradeable_reason(
    level: &QuoteLevel,
    symbol: &Symbol,
) -> Option<&'static str> {
    if crate::config::is_stable_pair(&symbol.0)
        && (level.quote.best_bid < Decimal::new(90, 2)
            || level.quote.best_ask > Decimal::new(110, 2))
    {
        return Some("stablecoin quoting off-peg (bad data)");
    }
    None
}

#[derive(Debug)]
pub struct Aggregator {
    configs: HashMap<Symbol, RuntimeSymbolConfig>,
    books: HashMap<Symbol, AggregatedBook>,
    cooldowns: HashMap<(Symbol, ExchangeId, ExchangeId), LastFire>,
    cooldown: Duration,
    /// Per-path bar on re-taking a path until [`POST_FILL_DWELL`] elapses AND
    /// the touch has moved off the prices the last fill traded at. Armed only
    /// by execution feedback (`on_execution_feedback`); models the market
    /// impact paper mode lacks. Keyed identically to `cooldowns`.
    fill_dwells: HashMap<(Symbol, ExchangeId, ExchangeId), LastFire>,
    /// Effective post-fill dwell. [`POST_FILL_DWELL`] in production; settable
    /// to zero in tests via [`Aggregator::set_post_fill_dwell`] to isolate the
    /// price-move half of the post-fill gate from the timer.
    post_fill_dwell: Duration,
    /// Paths with an execution currently outstanding (emitted, no feedback
    /// yet), keyed the same as `cooldowns`, valued by emit time. A path here
    /// is barred from re-emitting until its feedback clears it (or
    /// [`IN_FLIGHT_TIMEOUT`] lapses). This is what stops the executor's
    /// concurrent workers from dispatching the *same* persistent dislocation
    /// several times before the first fill's feedback can arm the post-fill
    /// dwell. Armed at emit, cleared by [`Aggregator::on_execution_feedback`]
    /// on any terminal status. Empty in backtests (no feedback, cooldown 0).
    in_flight: HashMap<(Symbol, ExchangeId, ExchangeId), Instant>,
    /// Taker (default) or Maker. In maker mode `on_market_event` emits
    /// [`ExecutionPlan::MakerThenHedge`] opportunities instead of the
    /// classic cross-venue taker pair.
    execution_style: ExecutionStyle,
    /// Per-venue maker fee in bps, keyed by exchange id. Only consulted in
    /// maker mode. Built alongside the taker fee map in `app.rs`; empty in
    /// taker mode and in tests that don't opt in.
    maker_fees_bps: HashMap<ExchangeId, i64>,
    /// Ticks a resting maker order is posted *inside* the touch for queue
    /// priority (see [`ExecutionConfig::maker_improve_ticks`]). The maker
    /// candidate's resting price and the net-edge math both account for this so
    /// an improvement that eats the edge is dropped by the normal gates. Only
    /// consulted in maker mode; 0 = rest at the touch.
    maker_improve_ticks: u32,
    /// Throttle for the maker near-miss diagnostic. In maker mode, when no
    /// opportunity clears the gate, we periodically log the *best* gap we
    /// did see vs. the bar it missed — so the operator can tell whether the
    /// pair ever gets close (tune fees/edge) or never does (wrong pair).
    nearmiss_last_log: Option<Instant>,
    /// Throttle for the stale/off-peg rejection diagnostic — logs which venue
    /// legs are being excluded as frozen/bad data and for how long, so the
    /// operator can confirm a phantom gap is a dead feed, not real edge.
    stale_last_log: Option<Instant>,
    /// Per-symbol throttle for *recording* a near-miss to the dashboard. The
    /// detection path runs per quote tick, so without this an idle stablecoin
    /// pair would flood the near-miss list with near-identical rows. Sampled
    /// to one record per symbol per `NEARMISS_LOG_EVERY`.
    nearmiss_last_record: HashMap<Symbol, Instant>,
    /// The latest near-miss captured for the dashboard, drained by the caller
    /// (`handle_market_event`) after each `on_market_event` so it can push the
    /// entry to Redis. `None` on any tick that emitted an opportunity or whose
    /// near-miss was throttled. See [`Aggregator::take_near_miss`].
    pending_near_miss: Option<NearMiss>,
    /// Per-symbol throttle for the book-state fallback, kept separate from
    /// `nearmiss_last_record` so a priced near-miss is never starved by one.
    book_state_last_record: HashMap<Symbol, Instant>,
    /// Triangular cycle definitions, consulted only when `execution_style` is
    /// `Triangular`. Each leg's symbol must also be in `configs` so its book is
    /// populated. Set via [`Aggregator::with_triangles`].
    triangles: Vec<TriangleConfig>,
    /// Per-venue gas cost in quote currency (≈ USD) for one fill — only
    /// on-chain (DEX) venues are non-zero. Converted to bps against the
    /// trade notional and charged against the edge, so a CEX↔DEX opportunity
    /// reflects the swap's gas. Empty for pure-CEX profiles.
    ///
    /// Shared with [`crate::gas_oracle`], which overwrites each entry with a
    /// live `eth_gasPrice × gas_limit` USD cost on a background cadence. Seeded
    /// with the static `gas_cost_usd` estimates via [`Aggregator::with_gas_costs`]
    /// so the gate is correct before (and if) the oracle ever runs. The hot path
    /// takes a cheap read-lock snapshot once per tick.
    gas_costs_usd: GasCostMap,
    /// Edge-proportional sizing cap (see [`crate::config::edge_size_multiplier`]).
    /// `1` = flat legacy sizing. Builder-set from
    /// `ExecutionConfig::edge_sizing_max_multiplier`.
    edge_sizing_max_multiplier: Decimal,
    /// Venue ids whose market is a derivative (perp/futures). Quotes from
    /// these venues are stamped [`QuoteLevel::is_derivative`] at intake and
    /// thereby excluded from instant taker/maker pairing and the outlier
    /// consensus (see that field's doc for why). Built in `app.rs` from
    /// [`crate::venue::Venue::is_derivative`]; left empty when the profile
    /// opts into `allow_derivative_instant_arb` — and in tests, which then
    /// behave exactly as before.
    derivative_venues: HashSet<ExchangeId>,
    /// Optional intentional buy-now/sell-later entry policy. Immediate
    /// arbitrage is always evaluated first.
    delayed_exit: DelayedExitConfig,
    /// Consecutive qualifying updates per (symbol, entry venue). Reset as soon
    /// as the venue no longer satisfies every delayed-entry gate.
    delayed_persistence: HashMap<(Symbol, ExchangeId), u32>,
}

#[derive(Debug, Default)]
struct AggregatedBook {
    quotes: HashMap<ExchangeId, QuoteLevel>,
    bids: BTreeSet<(i64, ExchangeId)>,
    asks: BTreeSet<(i64, ExchangeId)>,
    /// Per-tick memo for [`AggregatedBook::consensus_mid`]. Rebuilding+sorting
    /// the cross-venue mid vec is invariant within a single scan but was
    /// recomputed O(n²) times per tick (`is_outlier_venue` is called per venue
    /// in both the maker nested loop and the taker `best_*_excluding` finds).
    /// Cached keyed by `max_quote_age` and invalidated on every `upsert`, so
    /// it's computed at most once per tick. Cell is sound because the book is
    /// single-threaded (owned by the aggregator, touched only on the main loop).
    consensus_cache: std::cell::Cell<Option<(Duration, Option<i64>)>>,
}

#[derive(Debug, Clone)]
struct RuntimeSymbolConfig {
    symbol: Symbol,
    min_edge_bps_i64: i64,
    max_quote_age: Duration,
    /// Already capped against both the family default and any
    /// venue-reported `tickSize` at construction time, so no further
    /// `min(...)` is needed at opportunity-build time. May be raised lazily
    /// (never above `max_price_scale`) once a live price reveals the symbol
    /// needs finer precision — see `on_market_event`.
    price_scale: u32,
    /// Hard ceiling for `price_scale`: the venue-reported `tickSize` ∩ family
    /// cap. The lazy price-magnitude upgrade never raises `price_scale` above
    /// this, so live `PRICE_FILTER`s (`-1111: too much precision`) always hold.
    max_price_scale: u32,
    trade_size: Decimal,
    trade_notional_usd: Option<Decimal>,
    /// Same story as `price_scale` — pre-capped against the family
    /// default and the strictest `stepSize` reported by any venue that
    /// trades this symbol.
    quantity_scale: u32,
    /// Pre-resolved MIN_NOTIONAL floor in quote currency. Equals the
    /// venue-reported `minNotional` when available (taking the max across
    /// venues), otherwise the family default from
    /// [`crate::config::venue_min_notional_quote`].
    min_notional: Decimal,
    /// Pre-resolved minimum order quantity in base currency, derived
    /// from `LOT_SIZE.minQty` (Binance) or `minSz` (OKX). Only set when
    /// at least one venue reported it — `None` means no per-qty floor.
    min_qty: Option<Decimal>,
    slippage_tolerance_bps: Decimal,
}

#[derive(Debug, Clone)]
struct QuoteLevel {
    quote: Quote,
    bid_ticks: i64,
    ask_ticks: i64,
    /// When this venue's top-of-book *price* (bid/ask ticks) last actually
    /// changed — carried forward across ticks that re-broadcast the same
    /// price. `observed_at` only tells us when we last *received* a quote;
    /// this tells us when the price last *moved*. A large gap here is the
    /// signature of a thin / heartbeating feed (a stale market masquerading
    /// as fresh), which produces phantom, persistent cross-venue gaps.
    price_changed_at: Instant,
    /// EWMA of this venue's mid-price move rate, in bps per second — the live
    /// volatility measure behind the adaptive slippage cushion. Updated on
    /// every `upsert` from the previous level's mid + observation time
    /// (calm/heartbeat re-quotes pull it toward zero). Starts at zero for the
    /// venue's first quote, so a symbol behaves exactly as before until it
    /// has demonstrated real movement.
    vol_bps_per_sec: Decimal,
    /// True when this leg's venue trades a derivative market (perp/futures)
    /// rather than spot. Stamped at quote intake from the venue set the
    /// aggregator is built with. A derivative leg is excluded from instant
    /// taker/maker pairing and from the outlier-gate consensus: its gap vs
    /// spot is the *basis* (funding-compensated, realized only at
    /// convergence), so "arbitraging" it books unrealizable profit — and its
    /// legitimately-offset mid would drag the consensus median that polices
    /// the true spot venues. Basis capture belongs to the carry strategy.
    is_derivative: bool,
}

impl QuoteLevel {
    /// The volatility term of the effective slippage cushion: enough bps to
    /// cover [`VOL_CUSHION_WINDOW_SECS`] of this venue's measured move rate,
    /// capped at [`VOL_CUSHION_MAX_BPS`]. Zero on a calm book — the static
    /// family floor then binds, exactly the pre-adaptive behaviour.
    fn vol_cushion_bps(&self) -> Decimal {
        (self.vol_bps_per_sec * VOL_CUSHION_WINDOW_SECS).min(VOL_CUSHION_MAX_BPS)
    }
}

/// Record of the last time a given arb path fired, for the per-path
/// re-fire gate. Couples the wall-clock instant with the exact top-of-book
/// *prices* (buy leg's ask, sell leg's bid) traded at that fire so the engine
/// can tell a genuinely new edge from the same one re-detected on a
/// thin/heartbeating feed.
#[derive(Debug, Clone, Copy)]
struct LastFire {
    at: Instant,
    /// `(buy ask price, sell bid price)` at the last fire. The re-fire gate
    /// requires the combined bps move of these two touches to exceed
    /// [`REFIRE_MIN_MOVE_BPS`] before the path may fire again; a smaller move is
    /// the same opportunity re-quoted, not a fresh one. Each leg is `Option`
    /// purely for defensiveness — both are always present when a fire is recorded.
    fire_prices: (Option<Decimal>, Option<Decimal>),
}

impl Aggregator {
    /// Build without venue-reported filters — falls back to the
    /// family-default caps in [`crate::config`]. Kept for tests and any
    /// caller that doesn't have a populated filter map.
    pub fn new(configs: Vec<SymbolConfig>) -> Self {
        Self::with_effective_filters(configs, HashMap::new())
    }

    /// Build with per-symbol filters merged from each venue's
    /// `exchangeInfo` / `instruments` endpoint. The merged values
    /// override the family-default caps in [`crate::config`] when
    /// stricter — the caps still apply as an additional safety net for
    /// symbols where no venue reported.
    pub fn with_effective_filters(
        configs: Vec<SymbolConfig>,
        effective_filters: HashMap<Symbol, SymbolFilters>,
    ) -> Self {
        let configs = configs
            .into_iter()
            .map(|config| {
                let family_price_cap = venue_max_price_scale(&config.symbol.0);
                let family_qty_cap = venue_max_quantity_scale(&config.symbol.0);
                let family_min_notional = venue_min_notional_quote(&config.symbol.0);
                // Strictness chain: user-configured scale ∩ family cap ∩
                // venue-reported cap. The venue cap is `u32::MAX` when the
                // adapter didn't return filters, which collapses to a no-op
                // under `min`.
                let (venue_price_scale, venue_qty_scale, venue_min_notional, venue_min_qty) =
                    match effective_filters.get(&config.symbol) {
                        Some(filters) => (
                            filters.price_scale,
                            filters.quantity_scale,
                            filters.min_notional,
                            filters.min_qty,
                        ),
                        None => (u32::MAX, u32::MAX, None, None),
                    };
                // Hard ceiling for the symbol's price precision: the family cap
                // ∩ the venue-reported tickSize. The configured scale is capped
                // here, and the lazy magnitude-upgrade in `on_market_event`
                // never raises `price_scale` above it.
                let max_price_scale = family_price_cap.min(venue_price_scale);
                let runtime = RuntimeSymbolConfig {
                    symbol: config.symbol.clone(),
                    min_edge_bps_i64: decimal_to_i64(config.min_edge_bps),
                    max_quote_age: config.max_quote_age,
                    price_scale: config.price_scale.min(max_price_scale),
                    max_price_scale,
                    trade_size: config.trade_size,
                    trade_notional_usd: config.trade_notional_usd,
                    quantity_scale: config
                        .quantity_scale
                        .min(family_qty_cap)
                        .min(venue_qty_scale),
                    // Family default acts as a floor — even if a venue
                    // reports `$0.01` (or doesn't report at all), we won't
                    // submit below the conservative family minimum.
                    min_notional: venue_min_notional
                        .map(|v| v.max(family_min_notional))
                        .unwrap_or(family_min_notional),
                    min_qty: venue_min_qty,
                    slippage_tolerance_bps: config.slippage_tolerance_bps,
                };
                (runtime.symbol.clone(), runtime)
            })
            .collect();

        Self {
            configs,
            books: HashMap::new(),
            cooldowns: HashMap::new(),
            cooldown: Duration::from_millis(500),
            fill_dwells: HashMap::new(),
            post_fill_dwell: POST_FILL_DWELL,
            in_flight: HashMap::new(),
            execution_style: ExecutionStyle::Taker,
            maker_fees_bps: HashMap::new(),
            maker_improve_ticks: 0,
            nearmiss_last_log: None,
            stale_last_log: None,
            nearmiss_last_record: HashMap::new(),
            pending_near_miss: None,
            book_state_last_record: HashMap::new(),
            triangles: Vec::new(),
            gas_costs_usd: Arc::new(std::sync::RwLock::new(HashMap::new())),
            edge_sizing_max_multiplier: Decimal::ONE,
            derivative_venues: HashSet::new(),
            delayed_exit: DelayedExitConfig::default(),
            delayed_persistence: HashMap::new(),
        }
    }

    /// Enable intentional delayed exits. The config defaults disabled because
    /// this is a directional position, unlike a simultaneous arbitrage pair.
    pub fn with_delayed_exit_config(mut self, config: DelayedExitConfig) -> Self {
        self.delayed_exit = config;
        self
    }

    /// Opt into edge-proportional sizing: opportunities whose net edge is N×
    /// their entry bar ask for up to `min(N, max_multiplier)` × the base
    /// notional (still clamped by depth / filters / risk caps downstream).
    /// `≤ 1` keeps flat sizing. Builder-chained from `app.rs`/`backtest.rs`
    /// off `ExecutionConfig::edge_sizing_max_multiplier`.
    pub fn with_edge_sizing_max_multiplier(mut self, max_multiplier: Decimal) -> Self {
        self.edge_sizing_max_multiplier = max_multiplier;
        self
    }

    /// Name the venues whose market is a derivative (perp/futures) so their
    /// legs are kept out of instant taker/maker pairing and the outlier
    /// consensus — a derivative's gap vs spot is basis, not capturable-now
    /// edge (see [`QuoteLevel::is_derivative`]). Pass an empty set to allow
    /// derivative pairing (the `allow_derivative_instant_arb` escape hatch).
    /// Builder-chained from app.rs.
    pub fn with_derivative_venues(mut self, venues: HashSet<ExchangeId>) -> Self {
        self.derivative_venues = venues;
        self
    }

    /// Opt this aggregator into triangular detection. `triangles` are the cycle
    /// definitions; `style` should be [`ExecutionStyle::Triangular`] for them to
    /// be evaluated. Builder-chained from `app.rs`. A no-op for other styles.
    pub fn with_triangles(mut self, style: ExecutionStyle, triangles: Vec<TriangleConfig>) -> Self {
        self.execution_style = style;
        self.triangles = triangles;
        self
    }

    /// Drain the near-miss captured on the most recent `on_market_event`, if
    /// any. The caller pushes it to the dashboard's Redis list. Returns `None`
    /// when the last tick emitted an opportunity or its near-miss was throttled.
    /// Whether the book-state fallback may be recorded for `symbol` again.
    fn book_state_due(&self, symbol: &Symbol, now: Instant) -> bool {
        self.book_state_last_record
            .get(symbol)
            .map_or(true, |last| now.duration_since(*last) >= BOOK_STATE_RECORD_EVERY)
    }

    pub fn take_near_miss(&mut self) -> Option<NearMiss> {
        self.pending_near_miss.take()
    }

    /// Seed the per-venue gas costs (quote currency / fill) for the CEX↔DEX
    /// path with the static `gas_cost_usd` estimates. A no-op for pure-CEX
    /// profiles (empty map). Builder-chained from app.rs. The gas oracle later
    /// overwrites these entries in place with live values via the shared handle
    /// from [`Self::gas_costs_handle`].
    pub fn with_gas_costs(self, gas_costs_usd: HashMap<ExchangeId, Decimal>) -> Self {
        if let Ok(mut guard) = self.gas_costs_usd.write() {
            *guard = gas_costs_usd;
        }
        self
    }

    /// A clonable handle to the shared live gas-cost map, for
    /// [`crate::gas_oracle::spawn_gas_oracle`] to update from a background task.
    pub fn gas_costs_handle(&self) -> GasCostMap {
        Arc::clone(&self.gas_costs_usd)
    }

    /// Opt this aggregator into maker-then-hedge detection. `style` comes
    /// from `ExecutionConfig::execution_style`; `maker_fees_bps` mirrors the
    /// taker fee map but with each venue's maker rate. A no-op for
    /// `ExecutionStyle::Taker`. Returns `self` for builder-style chaining
    /// from `app.rs`.
    pub fn with_maker_config(
        mut self,
        style: ExecutionStyle,
        maker_fees_bps: HashMap<ExchangeId, i64>,
    ) -> Self {
        self.execution_style = style;
        self.maker_fees_bps = maker_fees_bps;
        self
    }

    /// Set how many ticks a resting maker order is posted inside the touch for
    /// queue priority (see [`ExecutionConfig::maker_improve_ticks`]). Mirrors
    /// `with_maker_config` for builder-style wiring from `app.rs` / the
    /// backtester. 0 (the default) rests at the touch.
    pub fn with_maker_improve_ticks(mut self, ticks: u32) -> Self {
        self.maker_improve_ticks = ticks;
        self
    }

    /// Override the per-path cooldown. The backtester sets this to
    /// `Duration::ZERO` because it enforces a *recorded-time* cooldown instead —
    /// the wall-clock cooldown is meaningless when a replay processes hours of
    /// data in seconds.
    pub fn set_cooldown(&mut self, cooldown: Duration) {
        self.cooldown = cooldown;
    }

    /// Override the post-fill dwell (defaults to [`POST_FILL_DWELL`]). Exists
    /// so tests can isolate the dwell timer from the price-move half of the
    /// post-fill gate.
    pub fn set_post_fill_dwell(&mut self, dwell: Duration) {
        self.post_fill_dwell = dwell;
    }

    /// Feed an execution result back into the detector. Any outcome that
    /// actually consumed book liquidity (at least one leg filled) arms the
    /// post-fill dwell for its path: the path may not re-fire until
    /// [`POST_FILL_DWELL`] has elapsed AND the touch has genuinely moved off
    /// the prices this fill traded against. Outcomes that filled nothing
    /// (`Skipped`, `Failed`) change nothing — the book was never touched, so
    /// the ordinary cooldown/move gates remain the right bar. Called from the
    /// app's feedback loop; the backtester intentionally does not call this.
    pub fn on_execution_feedback(&mut self, feedback: &ExecutionFeedback) {
        let key = (
            feedback.path.symbol.clone(),
            feedback.path.buy_exchange.clone(),
            feedback.path.sell_exchange.clone(),
        );
        // The execution is done (whatever the outcome), so this path is no
        // longer in flight — clear the guard regardless of status so a
        // skipped/failed attempt doesn't leave the path blocked until the
        // safety timeout.
        self.in_flight.remove(&key);

        match feedback.status {
            ExecutionStatus::Success
            | ExecutionStatus::BuyOnlyHedged
            | ExecutionStatus::SellOnlyHedged
            | ExecutionStatus::BuyOnlyHeld => {}
            // Nothing filled — the book was never touched, so no post-fill
            // dwell. The ordinary cooldown/move gates remain the right bar.
            ExecutionStatus::Skipped | ExecutionStatus::Failed => return,
        }
        // Anchor on the detection-time touch (the ask we bought against, the
        // bid we sold into) — the same basis the re-fire gate compares future
        // touches to. Executed prices carry the slippage cushion and would
        // skew the "has the book moved" comparison.
        let fire_prices = (
            Some(feedback.trade.buy_price),
            Some(feedback.trade.sell_price),
        );
        self.fill_dwells.insert(
            key,
            LastFire {
                at: Instant::now(),
                fire_prices,
            },
        );
    }

    pub fn on_market_event(
        &mut self,
        event: MarketEvent,
        fees_bps: &HashMap<ExchangeId, i64>,
        path_stats: &HashMap<PathKey, PathStats>,
        scoring: &ScoringConfig,
    ) -> Option<ArbOpportunity> {
        let quote = event.quote;
        let symbol = quote.symbol.clone();
        let exchange = quote.exchange.clone();

        // Auto-correct a price_scale too coarse for this symbol's price magnitude.
        // Raise toward the venue/family ceiling from the live price — never above it,
        // so live PRICE_FILTERs hold. Monotonic; on a change, drop the symbol's book
        // so its tick index rebuilds at one consistent scale.
        if let Some(target) = self.configs.get(&symbol).map(|cfg| {
            let reference_price = if crate::config::is_stable_pair(&symbol.0) {
                Decimal::ONE
            } else {
                quote.best_ask
            };
            cfg.price_scale
                .max(min_price_scale_for(reference_price).min(cfg.max_price_scale))
        }) {
            if let Some(cfg) = self.configs.get_mut(&symbol) {
                if target > cfg.price_scale {
                    cfg.price_scale = target;
                    self.books.remove(&symbol);
                }
            }
        }

        let config = self.configs.get(&symbol)?;
        // Upsert the incoming quote under a *short-lived* mutable borrow of
        // `self.books`, so the triangular path below can read across all
        // symbols' books without a conflicting outstanding `&mut`.
        {
            let level = QuoteLevel {
                bid_ticks: decimal_price_to_ticks(quote.best_bid, config.price_scale)?,
                ask_ticks: decimal_price_to_ticks(quote.best_ask, config.price_scale)?,
                // Seed with the receive time; `upsert` carries forward the prior
                // change time when the price is unchanged from the last tick.
                price_changed_at: quote.observed_at,
                // Seed at zero; `upsert` computes the EWMA from the previous
                // level's mid + observation time.
                vol_bps_per_sec: Decimal::ZERO,
                is_derivative: self.derivative_venues.contains(&exchange),
                quote,
            };
            self.books
                .entry(symbol.clone())
                .or_default()
                .upsert(exchange.clone(), level);
        }

        let now = Instant::now();

        // Triangular detection is a self-contained path: it reads the three
        // legs' top-of-book across symbols on a single venue and never uses the
        // 2-leg `book`/`latest` machinery below. Dispatch here while no `&mut`
        // borrow of `self.books` is outstanding.
        if matches!(self.execution_style, ExecutionStyle::Triangular) {
            return detect_triangular(
                &self.books,
                &self.triangles,
                &self.configs,
                fees_bps,
                now,
                scoring,
                self.cooldown,
                &mut self.cooldowns,
                &mut self.nearmiss_last_record,
                &mut self.pending_near_miss,
            );
        }

        // 2-leg path: re-borrow the current symbol's book immutably.
        let book = self.books.get(&symbol)?;
        let latest = book.quotes.get(&exchange)?;
        if latest.quote.observed_at.elapsed() > config.max_quote_age {
            // Upstream of every near-miss scan, so a symbol whose quotes
            // consistently arrive later than its freshness budget produced no
            // row of any kind - the pair simply never appeared, while pairs
            // that happened to arrive in time did. That is not something an
            // operator can infer from an empty list, so say it.
            if self.book_state_due(&symbol, now) {
                self.book_state_last_record.insert(symbol.clone(), now);
                self.pending_near_miss = Some(book_state_nearmiss(
                    book,
                    config,
                    latest,
                    self.execution_style,
                    Some(
                        "quotes arriving slower than this symbol's freshness budget \
                         (raise max_quote_age or poll this venue faster)",
                    ),
                ));
            }
            return None;
        }

        // Throttled staleness diagnostic: name any venue leg we're excluding
        // as frozen/off-peg and how long its price has been stuck. This is the
        // proof that a persistent phantom gap is a dead feed (e.g. a thin
        // venue heartbeating a stale stablecoin quote) rather than real edge.
        let stale_due = self
            .stale_last_log
            .map_or(true, |last| now.duration_since(last) >= STALE_LOG_EVERY);
        if stale_due {
            let flagged: Vec<(String, &'static str, u64)> = book
                .quotes
                .iter()
                .filter(|(_, level)| level.quote.observed_at.elapsed() <= config.max_quote_age)
                .filter_map(|(venue, level)| {
                    leg_untradeable_reason(
                        level,
                        &config.symbol,
                        frozen_after(config.max_quote_age),
                    )
                    .map(|reason| {
                        (
                            venue.0.clone(),
                            reason,
                            level.price_changed_at.elapsed().as_millis() as u64,
                        )
                    })
                })
                .collect();
            if !flagged.is_empty() {
                self.stale_last_log = Some(now);
                for (venue, reason, unchanged_ms) in &flagged {
                    tracing::info!(
                        symbol = %config.symbol,
                        venue = %venue,
                        reason,
                        price_unchanged_ms = unchanged_ms,
                        "excluding leg from arbitrage (a phantom-gap source, not real edge)"
                    );
                }
            }
        }

        // Snapshot the live gas-cost map once for this tick — the gas oracle
        // updates it from a background task, so we take a cheap read-lock clone
        // (a handful of venue entries) rather than holding the lock across the
        // opportunity-construction calls below.
        let gas_costs_usd = self
            .gas_costs_usd
            .read()
            .map(|guard| guard.clone())
            .unwrap_or_default();

        let opportunity = match self.execution_style {
            // Triangular is fully handled by the early return above; this 2-leg
            // dispatch is only reached for Taker/Maker. Defensive arm in case
            // the early return is ever refactored away.
            ExecutionStyle::Triangular => return None,
            // Carry is a long-lived position strategy driven by `crate::carry`
            // + the position manager, not the instant two-leg pair dispatch.
            ExecutionStyle::Carry => return None,
            ExecutionStyle::Taker => {
                // Cross-venue outlier gate: if the just-updated venue itself sits
                // well off the fresh-venue consensus it's a bad-data feed (still
                // re-pricing, but structurally skewed), so any edge measured
                // against it is phantom. Drop the tick entirely. Stands down with
                // fewer than 3 fresh venues — see `consensus_mid`.
                let venue_is_outlier =
                    book.is_outlier_venue(&exchange, config.max_quote_age);
                // A derivative (perp/futures) leg never forms an instant pair:
                // its gap vs spot is basis, not capturable-now edge. The
                // counterparty search below also filters derivative levels, so
                // between the two checks no pair can include one.
                if latest.is_derivative {
                    return None;
                }
        // Repeg/grid mode is intentionally directional: it buys at a support wall and
        // exits later near resistance.  Do not let the normal cross-venue taker path
        // turn it into immediate arbitrage before the grid opportunity is evaluated.
        let stablecoin_grid_only = crate::config::is_stable_pair(&config.symbol.0)
            && self.delayed_exit.stablecoin_repeg_enabled;
        let immediate = (!stablecoin_grid_only && !venue_is_outlier).then(|| {
                    best_candidate(
                        [
                            book.best_bid_excluding(&exchange, config.max_quote_age)
                                .and_then(|best_bid| {
                                    build_opportunity(
                                        latest,
                                        best_bid,
                                        config,
                                        fees_bps,
                                        &gas_costs_usd,
                                        now,
                                        path_stats,
                                        scoring,
                                        self.edge_sizing_max_multiplier,
                                    )
                                }),
                            book.best_ask_excluding(&exchange, config.max_quote_age)
                                .and_then(|best_ask| {
                                    build_opportunity(
                                        best_ask,
                                        latest,
                                        config,
                                        fees_bps,
                                        &gas_costs_usd,
                                        now,
                                        path_stats,
                                        scoring,
                                        self.edge_sizing_max_multiplier,
                                    )
                                }),
                        ]
                        .into_iter(),
                    )
                }).flatten();
                match immediate {
                    Some(opportunity) => opportunity,
                    None => {
                        // No taker pair cleared the gates. Periodically capture
                        // the closest miss for the dashboard so the operator can
                        // see *why* this pair isn't trading (gross gap, fees, and
                        // how far short of the bar it fell). Throttled per-symbol.
                        let due = self.nearmiss_last_record.get(&symbol).map_or(true, |last| {
                            now.duration_since(*last) >= NEARMISS_RECORD_EVERY
                        });
                        let slippage_bps = config
                            .slippage_tolerance_bps
                            .round_dp(0)
                            .to_i64()
                            .unwrap_or(0);
                        // A grid bot is not running the cross-venue pair path,
                        // so a cross-venue near-miss would describe a trade it
                        // will never take. Report the grid's own gate instead
                        // (captured below, once the delayed path has run).
                        if due && !stablecoin_grid_only {
                            // Taker eats slippage on *both* IOC legs, so the
                            // breakeven bar is 2× the cushion (mirrors the gate
                            // in `build_opportunity`).
                            let breakeven_bps = if scoring.require_breakeven_edge {
                                2 * slippage_bps
                            } else {
                                0
                            };
                            if let Some(miss) = best_taker_nearmiss(
                                book,
                                config,
                                fees_bps,
                                &gas_costs_usd,
                                config.min_edge_bps_i64,
                                slippage_bps,
                                breakeven_bps,
                            ) {
                                self.nearmiss_last_record.insert(symbol.clone(), now);
                                self.pending_near_miss = Some(miss);
                            }
                        }
                        if !self.delayed_exit.enabled
                            && !self.delayed_exit.stablecoin_repeg_enabled
                        {
                            // No delayed path to fall through to. If the scan
                            // above also found nothing, say why rather than
                            // returning in silence.
                            if self.pending_near_miss.is_none()
                                && self.book_state_due(&symbol, now)
                            {
                                self.book_state_last_record.insert(symbol.clone(), now);
                                self.pending_near_miss = Some(book_state_nearmiss(
                                    book,
                                    config,
                                    latest,
                                    ExecutionStyle::Taker,
                                    None,
                                ));
                            }
                            return None;
                        }
                        match build_delayed_opportunity(
                            book,
                            latest,
                            config,
                            fees_bps,
                            &self.maker_fees_bps,
                            &gas_costs_usd,
                            now,
                            &self.delayed_exit,
                            &mut self.delayed_persistence,
                            path_stats,
                            scoring,
                        ) {
                            Ok(opportunity) => opportunity,
                            Err(rejected) => {
                                // The single-venue grid's only voice. Without
                                // this the bot is silent for days whether the
                                // market never dipped or the config can never
                                // fire, and those need different answers.
                                if due && stablecoin_grid_only {
                                    self.nearmiss_last_record.insert(symbol.clone(), now);
                                    self.pending_near_miss = Some(rejected.into_near_miss(
                                        config,
                                        latest,
                                        slippage_bps,
                                        scoring.require_breakeven_edge,
                                    ));
                                }
                                return None;
                            }
                        }
                    }
                }
            }
            ExecutionStyle::Maker => {
                // The stablecoin grid is *already* a maker strategy: it enters
                // with a post-only bid and (optionally) exits with a resting
                // sell. Routing a maker-style profile exclusively through
                // maker-then-hedge meant an operator who enabled the grid on a
                // maker bot got a bot that could never run it — no trades and,
                // because the maker near-miss scan also needs a cross-venue
                // pair, no near-misses either. Run the grid here too.
                let stablecoin_grid_only = crate::config::is_stable_pair(&config.symbol.0)
                    && self.delayed_exit.stablecoin_repeg_enabled;
                if stablecoin_grid_only {
                    let slippage_bps = config
                        .slippage_tolerance_bps
                        .round_dp(0)
                        .to_i64()
                        .unwrap_or(0);
                    let due = self.nearmiss_last_record.get(&symbol).map_or(true, |last| {
                        now.duration_since(*last) >= NEARMISS_RECORD_EVERY
                    });
                    match build_delayed_opportunity(
                        book,
                        latest,
                        config,
                        fees_bps,
                        &self.maker_fees_bps,
                        &gas_costs_usd,
                        now,
                        &self.delayed_exit,
                        &mut self.delayed_persistence,
                        path_stats,
                        scoring,
                    ) {
                        Ok(opportunity) => opportunity,
                        Err(rejected) => {
                            if due {
                                self.nearmiss_last_record.insert(symbol.clone(), now);
                                self.pending_near_miss = Some(rejected.into_near_miss(
                                    config,
                                    latest,
                                    slippage_bps,
                                    scoring.require_breakeven_edge,
                                ));
                            }
                            return None;
                        }
                    }
                } else {
                    match best_maker_opportunity(
                        book,
                        config,
                        fees_bps,
                        &self.maker_fees_bps,
                        &gas_costs_usd,
                        now,
                        path_stats,
                        scoring,
                        self.maker_improve_ticks,
                        self.edge_sizing_max_multiplier,
                    ) {
                        Some(opportunity) => opportunity,
                        None => {
                            // Nothing cleared the gate. Periodically surface the
                            // *closest* gap we saw so the operator can tell whether
                            // the pair ever approaches the bar (→ tune fees/edge)
                            // or never does (→ wrong pair). Throttled to once per
                            // 15s across all symbols to keep the hot path quiet.
                            // Maker leg only eats slippage on the hedge, so the
                            // breakeven bar is 1× the cushion (mirrors the maker gate).
                            let slippage_bps = config
                                .slippage_tolerance_bps
                                .round_dp(0)
                                .to_i64()
                                .unwrap_or(0);
                            let breakeven_bps = if scoring.require_breakeven_edge {
                                slippage_bps
                            } else {
                                0
                            };
                            let log_due = self
                                .nearmiss_last_log
                                .map_or(true, |last| now.duration_since(last) >= NEARMISS_LOG_EVERY);
                            let record_due =
                                self.nearmiss_last_record.get(&symbol).map_or(true, |last| {
                                    now.duration_since(*last) >= NEARMISS_RECORD_EVERY
                                });
                            if log_due || record_due {
                                if let Some(miss) = best_maker_nearmiss(
                                    book,
                                    config,
                                    fees_bps,
                                    &self.maker_fees_bps,
                                    config.min_edge_bps_i64,
                                    slippage_bps,
                                    breakeven_bps,
                                ) {
                                    if log_due {
                                        self.nearmiss_last_log = Some(now);
                                        tracing::info!(
                                            symbol = %config.symbol,
                                            best_gross_gap_bps = miss.gross_spread_bps,
                                            best_net_edge_bps = miss.net_edge_bps,
                                            required_min_edge_bps = config.min_edge_bps_i64,
                                            short_by_bps = miss.short_by_bps,
                                            buy = %miss.buy_exchange,
                                            sell = %miss.sell_exchange,
                                            "maker near-miss: best cross-venue gap fell short of the edge bar (no trade)"
                                        );
                                    }
                                    if record_due {
                                        self.nearmiss_last_record.insert(symbol.clone(), now);
                                        self.pending_near_miss = Some(miss);
                                    }
                                }
                            }
                            // The maker scan needs a cross-venue pair too, so it
                            // goes quiet on a one-venue book. Never return without
                            // an answer.
                            if self.pending_near_miss.is_none()
                                && self.book_state_due(&symbol, now)
                            {
                                self.book_state_last_record.insert(symbol.clone(), now);
                                self.pending_near_miss = Some(book_state_nearmiss(
                                    book,
                                    config,
                                    latest,
                                    ExecutionStyle::Maker,
                                    None,
                                ));
                            }
                            return None;
                        }
                    }
                }
            }
        };
        let cooldown_key = (
            opportunity.symbol.clone(),
            opportunity.buy_exchange.clone(),
            opportunity.sell_exchange.clone(),
        );

        // The exact top-of-book prices this fire would trade against: buy at the
        // buy leg's ask, sell at the sell leg's bid. The price-movement gate
        // below compares these against the previous fire to distinguish a fresh
        // edge from the same one re-detected on a barely-changed book.
        let fire_prices = (
            book.quotes
                .get(&opportunity.buy_exchange)
                .map(|level| level.quote.best_ask),
            book.quotes
                .get(&opportunity.sell_exchange)
                .map(|level| level.quote.best_bid),
        );

        if let Some(last) = self.cooldowns.get(&cooldown_key) {
            // Wall-clock cooldown: never re-fire a path faster than this.
            if last.at.elapsed() < self.cooldown {
                return None;
            }
            // Price-movement gate. Even once the timer lapses, refuse to
            // re-fire the *same* edge: if the two executing touches have moved
            // less than BOTH re-fire floors (bps AND ticks — see
            // `same_book_requote`) combined since the last fire, this is the
            // same opportunity re-quoted by a thin/heartbeating feed, not a new
            // one. The bps-only predecessor was defeated on low-priced symbols
            // where a single tick exceeds 2 bps. Scoped to live/paper mode
            // (`cooldown > 0`): the backtester runs with a ZERO wall-clock
            // cooldown and its own recorded-time gating, so its replay path is
            // left byte-for-byte unchanged.
            if self.cooldown > Duration::ZERO
                && same_book_requote(last.fire_prices, fire_prices, config.price_scale)
            {
                return None;
            }
        }

        // Post-fill dwell: a path whose last trade actually FILLED is barred
        // until the dwell lapses, and after that until the touch has genuinely
        // moved off the prices we filled at. This is the market impact paper
        // mode lacks — without it one persistent displayed dislocation is
        // harvested as a "new" profitable trade every cooldown (the WLD/ENA
        // burst pattern that inflated weekly paper P&L). Live, it also stops
        // the bot from immediately re-chasing a book its own fill just moved.
        // Same live/paper scoping; `fill_dwells` is only ever armed by
        // execution feedback, which the backtester doesn't wire up.
        if self.cooldown > Duration::ZERO {
            if let Some(fill) = self.fill_dwells.get(&cooldown_key) {
                if fill.at.elapsed() < self.post_fill_dwell
                    || same_book_requote(fill.fire_prices, fire_prices, config.price_scale)
                {
                    return None;
                }
            }
        }

        // In-flight guard: the executor runs paths concurrently, so a path that
        // was just emitted may still be executing when the next tick arrives.
        // The post-fill dwell above can't stop the duplicate because it only
        // arms once the fill's feedback returns — which, for a maker leg that
        // rests up to its TTL, is seconds later. Bar the path until its
        // outstanding execution reports back (or the safety timeout lapses).
        // Live scoping only (`cooldown > 0`); the backtester wires no feedback
        // so this map would never clear.
        if self.cooldown > Duration::ZERO {
            if let Some(emitted_at) = self.in_flight.get(&cooldown_key) {
                if emitted_at.elapsed() < IN_FLIGHT_TIMEOUT {
                    return None;
                }
            }
        }

        self.cooldowns.insert(
            cooldown_key.clone(),
            LastFire {
                at: now,
                fire_prices,
            },
        );
        if self.cooldown > Duration::ZERO {
            self.in_flight.insert(cooldown_key, now);
        }

        // Freshness diagnostic on the emitted opportunity: show each leg's age
        // and how long its price has been unchanged. A leg whose price has sat
        // still for seconds while "producing" an edge is a stale/thin feed, not
        // a live market — the persistent one-directional gap that looks like
        // free money but isn't.
        if let (Some(buy_level), Some(sell_level)) = (
            book.quotes.get(&opportunity.buy_exchange),
            book.quotes.get(&opportunity.sell_exchange),
        ) {
            tracing::info!(
                symbol = %opportunity.symbol,
                buy = %opportunity.buy_exchange,
                sell = %opportunity.sell_exchange,
                net_edge_bps = %opportunity.net_edge_bps,
                gross_spread_bps = %opportunity.gross_spread_bps,
                buy_quote_age_ms = buy_level.quote.observed_at.elapsed().as_millis() as u64,
                sell_quote_age_ms = sell_level.quote.observed_at.elapsed().as_millis() as u64,
                buy_price_unchanged_ms = buy_level.price_changed_at.elapsed().as_millis() as u64,
                sell_price_unchanged_ms = sell_level.price_changed_at.elapsed().as_millis() as u64,
                "opportunity emitted (check leg freshness — a price unchanged for seconds is a stale feed)"
            );
        }

        Some(opportunity)
    }
}

/// Why a delayed / stablecoin-grid entry did not form on this tick.
///
/// The grid is a *same-venue* strategy, so the cross-venue near-miss scan is
/// structurally blind to it: [`best_taker_nearmiss`] skips any pair whose two
/// legs share an exchange. Without this, a grid bot whose gates can never be
/// satisfied reports nothing at all — no trades, no near-misses, no reason —
/// and the operator cannot tell "the market never offered it" apart from "this
/// configuration is arithmetically impossible". Every rejection carries the
/// blocking gate and the numbers behind it so the dashboard can say which.
pub(crate) struct DelayedReject {
    reason: &'static str,
    /// Discount below the entry reference (the peg for the grid, the
    /// cross-venue consensus otherwise). Zero when no reference existed yet.
    discount_bps: Decimal,
    /// Discount net of the fees and cushion the strategy actually pays.
    net_edge_bps: Decimal,
    entry_fee_bps: i64,
    exit_fee_bps: i64,
    /// Cushion legs charged: 1 for the grid's resting entry, 2 for a crossing
    /// entry. Reported so the near-miss's breakeven bar is reproducible.
    cushion_legs: i64,
}

impl DelayedReject {
    /// A gate that failed before any price could be measured (strategy
    /// disabled, stale leg, no peg consensus).
    fn gate(reason: &'static str) -> Self {
        Self {
            reason,
            discount_bps: Decimal::ZERO,
            net_edge_bps: Decimal::ZERO,
            entry_fee_bps: 0,
            exit_fee_bps: 0,
            cushion_legs: 0,
        }
    }

    /// Render as a dashboard near-miss. Both legs name the same venue, which
    /// is what marks it as a same-venue grid row rather than a cross-venue
    /// pair: the grid buys a support and sells resistance on one exchange.
    fn into_near_miss(
        self,
        config: &RuntimeSymbolConfig,
        entry: &QuoteLevel,
        slippage_bps: i64,
        require_breakeven_edge: bool,
    ) -> NearMiss {
        let breakeven_bps = if require_breakeven_edge {
            slippage_bps * self.cushion_legs
        } else {
            0
        };
        let required_edge_bps = config.min_edge_bps_i64.max(breakeven_bps);
        let net_edge_bps = self.net_edge_bps.round_dp(0).to_i64().unwrap_or(0);
        NearMiss {
            symbol: config.symbol.clone(),
            execution_style: ExecutionStyle::Taker,
            buy_exchange: entry.quote.exchange.clone(),
            sell_exchange: entry.quote.exchange.clone(),
            buy_price: entry.quote.best_ask,
            // The peg is the grid's exit thesis until a live wall replaces it.
            sell_price: Decimal::ONE,
            gross_spread_bps: self.discount_bps.round_dp(0).to_i64().unwrap_or(0),
            buy_fee_bps: self.entry_fee_bps,
            sell_fee_bps: self.exit_fee_bps,
            net_edge_bps,
            min_edge_bps: config.min_edge_bps_i64,
            slippage_bps,
            breakeven_bps,
            required_edge_bps,
            short_by_bps: (required_edge_bps - net_edge_bps).max(0),
            reason: self.reason,
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn build_delayed_opportunity(
    book: &AggregatedBook,
    entry: &QuoteLevel,
    config: &RuntimeSymbolConfig,
    fees_bps: &HashMap<ExchangeId, i64>,
    maker_fees_bps: &HashMap<ExchangeId, i64>,
    gas_costs_usd: &HashMap<ExchangeId, Decimal>,
    now: Instant,
    delayed: &DelayedExitConfig,
    persistence: &mut HashMap<(Symbol, ExchangeId), u32>,
    path_stats: &HashMap<PathKey, PathStats>,
    scoring: &ScoringConfig,
) -> Result<ArbOpportunity, DelayedReject> {
    let key = (config.symbol.clone(), entry.quote.exchange.clone());
    // A failed gate invalidates the streak: persistence counts *consecutive*
    // qualifying ticks.
    let reject = |persistence: &mut HashMap<(Symbol, ExchangeId), u32>, reject: DelayedReject| {
        persistence.remove(&key);
        Err(reject)
    };

    let stablecoin_repeg = crate::config::is_stable_pair(&config.symbol.0);

    // Resolve costs up front so a rejection at *any* gate can report the fees
    // this pair actually trades at. Deferring it until after the gates meant
    // every early rejection displayed "0 + 0 bps", which on a dashboard built
    // to debug fee-sensitive spreads reads as "this venue is free" - the exact
    // opposite of the truth, and indistinguishable from a genuine zero-fee
    // promotion.
    let taker_fee_bps = fees_bps
        .get(&entry.quote.exchange)
        .copied()
        .unwrap_or_default();
    // The grid never crosses the spread on entry: `execute_stablecoin_grid`
    // places a post-only resting bid, so the entry is a maker fill by
    // construction. The exit is priced at taker because the maker exit can
    // always fall back to a taker sell. Volatile delayed entries do cross on
    // entry and keep both taker legs.
    let (entry_fee_bps, exit_fee_bps) = if stablecoin_repeg {
        (
            maker_fees_bps
                .get(&entry.quote.exchange)
                .copied()
                .unwrap_or(taker_fee_bps),
            taker_fee_bps,
        )
    } else {
        (taker_fee_bps, taker_fee_bps)
    };
    // A resting entry fills at its limit price or not at all, so only the exit
    // leg can slip. A crossing entry can slip on both.
    let cushion_legs = if stablecoin_repeg { 1i64 } else { 2 };
    let gate = |reason: &'static str| DelayedReject {
        reason,
        discount_bps: Decimal::ZERO,
        net_edge_bps: Decimal::ZERO,
        entry_fee_bps,
        exit_fee_bps,
        cushion_legs,
    };

    if (stablecoin_repeg && !delayed.stablecoin_repeg_enabled)
        || (!stablecoin_repeg && !delayed.enabled)
    {
        return reject(persistence, gate("delayed entry disabled for this pair"));
    }
    if entry.is_derivative {
        return reject(persistence, gate("derivative leg: basis is not a repeg"));
    }
    // The grid is same-venue, so it is held to the same-venue liveness rule:
    // fresh quotes, not a moving price. See `same_venue_leg_untradeable_reason`.
    let untradeable = if stablecoin_repeg {
        same_venue_leg_untradeable_reason(entry, &config.symbol)
    } else {
        leg_untradeable_reason(entry, &config.symbol, config.max_quote_age)
    };
    if entry.quote.observed_at.elapsed() > config.max_quote_age {
        return reject(persistence, gate("entry venue quote is older than the freshness budget"));
    }
    if untradeable.is_some() {
        return reject(persistence, gate("entry venue quote is untradeable (frozen or off-peg)"));
    }

    let Some(consensus_ticks) = book.consensus_mid_with_min(
        config.max_quote_age,
        delayed.stablecoin_min_consensus_venues,
    ) else {
        return reject(
            persistence,
            gate("fewer fresh venues quoting than min consensus venues"),
        );
    };
    let scale = Decimal::from(10_i64.checked_pow(config.price_scale).unwrap_or(i64::MAX));
    let consensus = Decimal::from(consensus_ticks) / scale;
    if stablecoin_repeg {
        let healthy_venue_count = book
            .quotes
            .values()
            .filter(|level| {
                !level.is_derivative
                    && level.quote.observed_at.elapsed() <= config.max_quote_age
                    && same_venue_leg_untradeable_reason(level, &config.symbol).is_none()
            })
            .count();
        let peg_deviation_bps = (consensus - Decimal::ONE).abs() * dec!(10_000);
        if healthy_venue_count < delayed.stablecoin_min_consensus_venues {
            return reject(
                persistence,
                gate("fewer fresh venues quoting than min consensus venues"),
            );
        }
        if peg_deviation_bps > delayed.stablecoin_max_consensus_deviation_bps {
            return reject(
                persistence,
                gate("consensus mid too far from peg (peg-health gate)"),
            );
        }
    }
    // What the entry is cheap *relative to* differs by strategy, and this is
    // the difference between the grid working on one venue and never firing.
    //
    // A volatile delayed entry is a dislocation trade: it is only cheap
    // because peers quote higher, so the cross-venue consensus is the
    // reference. The stablecoin grid is a peg-reversion trade on a single
    // venue - it bids a support below par and exits at resistance, and the
    // reference is the peg itself. Measured against the consensus, a pair
    // listed on one venue is its own reference: the ask is always at or above
    // the mid it just contributed, so the discount is never positive and no
    // entry can ever form regardless of configuration. The consensus stays on
    // above as the peg-health gate it is documented to be.
    let reference = if stablecoin_repeg {
        Decimal::ONE
    } else {
        consensus
    };
    let ask = entry.quote.best_ask;
    if reference <= Decimal::ZERO || ask <= Decimal::ZERO {
        return reject(persistence, gate("no usable entry price"));
    }

    let gas_bps = gas_cost_bps(gas_costs_usd, &entry.quote.exchange, config) * 2;
    let effective_slippage_bps = crate::config::effective_slippage_cushion_bps(
        &config.symbol.0,
        config.slippage_tolerance_bps,
    );
    let effective_slippage_bps = if effective_slippage_bps > Decimal::ZERO {
        effective_slippage_bps.max(entry.vol_cushion_bps())
    } else {
        effective_slippage_bps
    };

    // Reserve the future sell fee and the exit cushion now. A delayed entry
    // that only looks profitable before its exit costs is not a signal.
    let discount_bps = ((reference - ask) / reference) * dec!(10_000);
    let net_edge_of = |discount: Decimal| {
        discount
            - Decimal::from(entry_fee_bps + exit_fee_bps + gas_bps)
            - effective_slippage_bps * Decimal::from(cushion_legs)
    };
    // Carries the measured numbers into the near-miss so the dashboard can
    // report how far short the pair fell rather than just that it did.
    let measured = |reason: &'static str| DelayedReject {
        reason,
        discount_bps,
        net_edge_bps: net_edge_of(discount_bps),
        entry_fee_bps,
        exit_fee_bps,
        cushion_legs,
    };
    if ask >= reference {
        return reject(
            persistence,
            measured(if stablecoin_repeg {
                "market is at or above the peg (nothing to buy below par)"
            } else {
                "entry venue is not below the cross-venue consensus"
            }),
        );
    }

    let local_spread_bps = ((entry.quote.best_ask - entry.quote.best_bid)
        / entry.quote.best_ask)
        * dec!(10_000);
    if discount_bps < delayed.min_entry_discount_bps {
        return reject(persistence, measured("discount below the entry band"));
    }
    if discount_bps > delayed.max_entry_discount_bps {
        return reject(
            persistence,
            measured("discount above the entry band (treated as a depeg, not a dip)"),
        );
    }
    if local_spread_bps > delayed.max_local_spread_bps {
        return reject(persistence, measured("local spread wider than the limit"));
    }

    let expected_net_edge_bps = net_edge_of(discount_bps);
    if expected_net_edge_bps < Decimal::from(config.min_edge_bps_i64.max(0)) {
        return reject(
            persistence,
            measured("discount too thin to cover fees + min edge"),
        );
    }

    // Apply the same learned route-quality gate as immediate arbitrage. A
    // delayed entry is keyed as (symbol, venue, venue), matching the feedback
    // emitted when the later same-venue sell resolves the position.
    let path_key = PathKey {
        symbol: config.symbol.clone(),
        buy_exchange: entry.quote.exchange.clone(),
        sell_exchange: entry.quote.exchange.clone(),
    };
    if let Some(stats) = path_stats.get(&path_key) {
        if !crate::scoring::passes_path_gate(stats, scoring, expected_net_edge_bps) {
            return reject(
                persistence,
                measured("path gate: this route's own history is losing"),
            );
        }
    }

    let seen = persistence.entry(key).or_default();
    *seen = seen.saturating_add(1);
    if *seen < delayed.persistence_ticks.max(1) {
        // The streak is building, so this is *not* a rejection — leave the
        // counter intact rather than routing through `reject`.
        return Err(measured("edge cleared — waiting for the persistence streak"));
    }
    // Consume the persistence streak on emission. The ordinary cooldown and
    // held-position cap provide the next layers of duplicate-entry control.
    *seen = 0;

    // Directional entries never scale up with edge: use the profile's base
    // notional and clamp only to executable ask depth and venue filters.
    let desired_qty = match config.trade_notional_usd {
        Some(notional) if ask > Decimal::ZERO => notional / ask,
        _ => config.trade_size,
    };
    let desired_qty = if stablecoin_repeg {
        desired_qty / Decimal::from(delayed.stablecoin_grid_levels.max(2) as u64)
    } else {
        desired_qty
    };
    let quantity = desired_qty.min(entry.quote.ask_size).round_dp_with_strategy(
        config.quantity_scale,
        rust_decimal::RoundingStrategy::ToZero,
    );
    if quantity <= Decimal::ZERO
        || config.min_qty.map(|minimum| quantity < minimum).unwrap_or(false)
        || quantity * ask < config.min_notional
    {
        return Err(measured(
            "edge cleared — blocked by size (top-book depth, min qty or min notional)",
        ));
    }

    Ok(ArbOpportunity {
        symbol: config.symbol.clone(),
        buy_exchange: entry.quote.exchange.clone(),
        // The held-position manager exits on the same venue. Keeping both ids
        // equal also gives delayed entries their own same-venue cooldown key.
        sell_exchange: entry.quote.exchange.clone(),
        buy_price: ask,
        // Pre-trade exit reference. The grid overwrites both prices from the
        // live walls once it has a book; until then the peg is its thesis.
        sell_price: reference,
        quantity,
        gross_spread_bps: discount_bps.round_dp(2),
        net_edge_bps: expected_net_edge_bps.round_dp(2),
        buy_fee_bps: Decimal::from(entry_fee_bps),
        sell_fee_bps: Decimal::from(exit_fee_bps),
        slippage_tolerance_bps: effective_slippage_bps,
        max_quote_age: config.max_quote_age,
        price_scale: config.price_scale,
        detected_at: now,
        db_id: None,
        plan: if stablecoin_repeg {
            ExecutionPlan::StablecoinRepeg {
                grid_levels: delayed.stablecoin_grid_levels.clamp(2, 4),
                wall_multiple: delayed.stablecoin_wall_multiple.max(Decimal::ONE),
                min_wall_notional: delayed.stablecoin_min_wall_notional.max(Decimal::ZERO),
                resting_ttl_secs: delayed.stablecoin_grid_order_ttl_secs.max(1),
            }
        } else {
            ExecutionPlan::BuyAndHold
        },
    })
}

#[allow(clippy::too_many_arguments)]
fn build_opportunity(
    buy_quote: &QuoteLevel,
    sell_quote: &QuoteLevel,
    config: &RuntimeSymbolConfig,
    fees_bps: &HashMap<ExchangeId, i64>,
    gas_costs_usd: &HashMap<ExchangeId, Decimal>,
    now: Instant,
    path_stats: &HashMap<PathKey, PathStats>,
    scoring: &ScoringConfig,
    edge_sizing_max_multiplier: Decimal,
) -> Option<ArbOpportunity> {
    if buy_quote.ask_ticks <= 0 || sell_quote.bid_ticks <= 0 {
        return None;
    }

    // Cheapest, most-rejecting gate first. The vast majority of ticks don't
    // cross at all, so bail on the bare price comparison before paying for the
    // `leg_untradeable_reason` checks (elapsed() + stable-pair scan) below —
    // both rejections return None, so the order is behavior-neutral.
    //
    // Gross spread from the real Decimal touches, NOT the quantized `*_ticks`.
    // Tick counts lose resolution for low-priced / coarse-scale assets — a
    // ~$0.10 symbol at price_scale 2 is only ~10 ticks, so a 1-tick gap
    // misreports as ~1000 bps, which would both misgate the trade and show a
    // garbage edge on the dashboard. Mirrors `build_maker_candidate`. The
    // `*_ticks` checked above still guard quote validity and drive book order.
    let buy_price = buy_quote.quote.best_ask;
    let sell_price = sell_quote.quote.best_bid;
    if buy_price <= Decimal::ZERO || sell_price <= buy_price {
        return None;
    }

    // Reject stale (price-frozen) or off-peg legs — the same guard the maker
    // path uses, so a garbage/testnet quote can't manufacture a taker "edge".
    let frozen = frozen_after(config.max_quote_age);
    if leg_untradeable_reason(buy_quote, &config.symbol, frozen).is_some()
        || leg_untradeable_reason(sell_quote, &config.symbol, frozen).is_some()
    {
        return None;
    }
    let gross_spread_bps_i64 = match (((sell_price - buy_price) / buy_price)
        * Decimal::from(10_000))
    .round_dp(0)
    .to_i64()
    {
        Some(value) => value,
        None => return None,
    };
    let buy_fee_bps = fees_bps
        .get(&buy_quote.quote.exchange)
        .copied()
        .unwrap_or_default();
    let sell_fee_bps = fees_bps
        .get(&sell_quote.quote.exchange)
        .copied()
        .unwrap_or_default();
    // Gas on any on-chain leg (CEX legs are 0), amortized over the notional.
    let gas_bps = gas_cost_bps(gas_costs_usd, &buy_quote.quote.exchange, config)
        + gas_cost_bps(gas_costs_usd, &sell_quote.quote.exchange, config);
    let net_edge_bps_i64 = gross_spread_bps_i64 - buy_fee_bps - sell_fee_bps - gas_bps;
    if net_edge_bps_i64 < config.min_edge_bps_i64 {
        return None;
    }

    // Effective hedge cushion: the profile's requested tolerance, floored by
    // the symbol's liquidity family. Thin/fast alts get a wider cushion so the
    // hedge IOC still crosses after a normal adverse tick in the buy→sell gap
    // (the source of stranded legs → held-position dump losses). Computed once
    // here so the breakeven gate reserves *exactly* what execution will price
    // the IOC limit with (stored on the opportunity below).
    let effective_slippage_bps = crate::config::effective_slippage_cushion_bps(
        &config.symbol.0,
        config.slippage_tolerance_bps,
    );
    // Adaptive volatility term: when either leg's venue is measurably moving,
    // the cushion must additionally cover ~half a second of that drift (the
    // hedge-race window). Calm books contribute zero, so the static family
    // floor binds exactly as before. Honors the explicit-0 opt-out the same
    // way the family floor does (an idealized-fill profile stays idealized).
    let effective_slippage_bps = if effective_slippage_bps > Decimal::ZERO {
        effective_slippage_bps.max(
            buy_quote
                .vol_cushion_bps()
                .max(sell_quote.vol_cushion_bps()),
        )
    } else {
        effective_slippage_bps
    };

    // Hard breakeven gate — see strategy.rs for the full rationale.
    // Toggleable via `ScoringConfig::require_breakeven_edge`.
    let slippage_bps_i64 = effective_slippage_bps.round_dp(0).to_i64().unwrap_or(0);
    if scoring.require_breakeven_edge && net_edge_bps_i64 < 2 * slippage_bps_i64 {
        return None;
    }

    let path_key = PathKey {
        symbol: config.symbol.clone(),
        buy_exchange: buy_quote.quote.exchange.clone(),
        sell_exchange: sell_quote.quote.exchange.clone(),
    };

    // Shared scoring / EV gate (success-rate floor + shortfall-discounted
    // expected edge) — see `scoring::passes_path_gate`.
    if let Some(stats) = path_stats.get(&path_key) {
        if !crate::scoring::passes_path_gate(stats, scoring, Decimal::from(net_edge_bps_i64)) {
            return None;
        }
    }

    // Sizing: prefer notional-mode (USD / quote-currency cap) when set so a
    // single number sensibly bounds 1 BTC ($80k), 1 ETH ($2.5k), 1 SOL ($100)
    // etc. without per-symbol tweaks. Fall back to the legacy base-asset
    // `trade_size` when notional is None for backwards compatibility.
    //
    // Edge-proportional sizing: an edge N× the entry bar (min-edge or the
    // taker 2×-cushion breakeven bar, whichever binds) asks for up to
    // `min(N, cap)` × the base size. Depth clamp + minQty/MIN_NOTIONAL below
    // and the risk controller's `max_trade_usd` still bound the result.
    let taker_entry_floor_bps = config
        .min_edge_bps_i64
        .max(if scoring.require_breakeven_edge {
            2 * slippage_bps_i64
        } else {
            0
        })
        .max(1);
    let size_multiplier = crate::config::edge_size_multiplier(
        net_edge_bps_i64,
        taker_entry_floor_bps,
        edge_sizing_max_multiplier,
    );
    let performance_multiplier = path_stats
        .get(&path_key)
        .map(|stats| crate::scoring::performance_size_multiplier(stats, scoring.warmup_attempts))
        .unwrap_or(Decimal::ONE);
    let size_multiplier = size_multiplier * performance_multiplier;
    let desired_qty = match config.trade_notional_usd {
        Some(notional) if buy_quote.quote.best_ask > Decimal::ZERO => {
            notional * size_multiplier / buy_quote.quote.best_ask
        }
        _ => config.trade_size * size_multiplier,
    };
    let unrounded = desired_qty
        .min(buy_quote.quote.ask_size)
        .min(sell_quote.quote.bid_size);
    // Round DOWN to the venue's LOT_SIZE precision. `config.quantity_scale`
    // was pre-capped in `Aggregator::with_effective_filters` against the
    // strictest `stepSize` any participating venue reported (plus the
    // family fallback), so no extra `min` is needed here.
    let quantity = unrounded.round_dp_with_strategy(
        config.quantity_scale,
        rust_decimal::RoundingStrategy::ToZero,
    );
    if quantity <= Decimal::ZERO {
        return None;
    }
    // LOT_SIZE.minQty pre-flight when a venue reported one — surfaces a
    // floor like Binance USDCUSDT's `minQty=1` before we submit.
    if let Some(min_qty) = config.min_qty {
        if quantity < min_qty {
            return None;
        }
    }
    // MIN_NOTIONAL pre-flight — reject opportunities below the venue's
    // minimum order value so we don't burn an API call on a guaranteed
    // `-1013: Filter failure: NOTIONAL` rejection.
    let notional = quantity * buy_quote.quote.best_ask;
    if notional < config.min_notional {
        return None;
    }

    Some(ArbOpportunity {
        symbol: config.symbol.clone(),
        buy_exchange: buy_quote.quote.exchange.clone(),
        sell_exchange: sell_quote.quote.exchange.clone(),
        buy_price: buy_quote.quote.best_ask,
        sell_price: sell_quote.quote.best_bid,
        quantity,
        gross_spread_bps: Decimal::from(gross_spread_bps_i64),
        net_edge_bps: Decimal::from(net_edge_bps_i64),
        buy_fee_bps: Decimal::from(buy_fee_bps),
        sell_fee_bps: Decimal::from(sell_fee_bps),
        slippage_tolerance_bps: effective_slippage_bps,
        max_quote_age: config.max_quote_age,
        // Already capped at construction time — see RuntimeSymbolConfig.
        price_scale: config.price_scale,
        detected_at: now,
        db_id: None,
        plan: ExecutionPlan::Taker,
    })
}

/// Scan every fresh cross-venue pair for the best maker-then-hedge
/// opportunity. For each ordered pair `(maker, hedge)` we evaluate two
/// structures:
///   - **maker-buy**: rest a bid on `maker` at its best bid and, on fill,
///     taker-sell-hedge on `hedge`. Profitable when `hedge.bid` exceeds
///     `maker.bid` by more than `maker_fee + taker_fee`.
///   - **maker-sell**: rest an ask on `maker` at its best ask and, on fill,
///     taker-buy-hedge on `hedge`. Profitable when `maker.ask` exceeds
///     `hedge.ask` by more than `maker_fee + taker_fee`.
///
/// Crucially the maker leg only needs the two venues' *best bid/ask* to
/// diverge — not the full ask-over-bid cross a taker arb requires — which
/// is why a 1–3 bps stablecoin dislocation can clear fees here when the
/// taker path can't. Returns the highest-net-edge candidate, or `None`.
#[allow(clippy::too_many_arguments)]
fn best_maker_opportunity(
    book: &AggregatedBook,
    config: &RuntimeSymbolConfig,
    taker_fees_bps: &HashMap<ExchangeId, i64>,
    maker_fees_bps: &HashMap<ExchangeId, i64>,
    gas_costs_usd: &HashMap<ExchangeId, Decimal>,
    now: Instant,
    path_stats: &HashMap<PathKey, PathStats>,
    scoring: &ScoringConfig,
    maker_improve_ticks: u32,
    edge_sizing_max_multiplier: Decimal,
) -> Option<ArbOpportunity> {
    // Collect only quotes still inside the freshness window — a stale book
    // on either leg makes the maker price we'd post (and the hedge we'd
    // chase) fiction. Also drop cross-venue outliers (a venue sitting well off
    // the consensus mid): posting or hedging against a structurally mispriced
    // feed is the same phantom edge the taker path screens out. Gate stands
    // down with fewer than 3 fresh venues — see `consensus_mid`.
    let consensus = book.consensus_mid(config.max_quote_age);
    let fresh: Vec<&QuoteLevel> = book
        .quotes
        .values()
        .filter(|level| level.quote.observed_at.elapsed() <= config.max_quote_age)
        // Derivative legs are dropped for the same end reason as outliers with
        // a different mechanism: their gap vs spot is basis, not maker edge
        // (see QuoteLevel::is_derivative).
        .filter(|level| !level.is_derivative)
        .filter(|level| !AggregatedBook::outlier_against(consensus, level))
        .collect();

    let mut best: Option<ArbOpportunity> = None;
    for maker in &fresh {
        for hedge in &fresh {
            if maker.quote.exchange == hedge.quote.exchange {
                continue;
            }
            for maker_leg in [Side::Buy, Side::Sell] {
                if let Some(candidate) = build_maker_candidate(
                    maker,
                    hedge,
                    maker_leg,
                    config,
                    taker_fees_bps,
                    maker_fees_bps,
                    gas_costs_usd,
                    now,
                    path_stats,
                    scoring,
                    maker_improve_ticks,
                    edge_sizing_max_multiplier,
                ) {
                    let better = best
                        .as_ref()
                        .map(|b| candidate.net_edge_bps > b.net_edge_bps)
                        .unwrap_or(true);
                    if better {
                        best = Some(candidate);
                    }
                }
            }
        }
    }
    best
}

/// The closest a candidate came to clearing the trade gates, captured for the
/// near-miss panel so the operator can see *why* a pair isn't trading — the
/// dominant question for thin stablecoin spreads. All bps are integers;
/// `net_edge_bps = gross_spread_bps − buy_fee − sell_fee − gas`.
#[derive(Debug, Clone)]
pub struct NearMiss {
    pub symbol: Symbol,
    /// Which execution path evaluated this miss — `Taker` or `Maker`. Lets the
    /// dashboard show whether a pair was actually being traded maker-style (and
    /// therefore which fees applied), so a bot believed to be in maker mode but
    /// running on taker fees is obvious at a glance.
    pub execution_style: ExecutionStyle,
    pub buy_exchange: ExchangeId,
    pub sell_exchange: ExchangeId,
    /// Price we'd have bought at (buy-leg ask for taker; the relevant
    /// maker/hedge price for maker).
    pub buy_price: Decimal,
    /// Price we'd have sold at.
    pub sell_price: Decimal,
    pub gross_spread_bps: i64,
    pub buy_fee_bps: i64,
    pub sell_fee_bps: i64,
    pub net_edge_bps: i64,
    /// Configured minimum edge (`min_spread`/`min_edge`) — one input to the
    /// required-edge bar.
    pub min_edge_bps: i64,
    /// Raw per-leg slippage tolerance. The breakeven cushion is a multiple of
    /// this (2× for taker, 1× for maker); `0` here means no cushion configured.
    pub slippage_bps: i64,
    /// The breakeven cushion that must be cleared (multiplier × slippage), or
    /// `0` when the breakeven gate is disabled — the other input to the bar.
    pub breakeven_bps: i64,
    /// The edge bar this near-miss had to clear: `max(min_edge, breakeven)`.
    pub required_edge_bps: i64,
    /// How far short the net edge fell (`required_edge_bps − net_edge_bps`,
    /// clamped at ≥ 0). The single number that answers "how close were we?".
    pub short_by_bps: i64,
    /// Human-readable classification of the blocking gate.
    pub reason: &'static str,
}

impl NearMiss {
    /// Assemble a near-miss and classify why it didn't trade. `breakeven_bps`
    /// is the slippage-cushion bar (0 when the breakeven gate is disabled);
    /// the required bar is the larger of it and `min_edge_bps`.
    #[allow(clippy::too_many_arguments)]
    fn classified(
        symbol: Symbol,
        execution_style: ExecutionStyle,
        buy_exchange: ExchangeId,
        sell_exchange: ExchangeId,
        buy_price: Decimal,
        sell_price: Decimal,
        gross_spread_bps: i64,
        buy_fee_bps: i64,
        sell_fee_bps: i64,
        net_edge_bps: i64,
        min_edge_bps: i64,
        slippage_bps: i64,
        breakeven_bps: i64,
    ) -> Self {
        let required_edge_bps = min_edge_bps.max(breakeven_bps);
        let reason = if gross_spread_bps <= 0 {
            "no cross-venue spread (best sell ≤ best buy, before fees)"
        } else if net_edge_bps < min_edge_bps {
            "spread too thin to cover fees + min edge"
        } else if net_edge_bps < breakeven_bps {
            "below breakeven cushion (net edge < slippage buffer)"
        } else {
            "edge cleared — blocked by size/liquidity or scoring"
        };
        Self {
            symbol,
            execution_style,
            buy_exchange,
            sell_exchange,
            buy_price,
            sell_price,
            gross_spread_bps,
            buy_fee_bps,
            sell_fee_bps,
            net_edge_bps,
            min_edge_bps,
            slippage_bps,
            breakeven_bps,
            required_edge_bps,
            short_by_bps: (required_edge_bps - net_edge_bps).max(0),
            reason,
        }
    }
}

/// Describe the state of this symbol's book when no strategy could form even a
/// *near*-miss.
///
/// Every existing near-miss scan needs two venues with usable quotes: they
/// enumerate venue pairs and skip same-exchange ones. So a bot whose symbol is
/// live on a single venue, or whose peers have gone stale, produced nothing at
/// all - no trade, no near-miss, no log line - which is indistinguishable from
/// the bot being dead. This is the answer of last resort, so it never returns
/// `None`: whatever the book looks like, the operator gets a row.
fn book_state_nearmiss(
    book: &AggregatedBook,
    config: &RuntimeSymbolConfig,
    entry: &QuoteLevel,
    execution_style: ExecutionStyle,
    explicit_reason: Option<&'static str>,
) -> NearMiss {
    let total = book.quotes.len();
    let usable = book
        .quotes
        .values()
        .filter(|level| {
            level.quote.observed_at.elapsed() <= config.max_quote_age
                && !level.is_derivative
                && leg_untradeable_reason(level, &config.symbol, config.max_quote_age).is_none()
        })
        .count();
    let reason = if let Some(reason) = explicit_reason {
        reason
    } else if total <= 1 {
        "only one venue quoting this pair: a cross-venue trade needs two (enable the stablecoin grid to trade it on one)"
    } else if usable <= 1 {
        "peer venues are stale, frozen or derivative: no second usable leg"
    } else {
        "no venue pair could be priced (check quote age against the freshness budget)"
    };
    NearMiss {
        symbol: config.symbol.clone(),
        execution_style,
        buy_exchange: entry.quote.exchange.clone(),
        sell_exchange: entry.quote.exchange.clone(),
        buy_price: entry.quote.best_ask,
        sell_price: entry.quote.best_bid,
        // No pair existed, so there is no gap or edge to report. Zeroes here
        // mean "not measured", and the reason says why.
        gross_spread_bps: 0,
        buy_fee_bps: 0,
        sell_fee_bps: 0,
        net_edge_bps: 0,
        min_edge_bps: config.min_edge_bps_i64,
        slippage_bps: 0,
        breakeven_bps: 0,
        required_edge_bps: config.min_edge_bps_i64,
        short_by_bps: 0,
        reason,
    }
}

/// Scan every fresh venue pair (both maker directions) and return the
/// highest-net-edge candidate **ignoring** the min-edge / breakeven /
/// scoring / sizing gates — i.e. the best gap the market actually offered,
/// even when it wasn't tradeable. Used only by the throttled near-miss log
/// so the operator can see how far short the pair is falling.
fn best_maker_nearmiss(
    book: &AggregatedBook,
    config: &RuntimeSymbolConfig,
    taker_fees_bps: &HashMap<ExchangeId, i64>,
    maker_fees_bps: &HashMap<ExchangeId, i64>,
    min_edge_bps: i64,
    slippage_bps: i64,
    breakeven_bps: i64,
) -> Option<NearMiss> {
    let fresh: Vec<&QuoteLevel> = book
        .quotes
        .values()
        .filter(|level| {
            level.quote.observed_at.elapsed() <= config.max_quote_age
                && !level.is_derivative
                && leg_untradeable_reason(level, &config.symbol, frozen_after(config.max_quote_age))
                    .is_none()
        })
        .collect();

    let mut best: Option<NearMiss> = None;
    for maker in &fresh {
        for hedge in &fresh {
            if maker.quote.exchange == hedge.quote.exchange {
                continue;
            }
            let maker_fee = maker_fees_bps
                .get(&maker.quote.exchange)
                .copied()
                .unwrap_or_default();
            let hedge_fee = taker_fees_bps
                .get(&hedge.quote.exchange)
                .copied()
                .unwrap_or_default();
            // Same two structures as build_maker_candidate, but only the raw
            // gap math — no gates. Tuple: (buy_price, sell_price, reference,
            // buy_exchange, sell_exchange, buy_fee_bps, sell_fee_bps).
            let variants = [
                // maker-buy on `maker`, taker-sell on `hedge`
                (
                    maker.quote.best_bid,
                    hedge.quote.best_bid,
                    maker.quote.best_bid,
                    maker.quote.exchange.clone(),
                    hedge.quote.exchange.clone(),
                    maker_fee,
                    hedge_fee,
                ),
                // maker-sell on `maker`, taker-buy on `hedge`
                (
                    hedge.quote.best_ask,
                    maker.quote.best_ask,
                    hedge.quote.best_ask,
                    hedge.quote.exchange.clone(),
                    maker.quote.exchange.clone(),
                    hedge_fee,
                    maker_fee,
                ),
            ];
            for (low, high, reference, buy_exchange, sell_exchange, buy_fee, sell_fee) in variants {
                if reference <= Decimal::ZERO || high <= low {
                    continue;
                }
                let gross_bps = match (((high - low) / reference) * Decimal::from(10_000))
                    .round_dp(0)
                    .to_i64()
                {
                    Some(value) => value,
                    None => continue,
                };
                let net_bps = gross_bps - buy_fee - sell_fee;
                let better = best
                    .as_ref()
                    .map(|b| net_bps > b.net_edge_bps)
                    .unwrap_or(true);
                if better {
                    best = Some(NearMiss::classified(
                        config.symbol.clone(),
                        ExecutionStyle::Maker,
                        buy_exchange,
                        sell_exchange,
                        low,
                        high,
                        gross_bps,
                        buy_fee,
                        sell_fee,
                        net_bps,
                        min_edge_bps,
                        slippage_bps,
                        breakeven_bps,
                    ));
                }
            }
        }
    }
    best
}

/// Taker-path equivalent of [`best_maker_nearmiss`]: scan every fresh,
/// tradeable cross-venue pair and return the one whose net edge came closest
/// to clearing the bar — **ignoring** the min-edge / breakeven / scoring /
/// sizing gates. Unlike the opportunity builder this does *not* require a
/// positive cross: a pair whose best sell bid sits at or below the best buy
/// ask is reported with a non-positive gross spread so the operator can see
/// the pair never crosses at all (the most common reason a thin stablecoin
/// pair just sits there). Returns the highest-net candidate, or `None` when
/// no fresh tradeable pair exists.
fn best_taker_nearmiss(
    book: &AggregatedBook,
    config: &RuntimeSymbolConfig,
    fees_bps: &HashMap<ExchangeId, i64>,
    gas_costs_usd: &HashMap<ExchangeId, Decimal>,
    min_edge_bps: i64,
    slippage_bps: i64,
    breakeven_bps: i64,
) -> Option<NearMiss> {
    let fresh: Vec<&QuoteLevel> = book
        .quotes
        .values()
        .filter(|level| {
            level.quote.observed_at.elapsed() <= config.max_quote_age
                && !level.is_derivative
                && leg_untradeable_reason(level, &config.symbol, frozen_after(config.max_quote_age))
                    .is_none()
        })
        .collect();

    let mut best: Option<NearMiss> = None;
    for buy in &fresh {
        for sell in &fresh {
            if buy.quote.exchange == sell.quote.exchange {
                continue;
            }
            if buy.quote.best_ask <= Decimal::ZERO || sell.quote.best_bid <= Decimal::ZERO {
                continue;
            }
            // Signed gross spread straight from the Decimal touches — see build_opportunity.
            let gross_bps = match (((sell.quote.best_bid - buy.quote.best_ask)
                / buy.quote.best_ask)
                * Decimal::from(10_000))
            .round_dp(0)
            .to_i64()
            {
                Some(value) => value,
                None => continue,
            };
            let buy_fee = fees_bps
                .get(&buy.quote.exchange)
                .copied()
                .unwrap_or_default();
            let sell_fee = fees_bps
                .get(&sell.quote.exchange)
                .copied()
                .unwrap_or_default();
            let gas_bps = gas_cost_bps(gas_costs_usd, &buy.quote.exchange, config)
                + gas_cost_bps(gas_costs_usd, &sell.quote.exchange, config);
            let net_bps = gross_bps - buy_fee - sell_fee - gas_bps;
            let better = best
                .as_ref()
                .map(|b| net_bps > b.net_edge_bps)
                .unwrap_or(true);
            if better {
                best = Some(NearMiss::classified(
                    config.symbol.clone(),
                    ExecutionStyle::Taker,
                    buy.quote.exchange.clone(),
                    sell.quote.exchange.clone(),
                    buy.quote.best_ask,
                    sell.quote.best_bid,
                    gross_bps,
                    buy_fee,
                    sell_fee,
                    net_bps,
                    min_edge_bps,
                    slippage_bps,
                    breakeven_bps,
                ));
            }
        }
    }
    best
}

/// Build a single maker-then-hedge candidate for the `(maker, hedge)` pair
/// in the given `maker_leg` direction, or `None` if it doesn't clear the
/// edge/sizing gates. See [`best_maker_opportunity`] for the structures.
#[allow(clippy::too_many_arguments)]
fn build_maker_candidate(
    maker: &QuoteLevel,
    hedge: &QuoteLevel,
    maker_leg: Side,
    config: &RuntimeSymbolConfig,
    taker_fees_bps: &HashMap<ExchangeId, i64>,
    maker_fees_bps: &HashMap<ExchangeId, i64>,
    gas_costs_usd: &HashMap<ExchangeId, Decimal>,
    now: Instant,
    path_stats: &HashMap<PathKey, PathStats>,
    scoring: &ScoringConfig,
    maker_improve_ticks: u32,
    edge_sizing_max_multiplier: Decimal,
) -> Option<ArbOpportunity> {
    // Reject stale (price-frozen) or off-peg legs before anything else — these
    // are the source of phantom persistent stablecoin "edges".
    let frozen = frozen_after(config.max_quote_age);
    if leg_untradeable_reason(maker, &config.symbol, frozen).is_some()
        || leg_untradeable_reason(hedge, &config.symbol, frozen).is_some()
    {
        return None;
    }
    let maker_fee_bps = maker_fees_bps
        .get(&maker.quote.exchange)
        .copied()
        .unwrap_or_default();
    let hedge_taker_fee_bps = taker_fees_bps
        .get(&hedge.quote.exchange)
        .copied()
        .unwrap_or_default();

    // Queue-priority improvement: post the resting order `maker_improve_ticks`
    // *inside* the maker venue's own touch instead of at it (back of the FIFO
    // queue). Clamped so it never crosses that venue's spread (post-only would
    // reject). The improved price is then used as the maker leg's fill price
    // below, so the net edge is re-accounted against it — an improvement that
    // eats the edge is dropped by the normal gates.
    let tick = tick_size(config.price_scale);
    let improved_maker_bid = maker_improved_price(
        maker.quote.best_bid,
        maker.quote.best_ask,
        Side::Buy,
        maker_improve_ticks,
        tick,
    );
    let improved_maker_ask = maker_improved_price(
        maker.quote.best_bid,
        maker.quote.best_ask,
        Side::Sell,
        maker_improve_ticks,
        tick,
    );

    // Resolve the canonical (buy_exchange, sell_exchange) framing the rest
    // of the system uses, plus the maker resting price, the per-leg fill
    // prices, the reference price for the gross-spread %, and the depth we
    // can lean on. `maker_price` is where our post-only order rests (the
    // improved price); the hedge fills at the opposite venue's near touch.
    let (
        buy_exchange,
        sell_exchange,
        buy_price,
        sell_price,
        buy_fee_bps,
        sell_fee_bps,
        maker_price,
        spread_ref_price,
        spread_high,
        spread_low,
        depth,
    ) = match maker_leg {
        // Rest a BUY on `maker` (fill ≈ improved bid), taker-SELL on `hedge`
        // (fill ≈ hedge.bid). We profit when hedge.bid > improved bid.
        Side::Buy => (
            maker.quote.exchange.clone(),
            hedge.quote.exchange.clone(),
            improved_maker_bid,
            hedge.quote.best_bid,
            maker_fee_bps,
            hedge_taker_fee_bps,
            improved_maker_bid,
            improved_maker_bid,
            hedge.quote.best_bid,
            improved_maker_bid,
            hedge.quote.bid_size.min(maker.quote.bid_size),
        ),
        // Rest a SELL on `maker` (fill ≈ improved ask), taker-BUY on `hedge`
        // (fill ≈ hedge.ask). We profit when improved ask > hedge.ask.
        Side::Sell => (
            hedge.quote.exchange.clone(),
            maker.quote.exchange.clone(),
            hedge.quote.best_ask,
            improved_maker_ask,
            hedge_taker_fee_bps,
            maker_fee_bps,
            improved_maker_ask,
            improved_maker_ask,
            improved_maker_ask,
            hedge.quote.best_ask,
            hedge.quote.ask_size.min(maker.quote.ask_size),
        ),
    };

    if spread_ref_price <= Decimal::ZERO || spread_high <= spread_low {
        return None;
    }

    // Gross spread in bps between the two venues' relevant touches.
    let gross_spread_bps_i64 = (((spread_high - spread_low) / spread_ref_price)
        * Decimal::from(10_000))
    .round_dp(0)
    .to_i64()?;
    // Gas on the on-chain leg (CEX legs are 0) — the whole point of the
    // CEX↔DEX path is that one leg is a DEX swap that costs gas.
    let gas_bps = gas_cost_bps(gas_costs_usd, &buy_exchange, config)
        + gas_cost_bps(gas_costs_usd, &sell_exchange, config);
    let net_edge_bps_i64 = gross_spread_bps_i64 - buy_fee_bps - sell_fee_bps - gas_bps;
    if net_edge_bps_i64 < config.min_edge_bps_i64 {
        return None;
    }

    // Effective hedge cushion: profile tolerance floored by the symbol's
    // liquidity family (see taker path + `config::min_slippage_cushion_bps`).
    // The maker hedge IOC strands the same way a taker hedge does, so it needs
    // the same family-aware cushion. Stored on the opportunity below so
    // execution prices the hedge IOC with exactly what the gate reserved.
    let effective_slippage_bps = crate::config::effective_slippage_cushion_bps(
        &config.symbol.0,
        config.slippage_tolerance_bps,
    );
    // Adaptive volatility term (see the taker path): only the hedge leg is a
    // taker IOC racing the book, so only the hedge venue's measured move rate
    // widens the cushion. The resting maker leg fills at its limit price and
    // carries no slippage. Explicit-0 opt-out honored.
    let effective_slippage_bps = if effective_slippage_bps > Decimal::ZERO {
        effective_slippage_bps.max(hedge.vol_cushion_bps())
    } else {
        effective_slippage_bps
    };

    // Breakeven gate. Unlike the taker pair, only ONE leg (the hedge) is a
    // taker IOC that eats the slippage cushion — the maker leg fills at its
    // resting limit. So a single slippage cushion must fit inside the edge.
    let slippage_bps_i64 = effective_slippage_bps.round_dp(0).to_i64().unwrap_or(0);
    if scoring.require_breakeven_edge && net_edge_bps_i64 < slippage_bps_i64 {
        return None;
    }

    let path_key = PathKey {
        symbol: config.symbol.clone(),
        buy_exchange: buy_exchange.clone(),
        sell_exchange: sell_exchange.clone(),
    };
    // Shared scoring / EV gate (success-rate floor + shortfall-discounted
    // expected edge) — see `scoring::passes_path_gate`.
    if let Some(stats) = path_stats.get(&path_key) {
        if !crate::scoring::passes_path_gate(stats, scoring, Decimal::from(net_edge_bps_i64)) {
            return None;
        }
    }

    // Sizing mirrors the taker path: notional cap (preferred) or base-asset
    // `trade_size`, clamped to the depth we can actually lean on at the
    // maker price and the hedge touch. Edge-proportional sizing uses the
    // maker entry bar (min-edge or the 1×-cushion breakeven bar — only the
    // hedge leg eats slippage).
    let maker_entry_floor_bps = config
        .min_edge_bps_i64
        .max(if scoring.require_breakeven_edge {
            slippage_bps_i64
        } else {
            0
        })
        .max(1);
    let size_multiplier = crate::config::edge_size_multiplier(
        net_edge_bps_i64,
        maker_entry_floor_bps,
        edge_sizing_max_multiplier,
    );
    let performance_multiplier = path_stats
        .get(&path_key)
        .map(|stats| crate::scoring::performance_size_multiplier(stats, scoring.warmup_attempts))
        .unwrap_or(Decimal::ONE);
    let size_multiplier = size_multiplier * performance_multiplier;
    let desired_qty = match config.trade_notional_usd {
        Some(notional) if maker_price > Decimal::ZERO => notional * size_multiplier / maker_price,
        _ => config.trade_size * size_multiplier,
    };
    let quantity = desired_qty.min(depth).round_dp_with_strategy(
        config.quantity_scale,
        rust_decimal::RoundingStrategy::ToZero,
    );
    if quantity <= Decimal::ZERO {
        return None;
    }
    if let Some(min_qty) = config.min_qty {
        if quantity < min_qty {
            return None;
        }
    }
    let notional = quantity * maker_price;
    if notional < config.min_notional {
        return None;
    }

    Some(ArbOpportunity {
        symbol: config.symbol.clone(),
        buy_exchange,
        sell_exchange,
        buy_price,
        sell_price,
        quantity,
        gross_spread_bps: Decimal::from(gross_spread_bps_i64),
        net_edge_bps: Decimal::from(net_edge_bps_i64),
        buy_fee_bps: Decimal::from(buy_fee_bps),
        sell_fee_bps: Decimal::from(sell_fee_bps),
        slippage_tolerance_bps: effective_slippage_bps,
        max_quote_age: config.max_quote_age,
        price_scale: config.price_scale,
        detected_at: now,
        db_id: None,
        plan: ExecutionPlan::MakerThenHedge {
            maker_leg,
            maker_price,
        },
    })
}

fn decimal_to_i64(value: Decimal) -> i64 {
    value.round_dp(0).to_i64().unwrap_or_default()
}

/// One price tick at the given scale: `10^-scale`.
pub(crate) fn tick_size(price_scale: u32) -> Decimal {
    Decimal::new(1, price_scale)
}

/// Resting maker price improved `ticks` *inside* the touch for queue priority,
/// clamped so it never crosses the venue's own spread (post-only would reject):
/// `Buy` posts above the bid but ≤ `ask − tick`; `Sell` below the ask but ≥
/// `bid + tick`. `ticks == 0`, a non-positive tick, or no room → the untouched
/// touch (bid for `Buy`, ask for `Sell`).
pub(crate) fn maker_improved_price(
    bid: Decimal,
    ask: Decimal,
    leg: Side,
    ticks: u32,
    tick: Decimal,
) -> Decimal {
    if ticks == 0 || tick <= Decimal::ZERO || ask <= bid {
        return match leg {
            Side::Buy => bid,
            Side::Sell => ask,
        };
    }
    let delta = tick * Decimal::from(ticks);
    match leg {
        Side::Buy => {
            // Stay strictly below the ask; never worse than the bid.
            let cap = ask - tick;
            (bid + delta).min(cap).max(bid)
        }
        Side::Sell => {
            // Stay strictly above the bid; never worse than the ask.
            let floor = bid + tick;
            (ask - delta).max(floor).min(ask)
        }
    }
}

/// Split a pair symbol like `"ETH/BTC"` into `(base, quote)` = `("ETH","BTC")`.
fn split_pair(symbol: &Symbol) -> Option<(String, String)> {
    let raw = &symbol.0;
    let idx = raw.find('/')?;
    let base = raw[..idx].to_string();
    let quote = raw[idx + 1..].to_string();
    if base.is_empty() || quote.is_empty() {
        return None;
    }
    Some((base, quote))
}

/// Walk a 3-leg cycle, converting 1 unit of `base_asset` through each leg using
/// top-of-book (ask when the leg buys the pair, bid when it sells). Returns the
/// gross cycle edge in bps (before fees) and the per-leg prices used, or `None`
/// if the asset chain doesn't close back to `base_asset` or a price is invalid.
fn triangular_cycle(
    triangle: &TriangleConfig,
    legs: [&QuoteLevel; 3],
) -> Option<(Decimal, [Decimal; 3])> {
    let mut amount = Decimal::ONE;
    let mut held = triangle.base_asset.clone();
    let mut prices = [Decimal::ZERO; 3];
    for (i, leg) in triangle.legs.iter().enumerate() {
        let (base, quote) = split_pair(&leg.symbol)?;
        let q = legs[i];
        match leg.side {
            Side::Buy => {
                // Spend the `quote` asset to buy `base` at the ask.
                if held != quote || q.quote.best_ask <= Decimal::ZERO {
                    return None;
                }
                amount /= q.quote.best_ask;
                prices[i] = q.quote.best_ask;
                held = base;
            }
            Side::Sell => {
                // Sell the `base` asset for `quote` at the bid.
                if held != base || q.quote.best_bid <= Decimal::ZERO {
                    return None;
                }
                amount *= q.quote.best_bid;
                prices[i] = q.quote.best_bid;
                held = quote;
            }
        }
    }
    if held != triangle.base_asset {
        return None;
    }
    Some(((amount - Decimal::ONE) * Decimal::from(10_000), prices))
}

/// Build a triangular opportunity from three fresh quotes if the cycle clears
/// the edge + breakeven gates. `venue_fee_bps` is the single venue's taker fee
/// (all three legs trade there). `leg0_cfg` supplies the leg-1 sizing scale.
fn build_triangular(
    triangle: &TriangleConfig,
    legs: [&QuoteLevel; 3],
    venue_fee_bps: i64,
    leg0_cfg: &RuntimeSymbolConfig,
    now: Instant,
    scoring: &ScoringConfig,
) -> Option<ArbOpportunity> {
    let (gross_edge_bps, prices) = triangular_cycle(triangle, legs)?;
    let total_fee_bps = Decimal::from(venue_fee_bps * 3);
    let net_edge_bps = gross_edge_bps - total_fee_bps;

    // Edge gate.
    if net_edge_bps < triangle.min_edge_bps {
        return None;
    }
    // Breakeven gate: 3 IOC legs each eat a slippage cushion.
    if scoring.require_breakeven_edge
        && net_edge_bps < triangle.slippage_tolerance_bps * Decimal::from(3)
    {
        return None;
    }

    // Size leg 1 from the notional, depth-clamp to its top-of-book, round down.
    let notional = triangle.trade_notional_usd?;
    let leg0_price = prices[0];
    if leg0_price <= Decimal::ZERO {
        return None;
    }
    let desired_qty = notional / leg0_price;
    let depth = match triangle.legs[0].side {
        Side::Buy => legs[0].quote.ask_size,
        Side::Sell => legs[0].quote.bid_size,
    };
    let quantity = desired_qty.min(depth).round_dp_with_strategy(
        leg0_cfg.quantity_scale,
        rust_decimal::RoundingStrategy::ToZero,
    );
    if quantity <= Decimal::ZERO {
        return None;
    }

    let leg_specs: [crate::domain::TriangularLeg; 3] = [
        crate::domain::TriangularLeg {
            symbol: triangle.legs[0].symbol.clone(),
            side: triangle.legs[0].side,
            limit_price: prices[0],
            fee_bps: Decimal::from(venue_fee_bps),
        },
        crate::domain::TriangularLeg {
            symbol: triangle.legs[1].symbol.clone(),
            side: triangle.legs[1].side,
            limit_price: prices[1],
            fee_bps: Decimal::from(venue_fee_bps),
        },
        crate::domain::TriangularLeg {
            symbol: triangle.legs[2].symbol.clone(),
            side: triangle.legs[2].side,
            limit_price: prices[2],
            fee_bps: Decimal::from(venue_fee_bps),
        },
    ];

    Some(ArbOpportunity {
        symbol: triangle.legs[0].symbol.clone(),
        // Single venue: both "exchange" slots carry it so downstream
        // (cooldown key, recording) treats it as a same-venue cycle.
        buy_exchange: triangle.venue.clone(),
        sell_exchange: triangle.venue.clone(),
        buy_price: prices[0],
        sell_price: prices[2],
        quantity,
        gross_spread_bps: gross_edge_bps.round_dp(2),
        net_edge_bps: net_edge_bps.round_dp(2),
        // Stash the full (3-leg) fee total in buy_fee so the dashboard's
        // "total fees" reads correctly; per-leg detail rides the plan.
        buy_fee_bps: total_fee_bps,
        sell_fee_bps: Decimal::ZERO,
        slippage_tolerance_bps: triangle.slippage_tolerance_bps,
        max_quote_age: triangle.max_quote_age,
        price_scale: leg0_cfg.price_scale,
        detected_at: now,
        db_id: None,
        plan: ExecutionPlan::Triangular {
            venue: triangle.venue.clone(),
            legs: leg_specs,
        },
    })
}

/// The closest a triangular cycle came to clearing the bar, ignoring the
/// edge/breakeven/sizing gates — used for the dashboard near-miss panel.
fn best_triangular_nearmiss(
    triangles: &[TriangleConfig],
    books: &HashMap<Symbol, AggregatedBook>,
    fees_bps: &HashMap<ExchangeId, i64>,
    scoring: &ScoringConfig,
) -> Option<NearMiss> {
    let mut best: Option<NearMiss> = None;
    for triangle in triangles {
        let mut quotes: Vec<&QuoteLevel> = Vec::with_capacity(3);
        for leg in &triangle.legs {
            let Some(level) = books
                .get(&leg.symbol)
                .and_then(|b| b.quotes.get(&triangle.venue))
            else {
                break;
            };
            if level.quote.observed_at.elapsed() > triangle.max_quote_age
                || leg_untradeable_reason(level, &leg.symbol, frozen_after(triangle.max_quote_age))
                    .is_some()
            {
                break;
            }
            quotes.push(level);
        }
        if quotes.len() != 3 {
            continue;
        }
        let Some((gross_edge_bps, prices)) =
            triangular_cycle(triangle, [quotes[0], quotes[1], quotes[2]])
        else {
            continue;
        };
        let venue_fee = fees_bps.get(&triangle.venue).copied().unwrap_or_default();
        let total_fee = venue_fee * 3;
        let net_bps = decimal_to_i64(gross_edge_bps) - total_fee;
        let slippage_bps = decimal_to_i64(triangle.slippage_tolerance_bps);
        let breakeven_bps = if scoring.require_breakeven_edge {
            slippage_bps * 3
        } else {
            0
        };
        let better = best
            .as_ref()
            .map(|b| net_bps > b.net_edge_bps)
            .unwrap_or(true);
        if better {
            best = Some(NearMiss::classified(
                triangle.legs[0].symbol.clone(),
                ExecutionStyle::Triangular,
                triangle.venue.clone(),
                triangle.venue.clone(),
                prices[0],
                prices[2],
                decimal_to_i64(gross_edge_bps),
                total_fee,
                0,
                net_bps,
                decimal_to_i64(triangle.min_edge_bps),
                slippage_bps,
                breakeven_bps,
            ));
        }
    }
    best
}

/// Triangular detection entry point. Reads each configured cycle's three legs
/// from the shared per-symbol books on the cycle's venue, emits the best
/// cleared opportunity (gated by a wall-clock cooldown), or records a throttled
/// near-miss when nothing clears.
#[allow(clippy::too_many_arguments)]
fn detect_triangular(
    books: &HashMap<Symbol, AggregatedBook>,
    triangles: &[TriangleConfig],
    configs: &HashMap<Symbol, RuntimeSymbolConfig>,
    fees_bps: &HashMap<ExchangeId, i64>,
    now: Instant,
    scoring: &ScoringConfig,
    cooldown: Duration,
    cooldowns: &mut HashMap<(Symbol, ExchangeId, ExchangeId), LastFire>,
    nearmiss_last_record: &mut HashMap<Symbol, Instant>,
    pending_near_miss: &mut Option<NearMiss>,
) -> Option<ArbOpportunity> {
    let mut best: Option<ArbOpportunity> = None;
    for triangle in triangles {
        let mut quotes: Vec<&QuoteLevel> = Vec::with_capacity(3);
        for leg in &triangle.legs {
            let Some(level) = books
                .get(&leg.symbol)
                .and_then(|b| b.quotes.get(&triangle.venue))
            else {
                break;
            };
            if level.quote.observed_at.elapsed() > triangle.max_quote_age
                || leg_untradeable_reason(level, &leg.symbol, frozen_after(triangle.max_quote_age))
                    .is_some()
            {
                break;
            }
            quotes.push(level);
        }
        if quotes.len() != 3 {
            continue;
        }
        let Some(leg0_cfg) = configs.get(&triangle.legs[0].symbol) else {
            continue;
        };
        let venue_fee = fees_bps.get(&triangle.venue).copied().unwrap_or_default();
        if let Some(opp) = build_triangular(
            triangle,
            [quotes[0], quotes[1], quotes[2]],
            venue_fee,
            leg0_cfg,
            now,
            scoring,
        ) {
            let better = best
                .as_ref()
                .map(|b| opp.net_edge_bps > b.net_edge_bps)
                .unwrap_or(true);
            if better {
                best = Some(opp);
            }
        }
    }

    if let Some(opp) = best {
        // Wall-clock per-cycle cooldown (keyed on leg-1 symbol + venue). The
        // 2-leg price-movement gate doesn't apply cleanly to a 3-leg cycle, so
        // a plain cooldown is used here.
        let key = (
            opp.symbol.clone(),
            opp.buy_exchange.clone(),
            opp.sell_exchange.clone(),
        );
        if let Some(last) = cooldowns.get(&key) {
            if cooldown > Duration::ZERO && last.at.elapsed() < cooldown {
                return None;
            }
        }
        cooldowns.insert(
            key,
            LastFire {
                at: now,
                // Triangular paths gate on the wall-clock cooldown only (above);
                // the per-leg price-move gate is for 2-leg cross-venue paths.
                fire_prices: (None, None),
            },
        );
        return Some(opp);
    }

    // Nothing cleared — capture the closest cycle for the dashboard, throttled
    // per leg-1 symbol (reusing the near-miss record cadence).
    if let Some(miss) = best_triangular_nearmiss(triangles, books, fees_bps, scoring) {
        let due = nearmiss_last_record.get(&miss.symbol).map_or(true, |last| {
            now.duration_since(*last) >= NEARMISS_RECORD_EVERY
        });
        if due {
            nearmiss_last_record.insert(miss.symbol.clone(), now);
            *pending_near_miss = Some(miss);
        }
    }
    None
}

fn decimal_price_to_ticks(value: Decimal, price_scale: u32) -> Option<i64> {
    let factor = Decimal::from(10_i64.pow(price_scale));
    (value * factor).round_dp(0).to_i64()
}

impl AggregatedBook {
    fn upsert(&mut self, exchange: ExchangeId, mut level: QuoteLevel) {
        // The book is changing, so any cached cross-venue consensus is stale.
        self.consensus_cache.set(None);
        // Pull out the ticks before moving `level` into the quotes map so we
        // don't have to clone the QuoteLevel just to keep the BTreeSet
        // indexes in sync — this runs on every quote tick.
        let bid_ticks = level.bid_ticks;
        let ask_ticks = level.ask_ticks;
        // Carry forward the price-change time when this tick repeats the
        // previous top-of-book. Only a genuine bid/ask move resets it, so
        // `price_changed_at.elapsed()` measures how long the price has truly
        // been frozen — independent of how often the venue re-sends it.
        if let Some(previous) = self.quotes.get(&exchange) {
            if previous.bid_ticks == bid_ticks && previous.ask_ticks == ask_ticks {
                level.price_changed_at = previous.price_changed_at;
            }
            // Live-volatility EWMA (bps/sec of mid movement) for the adaptive
            // slippage cushion. Measured venue-local (mid vs the same venue's
            // previous mid) so a static cross-venue offset contributes nothing;
            // heartbeat re-quotes contribute zero and decay the estimate.
            if previous.bid_ticks > 0
                && previous.ask_ticks > 0
                && level.bid_ticks > 0
                && level.ask_ticks > 0
            {
                let prev_mid = (previous.quote.best_bid + previous.quote.best_ask) / dec!(2);
                let mid = (level.quote.best_bid + level.quote.best_ask) / dec!(2);
                let dt_ms = Decimal::from(
                    i64::try_from(
                        level
                            .quote
                            .observed_at
                            .saturating_duration_since(previous.quote.observed_at)
                            .as_millis(),
                    )
                    .unwrap_or(i64::MAX)
                    .max(VOL_SAMPLE_FLOOR_MS),
                );
                let rate_bps_per_sec = mid_move_bps(prev_mid, mid) * dec!(1000) / dt_ms;
                level.vol_bps_per_sec = VOL_EWMA_ALPHA * rate_bps_per_sec
                    + (Decimal::ONE - VOL_EWMA_ALPHA) * previous.vol_bps_per_sec;
            } else {
                // One-sided books can't produce an honest mid; keep the prior
                // estimate rather than resetting it.
                level.vol_bps_per_sec = previous.vol_bps_per_sec;
            }
        }
        if let Some(previous) = self.quotes.insert(exchange.clone(), level) {
            self.bids.remove(&(previous.bid_ticks, exchange.clone()));
            self.asks.remove(&(previous.ask_ticks, exchange.clone()));
        }

        self.bids.insert((bid_ticks, exchange.clone()));
        self.asks.insert((ask_ticks, exchange));
    }

    /// Top-of-book mid (in ticks) of a venue, if it quotes both sides. Used by
    /// the cross-venue consensus / outlier checks; all venues for a symbol share
    /// the same tick scale, so comparing mids in tick space is exact.
    fn venue_mid(level: &QuoteLevel) -> Option<i64> {
        if level.bid_ticks > 0 && level.ask_ticks > 0 {
            Some((level.bid_ticks + level.ask_ticks) / 2)
        } else {
            None
        }
    }

    /// Median mid (in ticks) across every fresh venue quoting both sides.
    /// `None` when fewer than [`MIN_CONSENSUS_VENUES`] qualify — too few to
    /// establish a consensus, so callers treat the outlier gate as disabled.
    fn consensus_mid(&self, max_quote_age: Duration) -> Option<i64> {
        // Memoized per tick: invalidated on every `upsert`, so the rebuild+sort
        // below runs at most once per scan even though outlier checks call this
        // O(n²) times. Keyed by `max_quote_age` so a different freshness window
        // (never happens within one tick today) can't read a stale memo.
        if let Some((age, cached)) = self.consensus_cache.get() {
            if age == max_quote_age {
                return cached;
            }
        }
        let mids: Vec<i64> = self
            .quotes
            .values()
            .filter(|level| level.quote.observed_at.elapsed() <= max_quote_age)
            // A derivative venue's mid legitimately sits off the spot pack
            // (basis) — including it would drag the median that polices the
            // true spot venues.
            .filter(|level| !level.is_derivative)
            .filter_map(Self::venue_mid)
            .collect();
        let result = if mids.len() < MIN_CONSENSUS_VENUES {
            None
        } else {
            median(mids)
        };
        self.consensus_cache.set(Some((max_quote_age, result)));
        result
    }

    /// Stablecoin-grid reference price. Normal cross-venue arbitrage keeps its
    /// multi-venue consensus, while an explicitly selected grid may operate on
    /// one fresh spot venue with the existing absolute-peg/history/L2 guards.
    fn consensus_mid_with_min(&self, max_quote_age: Duration, min_venues: usize) -> Option<i64> {
        let mids = self
            .quotes
            .values()
            .filter(|level| level.quote.observed_at.elapsed() <= max_quote_age)
            .filter(|level| !level.is_derivative)
            .filter_map(Self::venue_mid)
            .collect::<Vec<_>>();
        if mids.len() < min_venues.max(1) { None } else { median(mids) }
    }

    /// Whether `level`'s mid sits more than [`MAX_VENUE_DEVIATION_BPS`] off a
    /// pre-computed `consensus`. `consensus = None` (too few venues) or a venue
    /// with no usable mid is never flagged — we don't judge what we can't.
    fn outlier_against(consensus: Option<i64>, level: &QuoteLevel) -> bool {
        let Some(consensus) = consensus else {
            return false;
        };
        if consensus <= 0 {
            return false;
        }
        let Some(mid) = Self::venue_mid(level) else {
            return false;
        };
        let deviation_bps = ((mid - consensus).abs() as f64 / consensus as f64) * 10_000.0;
        deviation_bps > MAX_VENUE_DEVIATION_BPS
    }

    /// Whether `exchange`'s mid is a cross-venue outlier right now. Convenience
    /// wrapper that computes the consensus first; callers iterating many venues
    /// should compute the consensus once and use [`Self::outlier_against`].
    fn is_outlier_venue(&self, exchange: &ExchangeId, max_quote_age: Duration) -> bool {
        let consensus = self.consensus_mid(max_quote_age);
        self.quotes
            .get(exchange)
            .map_or(false, |level| Self::outlier_against(consensus, level))
    }

    fn best_bid_excluding(
        &self,
        exchange: &ExchangeId,
        max_quote_age: Duration,
    ) -> Option<&QuoteLevel> {
        let consensus = self.consensus_mid(max_quote_age);
        self.bids
            .iter()
            .rev()
            .filter(|(_, candidate_exchange)| candidate_exchange != exchange)
            .filter_map(|(_, candidate_exchange)| self.quotes.get(candidate_exchange))
            .filter(|level| !level.is_derivative)
            .filter(|level| !Self::outlier_against(consensus, level))
            .find(|level| level.quote.observed_at.elapsed() <= max_quote_age && level.bid_ticks > 0)
    }

    fn best_ask_excluding(
        &self,
        exchange: &ExchangeId,
        max_quote_age: Duration,
    ) -> Option<&QuoteLevel> {
        let consensus = self.consensus_mid(max_quote_age);
        self.asks
            .iter()
            .filter(|(_, candidate_exchange)| candidate_exchange != exchange)
            .filter_map(|(_, candidate_exchange)| self.quotes.get(candidate_exchange))
            .filter(|level| !level.is_derivative)
            .filter(|level| !Self::outlier_against(consensus, level))
            .find(|level| level.quote.observed_at.elapsed() <= max_quote_age && level.ask_ticks > 0)
    }
}

fn best_candidate(
    candidates: impl Iterator<Item = Option<ArbOpportunity>>,
) -> Option<ArbOpportunity> {
    candidates.flatten().max_by(|left, right| {
        left.net_edge_bps
            .partial_cmp(&right.net_edge_bps)
            .unwrap_or(std::cmp::Ordering::Equal)
    })
}

#[cfg(test)]
mod tests {
    use super::Aggregator;
    use crate::config::{DelayedExitConfig, SymbolConfig};
    use crate::domain::{
        ExchangeId, ExecutionFeedback, ExecutionPlan, ExecutionStatus, MarketEvent, PathKey, Quote,
        Symbol, TradeDetails,
    };
    use crate::scoring::{PathStats, ScoringConfig};
    use rust_decimal::Decimal;
    use rust_decimal_macros::dec;
    use std::collections::HashMap;
    use std::time::{Duration, Instant};

    #[test]
    fn frozen_after_scales_and_clamps_to_window() {
        use super::{FROZEN_AFTER_CEILING, FROZEN_AFTER_FLOOR, frozen_after};
        // ~3× the window in the normal range...
        assert_eq!(
            frozen_after(Duration::from_millis(800)),
            Duration::from_millis(2_400)
        );
        // ...clamped up to the floor for a very fast book...
        assert_eq!(frozen_after(Duration::from_millis(100)), FROZEN_AFTER_FLOOR);
        // ...and down to the ceiling for a slow one.
        assert_eq!(frozen_after(Duration::from_secs(5)), FROZEN_AFTER_CEILING);
    }

    #[test]
    fn same_book_requote_needs_both_bps_and_tick_floors() {
        use super::same_book_requote;
        // A large genuine move (1% on the buy leg) clears both floors → NOT a
        // same-book re-quote (may re-fire).
        assert!(!same_book_requote(
            (Some(dec!(100)), Some(dec!(200))),
            (Some(dec!(101)), Some(dec!(200))),
            2,
        ));
        // An unmeasurable leg (None) can't be proven a re-quote → false.
        assert!(!same_book_requote(
            (None, None),
            (Some(dec!(100)), Some(dec!(200))),
            2,
        ));
        // Sub-2-bps jitter on a high-priced symbol: caught by the bps floor.
        assert!(same_book_requote(
            (Some(dec!(10000)), Some(dec!(9999))),
            (Some(dec!(10000.5)), Some(dec!(9999))),
            2,
        ));
        // Single-tick flicker on a sub-dollar alt (0.4200→0.4201, tick 0.0001)
        // exceeds 2 bps but is only ONE tick — the tick floor still suppresses
        // it (the WLD/ENA paper-inflation case).
        assert!(same_book_requote(
            (Some(dec!(0.4200)), Some(dec!(0.4199))),
            (Some(dec!(0.4201)), Some(dec!(0.4199))),
            4,
        ));
    }

    #[test]
    fn triangular_cycle_computes_gross_edge_bps() {
        use crate::config::{TriangleConfig, TriangleLegConfig};
        use crate::domain::Side;

        let venue = ExchangeId::new("binance");
        let mk = |sym: &str, bid: Decimal, ask: Decimal| super::QuoteLevel {
            quote: Quote {
                exchange: venue.clone(),
                symbol: Symbol::new(sym),
                best_bid: bid,
                best_ask: ask,
                bid_size: dec!(1000),
                ask_size: dec!(1000),
                observed_at: Instant::now(),
            },
            bid_ticks: 0,
            ask_ticks: 0,
            price_changed_at: Instant::now(),
            vol_bps_per_sec: Decimal::ZERO,
            is_derivative: false,
        };
        let triangle = TriangleConfig {
            venue: venue.clone(),
            legs: [
                TriangleLegConfig {
                    symbol: Symbol::new("BTC/USDT"),
                    side: Side::Buy,
                },
                TriangleLegConfig {
                    symbol: Symbol::new("ETH/BTC"),
                    side: Side::Buy,
                },
                TriangleLegConfig {
                    symbol: Symbol::new("ETH/USDT"),
                    side: Side::Sell,
                },
            ],
            base_asset: "USDT".to_string(),
            min_edge_bps: dec!(5),
            trade_notional_usd: Some(dec!(100)),
            slippage_tolerance_bps: dec!(1),
            max_quote_age: Duration::from_secs(5),
        };
        // 1 USDT -> /100 = 0.01 BTC -> /0.05 = 0.2 ETH -> *5.01 = 1.002 USDT.
        // Fair ETH/USDT would be 5.00; selling at 5.01 is a ~20 bps gross cycle.
        let l0 = mk("BTC/USDT", dec!(99.9), dec!(100));
        let l1 = mk("ETH/BTC", dec!(0.0499), dec!(0.05));
        let l2 = mk("ETH/USDT", dec!(5.01), dec!(5.02));
        let (gross, prices) =
            super::triangular_cycle(&triangle, [&l0, &l1, &l2]).expect("cycle should close");
        assert_eq!(prices[0], dec!(100));
        assert_eq!(prices[2], dec!(5.01));
        assert!((gross - dec!(20)).abs() < dec!(0.01), "gross={gross}");

        // A broken chain (wrong base asset) must not produce a cycle.
        let mut bad = triangle.clone();
        bad.base_asset = "BTC".to_string();
        assert!(super::triangular_cycle(&bad, [&l0, &l1, &l2]).is_none());
    }

    fn make_event(
        exchange: &str,
        symbol: &Symbol,
        bid: Decimal,
        ask: Decimal,
        size: Decimal,
    ) -> MarketEvent {
        MarketEvent {
            quote: Quote {
                exchange: ExchangeId::new(exchange),
                symbol: symbol.clone(),
                best_bid: bid,
                best_ask: ask,
                bid_size: size,
                ask_size: size,
                observed_at: Instant::now(),
            },
        }
    }

    #[test]
    fn selects_best_cross_venue_edge() {
        let symbol = Symbol::new("WETH/USDC");
        let mut aggregator = Aggregator::new(vec![SymbolConfig {
            symbol: symbol.clone(),
            min_edge_bps: dec!(5),
            max_quote_age: Duration::from_secs(1),
            price_scale: 2,
            trade_size: dec!(1),
            slippage_tolerance_bps: dec!(0),
            trade_notional_usd: None,
            quantity_scale: 4,
        }]);
        aggregator.cooldown = Duration::ZERO;
        let scoring = ScoringConfig {
            min_success_rate: dec!(0.3),
            min_expected_edge_bps: dec!(1),
            miss_penalty_bps: dec!(5),
            warmup_attempts: 3,
            require_breakeven_edge: true,
            min_fill_rate: dec!(0.10),
            skip_penalty_bps: Decimal::ZERO,
            stats_half_life_secs: 1800,
        };

        let mut fees = HashMap::new();
        fees.insert(ExchangeId::new("sushi"), 20);
        fees.insert(ExchangeId::new("pancake"), 20);

        assert!(
            aggregator
                .on_market_event(
                    make_event("sushi", &symbol, dec!(3498), dec!(3500), dec!(5)),
                    &fees,
                    &HashMap::new(),
                    &scoring,
                )
                .is_none()
        );

        let opportunity = aggregator
            .on_market_event(
                make_event("pancake", &symbol, dec!(3520), dec!(3522), dec!(5)),
                &fees,
                &HashMap::new(),
                &scoring,
            )
            .expect("expected arbitrage edge");

        assert_eq!(opportunity.buy_exchange, ExchangeId::new("sushi"));
        assert_eq!(opportunity.sell_exchange, ExchangeId::new("pancake"));
        assert!(opportunity.net_edge_bps > dec!(5));
    }

    #[test]
    fn derivative_leg_never_pairs_in_instant_arb() {
        let symbol = Symbol::new("WETH/USDC");
        let config = SymbolConfig {
            symbol: symbol.clone(),
            min_edge_bps: dec!(5),
            max_quote_age: Duration::from_secs(1),
            price_scale: 2,
            trade_size: dec!(1),
            slippage_tolerance_bps: dec!(0),
            trade_notional_usd: None,
            quantity_scale: 4,
        };
        let scoring = ScoringConfig {
            min_success_rate: dec!(0.3),
            min_expected_edge_bps: dec!(1),
            miss_penalty_bps: dec!(5),
            warmup_attempts: 3,
            require_breakeven_edge: true,
            min_fill_rate: dec!(0.10),
            skip_penalty_bps: Decimal::ZERO,
            stats_half_life_secs: 1800,
        };
        let mut fees = HashMap::new();
        fees.insert(ExchangeId::new("binancespot"), 20);
        fees.insert(ExchangeId::new("binancefutures"), 20);

        // Same >50 bps gap as the cross-venue test above, but the rich sell
        // venue is a perp: the gap is basis, so no instant pair may form —
        // regardless of which leg's quote arrives last.
        let mut aggregator = Aggregator::new(vec![config])
            .with_derivative_venues(std::iter::once(ExchangeId::new("binancefutures")).collect());
        aggregator.cooldown = Duration::ZERO;

        assert!(
            aggregator
                .on_market_event(
                    make_event("binancespot", &symbol, dec!(3498), dec!(3500), dec!(5)),
                    &fees,
                    &HashMap::new(),
                    &scoring,
                )
                .is_none()
        );
        assert!(
            aggregator
                .on_market_event(
                    make_event("binancefutures", &symbol, dec!(3520), dec!(3522), dec!(5)),
                    &fees,
                    &HashMap::new(),
                    &scoring,
                )
                .is_none(),
            "a perp counterparty must not complete an instant taker pair (its gap is basis)"
        );
        // And the spot leg re-ticking must not pick the perp as counterparty
        // from the book either.
        assert!(
            aggregator
                .on_market_event(
                    make_event("binancespot", &symbol, dec!(3498), dec!(3501), dec!(5)),
                    &fees,
                    &HashMap::new(),
                    &scoring,
                )
                .is_none(),
            "the spot leg must not pair against a derivative level already in the book"
        );
    }

    #[test]
    fn median_handles_odd_even_and_empty() {
        use super::median;
        assert_eq!(median(vec![]), None);
        assert_eq!(median(vec![5]), Some(5));
        assert_eq!(median(vec![3, 1, 2]), Some(2));
        // even count averages the two middle values (floor).
        assert_eq!(median(vec![1, 2, 3, 4]), Some(2));
    }

    fn outlier_scoring() -> ScoringConfig {
        ScoringConfig {
            min_success_rate: dec!(0.3),
            min_expected_edge_bps: dec!(1),
            miss_penalty_bps: dec!(1),
            warmup_attempts: 3,
            require_breakeven_edge: false,
            min_fill_rate: dec!(0.10),
            skip_penalty_bps: Decimal::ZERO,
            stats_half_life_secs: 1800,
        }
    }

    fn outlier_aggregator(symbol: &Symbol) -> Aggregator {
        let mut aggregator = Aggregator::new(vec![SymbolConfig {
            symbol: symbol.clone(),
            min_edge_bps: dec!(1),
            max_quote_age: Duration::from_secs(1),
            price_scale: 2,
            trade_size: dec!(1),
            slippage_tolerance_bps: dec!(0),
            trade_notional_usd: None,
            quantity_scale: 4,
        }]);
        aggregator.cooldown = Duration::ZERO;
        aggregator
    }

    #[test]
    fn outlier_venue_phantom_edge_suppressed() {
        // Three venues. Two agree (~3499.5 mid); the third (coinex) sits ~80 bps
        // below consensus while still re-pricing, so the price-frozen gate would
        // never catch it. Buying its cheap ask and selling a peer's bid is a fat
        // phantom edge — the outlier gate must suppress it.
        let symbol = Symbol::new("WETH/USDC");
        let mut aggregator = outlier_aggregator(&symbol);
        let scoring = outlier_scoring();
        let fees = HashMap::new();

        for venue in ["binance", "kraken"] {
            let _ = aggregator.on_market_event(
                make_event(venue, &symbol, dec!(3499), dec!(3500), dec!(5)),
                &fees,
                &HashMap::new(),
                &scoring,
            );
        }
        // The structurally-low outlier ticks last; its phantom edge is dropped.
        let suppressed = aggregator.on_market_event(
            make_event("coinex", &symbol, dec!(3470), dec!(3471), dec!(5)),
            &fees,
            &HashMap::new(),
            &scoring,
        );
        assert!(
            suppressed.is_none(),
            "phantom edge against an outlier venue should be suppressed, got {suppressed:?}"
        );
    }

    #[test]
    fn real_sub_30bps_edge_still_trades_with_three_venues() {
        // Three venues, none an outlier (all within ~9 bps of consensus). A real
        // ~8.6 bps edge between two of them must still trade — the gate only
        // fences off structurally mispriced feeds, not genuine cross-venue gaps.
        let symbol = Symbol::new("WETH/USDC");
        let mut aggregator = outlier_aggregator(&symbol);
        let scoring = outlier_scoring();
        let fees = HashMap::new();

        for (venue, bid, ask) in [
            ("binance", dec!(3499), dec!(3500)),
            ("kraken", dec!(3500), dec!(3501)),
        ] {
            let _ = aggregator.on_market_event(
                make_event(venue, &symbol, bid, ask, dec!(5)),
                &fees,
                &HashMap::new(),
                &scoring,
            );
        }
        // pancake bids 3503 — buy binance ask 3500, sell pancake bid 3503 ≈ 8.6 bps.
        let opportunity = aggregator
            .on_market_event(
                make_event("pancake", &symbol, dec!(3503), dec!(3504), dec!(5)),
                &fees,
                &HashMap::new(),
                &scoring,
            )
            .expect("a genuine sub-30bps cross-venue edge should still trade");
        assert_eq!(opportunity.buy_exchange, ExchangeId::new("binance"));
        assert_eq!(opportunity.sell_exchange, ExchangeId::new("pancake"));
    }

    #[test]
    fn near_miss_gross_from_decimal_not_ticks_on_subdollar() {
        // Two non-crossing venues for a sub-dollar symbol at a coarse
        // price_scale: 2 (ask 0.0950 > bid 0.0949 on both). With the old
        // tick-based math this ~10-tick price misreported the 1-tick gap as
        // ~-1000 bps; from the Decimal touches the real gap is ~-10.5 bps.
        let symbol = Symbol::new("ABC/USDT");
        let mut aggregator = Aggregator::new(vec![SymbolConfig {
            symbol: symbol.clone(),
            min_edge_bps: dec!(5),
            max_quote_age: Duration::from_secs(1),
            price_scale: 2,
            trade_size: dec!(1),
            slippage_tolerance_bps: dec!(0),
            trade_notional_usd: None,
            quantity_scale: 4,
        }]);
        aggregator.cooldown = Duration::ZERO;
        let scoring = ScoringConfig {
            min_success_rate: dec!(0.3),
            min_expected_edge_bps: dec!(1),
            miss_penalty_bps: dec!(5),
            warmup_attempts: 3,
            require_breakeven_edge: true,
            min_fill_rate: dec!(0.10),
            skip_penalty_bps: Decimal::ZERO,
            stats_half_life_secs: 1800,
        };
        let fees = HashMap::new();

        // First venue seeds the book (single leg → no pair, no near-miss yet).
        assert!(
            aggregator
                .on_market_event(
                    make_event("binance", &symbol, dec!(0.0949), dec!(0.0950), dec!(1000)),
                    &fees,
                    &HashMap::new(),
                    &scoring,
                )
                .is_none()
        );
        // Second venue completes the (non-crossing) pair → a near-miss is recorded.
        assert!(
            aggregator
                .on_market_event(
                    make_event("bybit", &symbol, dec!(0.0949), dec!(0.0950), dec!(1000)),
                    &fees,
                    &HashMap::new(),
                    &scoring,
                )
                .is_none()
        );

        let miss = aggregator
            .take_near_miss()
            .expect("a near-miss should be recorded for the non-crossing pair");
        assert!(
            miss.gross_spread_bps > -50 && miss.gross_spread_bps < 0,
            "gross should be the real ~-10 bps from Decimal touches, not -1000; got {}",
            miss.gross_spread_bps
        );
    }

    #[test]
    fn price_scale_raised_to_venue_ceiling_for_subdollar() {
        // A $0.49 symbol shipped with a coarse profile price_scale: 2. The
        // unknown-pair family cap is 4, so once a live price arrives the lazy
        // magnitude upgrade must raise the emitted opportunity's price_scale to
        // 4 (not stay at 2, which would round IOC limits to whole cents).
        let symbol = Symbol::new("ABC/USDT");
        let mut aggregator = Aggregator::new(vec![SymbolConfig {
            symbol: symbol.clone(),
            min_edge_bps: dec!(5),
            max_quote_age: Duration::from_secs(1),
            price_scale: 2,
            trade_size: dec!(100),
            slippage_tolerance_bps: dec!(0),
            trade_notional_usd: None,
            quantity_scale: 0,
        }]);
        aggregator.cooldown = Duration::ZERO;
        let scoring = ScoringConfig {
            min_success_rate: dec!(0.3),
            min_expected_edge_bps: dec!(1),
            miss_penalty_bps: dec!(5),
            warmup_attempts: 3,
            require_breakeven_edge: true,
            min_fill_rate: dec!(0.10),
            skip_penalty_bps: Decimal::ZERO,
            stats_half_life_secs: 1800,
        };
        let fees = HashMap::new();

        // Cheap buy leg, then a rich sell leg ~40 bps above → a crossing edge.
        assert!(
            aggregator
                .on_market_event(
                    make_event("binance", &symbol, dec!(0.4899), dec!(0.4900), dec!(1000)),
                    &fees,
                    &HashMap::new(),
                    &scoring,
                )
                .is_none()
        );
        let opportunity = aggregator
            .on_market_event(
                make_event("bybit", &symbol, dec!(0.4920), dec!(0.4921), dec!(1000)),
                &fees,
                &HashMap::new(),
                &scoring,
            )
            .expect("expected a crossing arbitrage edge");

        assert_eq!(
            opportunity.price_scale, 4,
            "price_scale should be raised from the profile's 2 to the family cap 4"
        );
    }

    #[test]
    fn price_move_gate_suppresses_unchanged_refire() {
        let symbol = Symbol::new("WETH/USDC");
        let mut aggregator = Aggregator::new(vec![SymbolConfig {
            symbol: symbol.clone(),
            min_edge_bps: dec!(5),
            max_quote_age: Duration::from_secs(1),
            price_scale: 2,
            trade_size: dec!(1),
            slippage_tolerance_bps: dec!(0),
            trade_notional_usd: None,
            quantity_scale: 4,
        }]);
        // Tiny but non-zero cooldown: the wall-clock timer is satisfied between
        // calls, so this test exercises the price-movement gate in isolation.
        // (Zero cooldown is the backtester sentinel that disables this gate.)
        aggregator.cooldown = Duration::from_nanos(1);
        let scoring = ScoringConfig {
            min_success_rate: dec!(0.3),
            min_expected_edge_bps: dec!(1),
            miss_penalty_bps: dec!(5),
            warmup_attempts: 3,
            require_breakeven_edge: true,
            min_fill_rate: dec!(0.10),
            skip_penalty_bps: Decimal::ZERO,
            stats_half_life_secs: 1800,
        };

        let mut fees = HashMap::new();
        fees.insert(ExchangeId::new("sushi"), 20);
        fees.insert(ExchangeId::new("pancake"), 20);

        // Seed the cheap buy leg; no cross-venue counterpart yet.
        assert!(
            aggregator
                .on_market_event(
                    make_event("sushi", &symbol, dec!(3498), dec!(3500), dec!(5)),
                    &fees,
                    &HashMap::new(),
                    &scoring,
                )
                .is_none()
        );

        // The rich sell leg completes the cross — first fire is allowed.
        assert!(
            aggregator
                .on_market_event(
                    make_event("pancake", &symbol, dec!(3520), dec!(3522), dec!(5)),
                    &fees,
                    &HashMap::new(),
                    &scoring,
                )
                .is_some(),
            "the first detection of a fresh edge should fire"
        );

        // Same quote re-broadcast: identical top-of-book ticks on both legs.
        // The timer has lapsed (1 ns cooldown) but the edge has not changed, so
        // the price-movement gate must suppress this re-fire.
        assert!(
            aggregator
                .on_market_event(
                    make_event("pancake", &symbol, dec!(3520), dec!(3522), dec!(5)),
                    &fees,
                    &HashMap::new(),
                    &scoring,
                )
                .is_none(),
            "an unchanged edge must not re-fire even after the cooldown elapses"
        );

        // The prior attempt resolves (nothing filled), clearing the in-flight
        // guard — otherwise the concurrent-dispatch guard, not the move gate,
        // would be what suppresses the next fire.
        aggregator.on_execution_feedback(&skip_feedback(&symbol, "sushi", "pancake"));

        // The sell leg's price genuinely moves — a new edge — so firing resumes.
        assert!(
            aggregator
                .on_market_event(
                    make_event("pancake", &symbol, dec!(3525), dec!(3527), dec!(5)),
                    &fees,
                    &HashMap::new(),
                    &scoring,
                )
                .is_some(),
            "a moved top-of-book is a fresh edge and should fire again"
        );
    }

    fn stable_symbol() -> Symbol {
        Symbol::new("USDC/USDT")
    }

    fn maker_aggregator() -> Aggregator {
        use crate::config::ExecutionStyle;
        let mut maker_fees = HashMap::new();
        maker_fees.insert(ExchangeId::new("binance"), 0);
        maker_fees.insert(ExchangeId::new("mexc"), 0);
        let mut aggregator = Aggregator::new(vec![SymbolConfig {
            symbol: stable_symbol(),
            min_edge_bps: dec!(2),
            max_quote_age: Duration::from_secs(1),
            price_scale: 5,
            trade_size: dec!(500),
            slippage_tolerance_bps: dec!(1),
            trade_notional_usd: Some(dec!(500)),
            quantity_scale: 1,
        }])
        .with_maker_config(ExecutionStyle::Maker, maker_fees);
        aggregator.cooldown = Duration::ZERO;
        aggregator
    }

    fn permissive_scoring() -> ScoringConfig {
        ScoringConfig {
            min_success_rate: dec!(0.3),
            min_expected_edge_bps: dec!(0),
            miss_penalty_bps: dec!(1),
            warmup_attempts: 3,
            require_breakeven_edge: true,
            min_fill_rate: dec!(0.10),
            skip_penalty_bps: Decimal::ZERO,
            stats_half_life_secs: 1800,
        }
    }

    #[test]
    fn maker_mode_never_pairs_a_derivative_leg() {
        // Identical books to `maker_mode_finds_edge_a_taker_pair_cannot`
        // (which fires), except mexc is marked as a derivative venue: its
        // diverging bid is basis, not maker edge, so nothing may pair.
        let symbol = stable_symbol();
        let mut aggregator = maker_aggregator()
            .with_derivative_venues(std::iter::once(ExchangeId::new("mexc")).collect());
        aggregator.cooldown = Duration::ZERO;
        let scoring = permissive_scoring();
        let mut taker_fees = HashMap::new();
        taker_fees.insert(ExchangeId::new("binance"), 5);
        taker_fees.insert(ExchangeId::new("mexc"), 5);

        aggregator.on_market_event(
            make_event(
                "binance",
                &symbol,
                dec!(1.00000),
                dec!(1.00150),
                dec!(100000),
            ),
            &taker_fees,
            &HashMap::new(),
            &scoring,
        );
        assert!(
            aggregator
                .on_market_event(
                    make_event("mexc", &symbol, dec!(1.00100), dec!(1.00200), dec!(100000)),
                    &taker_fees,
                    &HashMap::new(),
                    &scoring,
                )
                .is_none(),
            "a derivative leg must not form a maker-then-hedge pair (its gap is basis)"
        );
    }

    #[test]
    fn maker_mode_finds_edge_a_taker_pair_cannot() {
        // Books overlap (no ask-over-bid cross → zero taker edge) but the
        // bids diverge by ~6 bps. With 0 maker fee + 5 bps taker hedge that
        // still clears, so maker mode must surface a maker-buy on the venue
        // with the lower bid, hedged on the higher.
        let symbol = stable_symbol();
        let mut aggregator = maker_aggregator();
        let scoring = permissive_scoring();
        let mut taker_fees = HashMap::new();
        taker_fees.insert(ExchangeId::new("binance"), 5);
        taker_fees.insert(ExchangeId::new("mexc"), 5);

        // Bids diverge 10 bps (binance 1.00000 vs mexc 1.00100) but the asks
        // are set wide enough that no taker buy/sell pair crosses — so this is
        // a maker-only edge. Net ≈ 10 gross − 0 maker − 5 taker = 5 bps.
        aggregator.on_market_event(
            make_event(
                "binance",
                &symbol,
                dec!(1.00000),
                dec!(1.00150),
                dec!(100000),
            ),
            &taker_fees,
            &HashMap::new(),
            &scoring,
        );
        let opp = aggregator
            .on_market_event(
                make_event("mexc", &symbol, dec!(1.00100), dec!(1.00200), dec!(100000)),
                &taker_fees,
                &HashMap::new(),
                &scoring,
            )
            .expect("maker opportunity expected from diverging bids");

        match opp.plan {
            crate::domain::ExecutionPlan::MakerThenHedge { maker_leg, .. } => {
                // Rest the buy on the cheaper bid (binance), hedge-sell on mexc.
                assert_eq!(maker_leg, crate::domain::Side::Buy);
                assert_eq!(opp.buy_exchange, ExchangeId::new("binance"));
                assert_eq!(opp.sell_exchange, ExchangeId::new("mexc"));
            }
            other => panic!("expected MakerThenHedge plan, got {other:?}"),
        }
        // ~6 bps gross − 0 maker − 5 taker ≈ 1 bp net; must be > 0 and ≥ min_edge.
        assert!(opp.net_edge_bps >= dec!(2));
    }

    #[test]
    fn maker_mode_skips_when_fees_swamp_the_bid_divergence() {
        // Same 6 bps bid divergence but a 5 bps maker fee + 5 bps taker hedge
        // (10 bps round trip) swamps it → no opportunity.
        let symbol = stable_symbol();
        use crate::config::ExecutionStyle;
        let mut maker_fees = HashMap::new();
        maker_fees.insert(ExchangeId::new("binance"), 5);
        maker_fees.insert(ExchangeId::new("mexc"), 5);
        let mut aggregator = Aggregator::new(vec![SymbolConfig {
            symbol: symbol.clone(),
            min_edge_bps: dec!(2),
            max_quote_age: Duration::from_secs(1),
            price_scale: 5,
            trade_size: dec!(500),
            slippage_tolerance_bps: dec!(1),
            trade_notional_usd: Some(dec!(500)),
            quantity_scale: 1,
        }])
        .with_maker_config(ExecutionStyle::Maker, maker_fees);
        aggregator.cooldown = Duration::ZERO;
        let scoring = permissive_scoring();
        let mut taker_fees = HashMap::new();
        taker_fees.insert(ExchangeId::new("binance"), 5);
        taker_fees.insert(ExchangeId::new("mexc"), 5);

        aggregator.on_market_event(
            make_event(
                "binance",
                &symbol,
                dec!(1.00000),
                dec!(1.00040),
                dec!(100000),
            ),
            &taker_fees,
            &HashMap::new(),
            &scoring,
        );
        let opp = aggregator.on_market_event(
            make_event("mexc", &symbol, dec!(1.00060), dec!(1.00080), dec!(100000)),
            &taker_fees,
            &HashMap::new(),
            &scoring,
        );
        assert!(opp.is_none(), "fees should swamp the bid divergence");
    }

    #[test]
    fn maker_mode_excludes_off_peg_stablecoin_leg() {
        // Reproduces the testnet/garbage-feed bug: one venue quotes a
        // stablecoin wildly off peg (9.49). Without the guard this is a
        // gigantic phantom edge; with it, that leg is excluded and no
        // opportunity is produced.
        let symbol = stable_symbol();
        let mut aggregator = maker_aggregator();
        let scoring = permissive_scoring();
        let mut taker_fees = HashMap::new();
        taker_fees.insert(ExchangeId::new("binance"), 5);
        taker_fees.insert(ExchangeId::new("mexc"), 5);

        aggregator.on_market_event(
            make_event(
                "binance",
                &symbol,
                dec!(1.00000),
                dec!(1.00020),
                dec!(100000),
            ),
            &taker_fees,
            &HashMap::new(),
            &scoring,
        );
        let opp = aggregator.on_market_event(
            make_event("mexc", &symbol, dec!(9.49000), dec!(9.49200), dec!(100000)),
            &taker_fees,
            &HashMap::new(),
            &scoring,
        );
        assert!(opp.is_none(), "off-peg stablecoin leg must be excluded");
    }

    #[test]
    fn gas_cost_can_kill_a_marginal_cex_dex_edge() {
        // A ~10 bps cross-venue gap (buy cex @100.00, sell dex @100.10) is a
        // real taker opportunity with no gas. Charge $1 of gas on the DEX leg
        // over a $1000 notional (= 10 bps) and it must vanish.
        let symbol = Symbol::new("AAA/USDT");
        let scoring = permissive_scoring();
        let mut fees = HashMap::new();
        fees.insert(ExchangeId::new("cex"), 0);
        fees.insert(ExchangeId::new("dex"), 0);
        let make = || {
            let mut a = Aggregator::new(vec![SymbolConfig {
                symbol: symbol.clone(),
                min_edge_bps: dec!(2),
                max_quote_age: Duration::from_secs(1),
                price_scale: 2,
                trade_size: dec!(1),
                slippage_tolerance_bps: dec!(0),
                trade_notional_usd: Some(dec!(1000)),
                quantity_scale: 4,
            }]);
            a.cooldown = Duration::ZERO;
            a
        };

        let mut no_gas = make();
        no_gas.on_market_event(
            make_event("cex", &symbol, dec!(99.90), dec!(100.00), dec!(100)),
            &fees,
            &HashMap::new(),
            &scoring,
        );
        let opp = no_gas.on_market_event(
            make_event("dex", &symbol, dec!(100.10), dec!(100.20), dec!(100)),
            &fees,
            &HashMap::new(),
            &scoring,
        );
        assert!(opp.is_some(), "10 bps gap is an opportunity without gas");

        let mut gas = HashMap::new();
        gas.insert(ExchangeId::new("dex"), dec!(1)); // $1 / $1000 = 10 bps
        let mut with_gas = make().with_gas_costs(gas);
        with_gas.on_market_event(
            make_event("cex", &symbol, dec!(99.90), dec!(100.00), dec!(100)),
            &fees,
            &HashMap::new(),
            &scoring,
        );
        let opp = with_gas.on_market_event(
            make_event("dex", &symbol, dec!(100.10), dec!(100.20), dec!(100)),
            &fees,
            &HashMap::new(),
            &scoring,
        );
        assert!(
            opp.is_none(),
            "gas on the DEX leg should erase the marginal edge"
        );
    }

    #[test]
    fn skips_same_exchange_and_uses_next_best_venue() {
        let symbol = Symbol::new("BTC/USDT");
        let mut aggregator = Aggregator::new(vec![SymbolConfig {
            symbol: symbol.clone(),
            min_edge_bps: dec!(5),
            max_quote_age: Duration::from_secs(1),
            price_scale: 2,
            trade_size: dec!(1),
            slippage_tolerance_bps: dec!(0),
            trade_notional_usd: None,
            quantity_scale: 4,
        }]);
        let scoring = ScoringConfig {
            min_success_rate: dec!(0.3),
            min_expected_edge_bps: dec!(1),
            miss_penalty_bps: dec!(5),
            warmup_attempts: 3,
            require_breakeven_edge: true,
            min_fill_rate: dec!(0.10),
            skip_penalty_bps: Decimal::ZERO,
            stats_half_life_secs: 1800,
        };

        let mut fees = HashMap::new();
        fees.insert(ExchangeId::new("alpha"), 0);
        fees.insert(ExchangeId::new("beta"), 0);
        fees.insert(ExchangeId::new("gamma"), 0);

        // Realistic spreads: every venue's mid stays within ~10 bps of the
        // consensus so the cross-venue outlier gate (>30 bps) never bites — the
        // point under test is purely next-best-venue selection, not bad-data
        // exclusion. (The original 8%+ gaps now correctly read as an outlier.)
        assert!(
            aggregator
                .on_market_event(
                    make_event("alpha", &symbol, dec!(99.98), dec!(100.00), dec!(1)),
                    &fees,
                    &HashMap::new(),
                    &scoring,
                )
                .is_none()
        );
        assert!(
            aggregator
                .on_market_event(
                    make_event("beta", &symbol, dec!(100.00), dec!(100.02), dec!(1)),
                    &fees,
                    &HashMap::new(),
                    &scoring,
                )
                .is_none()
        );

        // beta jumps its bid to 100.08 → buy alpha (ask 100.00), sell beta ≈ 8 bps.
        let opportunity = aggregator
            .on_market_event(
                make_event("beta", &symbol, dec!(100.08), dec!(100.10), dec!(1)),
                &fees,
                &HashMap::new(),
                &scoring,
            )
            .expect("expected opportunity against second venue");

        assert_eq!(opportunity.buy_exchange, ExchangeId::new("alpha"));
        assert_eq!(opportunity.sell_exchange, ExchangeId::new("beta"));

        // gamma ticks with a slightly higher bid → its tick pairs against the
        // cheapest external ask (alpha), selling on gamma.
        let opportunity = aggregator
            .on_market_event(
                make_event("gamma", &symbol, dec!(100.09), dec!(100.11), dec!(1)),
                &fees,
                &HashMap::new(),
                &scoring,
            )
            .expect("expected opportunity");

        assert_eq!(opportunity.buy_exchange, ExchangeId::new("alpha"));
        assert_eq!(opportunity.sell_exchange, ExchangeId::new("gamma"));
    }

    fn edge_sizing_config(symbol: &Symbol) -> SymbolConfig {
        SymbolConfig {
            symbol: symbol.clone(),
            min_edge_bps: dec!(5),
            max_quote_age: Duration::from_secs(1),
            price_scale: 2,
            trade_size: dec!(1),
            // Explicit 0 opts out of the cushion so the sizing math is
            // isolated from the family floor / vol term.
            slippage_tolerance_bps: dec!(0),
            trade_notional_usd: Some(dec!(100)),
            quantity_scale: 4,
        }
    }

    #[test]
    fn edge_proportional_sizing_scales_notional_with_edge_quality() {
        let symbol = Symbol::new("WETH/USDC");
        // 200 bps net edge vs a 5 bps entry bar = 40× the bar, capped at 4×.
        let mut aggregator = Aggregator::new(vec![edge_sizing_config(&symbol)])
            .with_edge_sizing_max_multiplier(dec!(4));
        aggregator.cooldown = Duration::ZERO;
        let fees = HashMap::new();
        let scoring = permissive_scoring();

        assert!(
            aggregator
                .on_market_event(
                    make_event("a", &symbol, dec!(99.98), dec!(100.00), dec!(100)),
                    &fees,
                    &HashMap::new(),
                    &scoring,
                )
                .is_none()
        );
        let opportunity = aggregator
            .on_market_event(
                make_event("b", &symbol, dec!(102.00), dec!(102.02), dec!(100)),
                &fees,
                &HashMap::new(),
                &scoring,
            )
            .expect("fat edge should clear");
        // Base sizing would be 100 USD / 100 = 1; the 4× cap binds well
        // before the 40× edge ratio.
        assert_eq!(opportunity.quantity, dec!(4));
    }

    #[test]
    fn edge_proportional_sizing_is_flat_without_opt_in_and_depth_clamped_with() {
        let symbol = Symbol::new("WETH/USDC");
        let fees = HashMap::new();
        let scoring = permissive_scoring();

        // Default (no builder opt-in): the same fat edge trades base size.
        let mut flat = Aggregator::new(vec![edge_sizing_config(&symbol)]);
        flat.cooldown = Duration::ZERO;
        flat.on_market_event(
            make_event("a", &symbol, dec!(99.98), dec!(100.00), dec!(100)),
            &fees,
            &HashMap::new(),
            &scoring,
        );
        let opportunity = flat
            .on_market_event(
                make_event("b", &symbol, dec!(102.00), dec!(102.02), dec!(100)),
                &fees,
                &HashMap::new(),
                &scoring,
            )
            .expect("edge should clear");
        assert_eq!(opportunity.quantity, dec!(1));

        // Opted in but the touch only displays 2.5 units: the scaled ask
        // (4 units) is honestly clamped to displayed depth.
        let mut clamped = Aggregator::new(vec![edge_sizing_config(&symbol)])
            .with_edge_sizing_max_multiplier(dec!(4));
        clamped.cooldown = Duration::ZERO;
        clamped.on_market_event(
            make_event("a", &symbol, dec!(99.98), dec!(100.00), dec!(2.5)),
            &fees,
            &HashMap::new(),
            &scoring,
        );
        let opportunity = clamped
            .on_market_event(
                make_event("b", &symbol, dec!(102.00), dec!(102.02), dec!(2.5)),
                &fees,
                &HashMap::new(),
                &scoring,
            )
            .expect("edge should clear");
        assert_eq!(opportunity.quantity, dec!(2.5));
    }

    #[test]
    fn live_volatility_widens_cushion_and_gates_marginal_edges() {
        let symbol = Symbol::new("USDC/USDT");
        let config = SymbolConfig {
            symbol: symbol.clone(),
            min_edge_bps: dec!(5),
            max_quote_age: Duration::from_secs(1),
            price_scale: 4,
            trade_size: dec!(500),
            // Positive → family floor (3 bps for stables) applies, and the
            // live-vol term may raise it further.
            slippage_tolerance_bps: dec!(1),
            trade_notional_usd: Some(dec!(500)),
            quantity_scale: 2,
        };
        let fees = HashMap::new();
        let scoring = permissive_scoring();

        // Control: calm books. 40 bps gross ≥ 2 × 3 bps stable cushion → trades.
        let mut calm = Aggregator::new(vec![config.clone()]);
        calm.cooldown = Duration::ZERO;
        calm.on_market_event(
            make_event("a", &symbol, dec!(0.9999), dec!(1.0000), dec!(1000)),
            &fees,
            &HashMap::new(),
            &scoring,
        );
        let opportunity = calm
            .on_market_event(
                make_event("b", &symbol, dec!(1.0040), dec!(1.0041), dec!(1000)),
                &fees,
                &HashMap::new(),
                &scoring,
            )
            .expect("calm 40 bps edge should clear the 6 bps breakeven bar");
        assert_eq!(opportunity.slippage_tolerance_bps, dec!(3));

        // Whipping venue: the buy leg's book flaps ~100 bps per update, so
        // the measured vol pins the cushion at its 50 bps cap and the same
        // 40 bps edge no longer covers 2 × cushion — reject rather than
        // enter a trade whose hedge will strand.
        let mut choppy = Aggregator::new(vec![config]);
        choppy.cooldown = Duration::ZERO;
        for _ in 0..6 {
            for (bid, ask) in [(dec!(0.9950), dec!(0.9951)), (dec!(1.0050), dec!(1.0051))] {
                choppy.on_market_event(
                    make_event("a", &symbol, bid, ask, dec!(1000)),
                    &fees,
                    &HashMap::new(),
                    &scoring,
                );
            }
        }
        choppy.on_market_event(
            make_event("a", &symbol, dec!(0.9999), dec!(1.0000), dec!(1000)),
            &fees,
            &HashMap::new(),
            &scoring,
        );
        assert!(
            choppy
                .on_market_event(
                    make_event("b", &symbol, dec!(1.0040), dec!(1.0041), dec!(1000)),
                    &fees,
                    &HashMap::new(),
                    &scoring,
                )
                .is_none(),
            "a 40 bps edge on a whipping book must not clear the vol-widened cushion"
        );
    }

    fn refire_scoring() -> ScoringConfig {
        ScoringConfig {
            min_success_rate: dec!(0.3),
            min_expected_edge_bps: dec!(1),
            miss_penalty_bps: dec!(5),
            warmup_attempts: 3,
            require_breakeven_edge: true,
            min_fill_rate: dec!(0.10),
            skip_penalty_bps: Decimal::ZERO,
            stats_half_life_secs: 1800,
        }
    }

    /// A sub-dollar alt (WLD-class): price_scale 4 → tick 0.0001 ≈ 2.4 bps at
    /// $0.42, i.e. a single tick clears the bps floor on its own.
    fn low_priced_aggregator(symbol: &Symbol) -> Aggregator {
        let mut aggregator = Aggregator::new(vec![SymbolConfig {
            symbol: symbol.clone(),
            min_edge_bps: dec!(5),
            max_quote_age: Duration::from_secs(1),
            price_scale: 4,
            trade_size: dec!(100),
            slippage_tolerance_bps: dec!(0),
            trade_notional_usd: None,
            quantity_scale: 4,
        }]);
        // Tiny but non-zero cooldown: the wall-clock timer is satisfied
        // between calls so the price-movement gates are exercised in
        // isolation. (Zero is the backtester sentinel that disables them.)
        aggregator.cooldown = Duration::from_nanos(1);
        aggregator
    }

    /// Execution feedback for a filled trade on the given path — what app.rs
    /// forwards to `on_execution_feedback` when a real fill comes back.
    fn fill_feedback(
        symbol: &Symbol,
        buy: &str,
        sell: &str,
        buy_price: Decimal,
        sell_price: Decimal,
    ) -> ExecutionFeedback {
        ExecutionFeedback {
            path: PathKey {
                symbol: symbol.clone(),
                buy_exchange: ExchangeId::new(buy),
                sell_exchange: ExchangeId::new(sell),
            },
            status: ExecutionStatus::Success,
            realized_edge_bps: None,
            trade: TradeDetails {
                opportunity_id: None,
                buy_price,
                sell_price,
                buy_executed_price: Some(buy_price),
                sell_executed_price: Some(sell_price),
                quantity: dec!(100),
                expected_edge_bps: dec!(0),
                buy_fee_bps: dec!(0),
                sell_fee_bps: dec!(0),
                failure_reason: None,
            },
        }
    }

    /// Execution feedback for a path whose attempt filled nothing (an IOC /
    /// maker miss). Clears the in-flight guard but arms no post-fill dwell.
    fn skip_feedback(symbol: &Symbol, buy: &str, sell: &str) -> ExecutionFeedback {
        let mut fb = fill_feedback(symbol, buy, sell, dec!(1), dec!(1));
        fb.status = ExecutionStatus::Skipped;
        fb
    }

    #[test]
    fn in_flight_path_does_not_re_emit_until_feedback_returns() {
        // The burst pattern: a path is emitted and dispatched to the async
        // executor, then a second tick arrives with a genuine (large) move
        // before the first execution's feedback returns. Without the in-flight
        // guard the executor would run the SAME path twice concurrently — paper
        // mode has no market impact to stop it, and the post-fill dwell can't
        // yet (its feedback hasn't landed). The guard must suppress the second.
        let symbol = Symbol::new("WLD/USDT");
        let mut aggregator = low_priced_aggregator(&symbol);
        let scoring = refire_scoring();
        let mut fees = HashMap::new();
        fees.insert(ExchangeId::new("sushi"), 10);
        fees.insert(ExchangeId::new("pancake"), 10);

        aggregator.on_market_event(
            make_event("sushi", &symbol, dec!(0.4180), dec!(0.4200), dec!(500)),
            &fees,
            &HashMap::new(),
            &scoring,
        );
        let first = aggregator
            .on_market_event(
                make_event("pancake", &symbol, dec!(0.4240), dec!(0.4260), dec!(500)),
                &fees,
                &HashMap::new(),
                &scoring,
            )
            .expect("first detection should fire");

        // No feedback yet — the first execution is still outstanding. A second
        // tick with a LARGE genuine move (well past both re-fire floors, so the
        // move gates would allow it) must NOT dispatch the same path again.
        assert!(
            aggregator
                .on_market_event(
                    make_event("pancake", &symbol, dec!(0.4340), dec!(0.4360), dec!(500)),
                    &fees,
                    &HashMap::new(),
                    &scoring,
                )
                .is_none(),
            "a path with an execution still in flight must not re-emit"
        );

        // The execution reports back as a skip (nothing filled): the guard
        // clears and, since no fill armed the post-fill dwell, the moved book
        // may fire again.
        aggregator.on_execution_feedback(&skip_feedback(
            &symbol,
            &first.buy_exchange.0,
            &first.sell_exchange.0,
        ));
        assert!(
            aggregator
                .on_market_event(
                    make_event("pancake", &symbol, dec!(0.4340), dec!(0.4360), dec!(500)),
                    &fees,
                    &HashMap::new(),
                    &scoring,
                )
                .is_some(),
            "once feedback clears the in-flight guard, a genuinely moved book may fire"
        );
    }

    #[test]
    fn single_tick_jitter_on_low_priced_symbol_does_not_refire() {
        // On a $0.42 symbol with a 0.0001 tick, one tick is ~2.4 bps — above
        // the 2 bps floor — so the bps-only gate let ordinary single-tick
        // flicker re-arm the path every cooldown and the same displayed
        // spread was harvested as a fresh "profit" each second. The tick
        // floor must catch what the bps floor structurally cannot here.
        let symbol = Symbol::new("WLD/USDT");
        let mut aggregator = low_priced_aggregator(&symbol);
        let scoring = refire_scoring();
        let mut fees = HashMap::new();
        fees.insert(ExchangeId::new("sushi"), 10);
        fees.insert(ExchangeId::new("pancake"), 10);

        // Seed the cheap buy leg, then complete the cross — first fire allowed.
        assert!(
            aggregator
                .on_market_event(
                    make_event("sushi", &symbol, dec!(0.4180), dec!(0.4200), dec!(500)),
                    &fees,
                    &HashMap::new(),
                    &scoring,
                )
                .is_none()
        );
        assert!(
            aggregator
                .on_market_event(
                    make_event("pancake", &symbol, dec!(0.4240), dec!(0.4260), dec!(500)),
                    &fees,
                    &HashMap::new(),
                    &scoring,
                )
                .is_some(),
            "the first detection of a fresh edge should fire"
        );

        // Sell bid flickers up ONE tick (0.4240 → 0.4241 ≈ +2.4 bps). That
        // clears the bps floor alone — the exact hole that re-armed the gate
        // on sub-dollar alts — but is under the 2-tick floor: suppress.
        assert!(
            aggregator
                .on_market_event(
                    make_event("pancake", &symbol, dec!(0.4241), dec!(0.4261), dec!(500)),
                    &fees,
                    &HashMap::new(),
                    &scoring,
                )
                .is_none(),
            "a single-tick jitter must not re-fire even though it exceeds 2 bps"
        );

        // The prior attempt resolves (nothing filled), clearing the in-flight
        // guard so the move gate — not the concurrent-dispatch guard — governs
        // the next fire.
        aggregator.on_execution_feedback(&skip_feedback(&symbol, "sushi", "pancake"));

        // A genuine two-tick move from the last fire clears both floors.
        assert!(
            aggregator
                .on_market_event(
                    make_event("pancake", &symbol, dec!(0.4242), dec!(0.4262), dec!(500)),
                    &fees,
                    &HashMap::new(),
                    &scoring,
                )
                .is_some(),
            "a ≥2-tick move is a fresh edge and should fire again"
        );
    }

    #[test]
    fn post_fill_dwell_blocks_refire_until_timer_lapses() {
        let symbol = Symbol::new("WLD/USDT");
        let mut aggregator = low_priced_aggregator(&symbol);
        let scoring = refire_scoring();
        let mut fees = HashMap::new();
        fees.insert(ExchangeId::new("sushi"), 10);
        fees.insert(ExchangeId::new("pancake"), 10);

        aggregator.on_market_event(
            make_event("sushi", &symbol, dec!(0.4180), dec!(0.4200), dec!(500)),
            &fees,
            &HashMap::new(),
            &scoring,
        );
        let opportunity = aggregator
            .on_market_event(
                make_event("pancake", &symbol, dec!(0.4240), dec!(0.4260), dec!(500)),
                &fees,
                &HashMap::new(),
                &scoring,
            )
            .expect("first detection should fire");

        // The trade fills — app.rs feeds the result back, arming the dwell.
        aggregator.on_execution_feedback(&fill_feedback(
            &symbol,
            &opportunity.buy_exchange.0,
            &opportunity.sell_exchange.0,
            opportunity.buy_price,
            opportunity.sell_price,
        ));

        // Even a LARGE genuine move (well past both re-fire floors) must not
        // re-take the path while the post-fill dwell is running: our fill
        // consumed that book, and paper mode has no other market impact.
        assert!(
            aggregator
                .on_market_event(
                    make_event("pancake", &symbol, dec!(0.4340), dec!(0.4360), dec!(500)),
                    &fees,
                    &HashMap::new(),
                    &scoring,
                )
                .is_none(),
            "no re-take of a just-filled path while the dwell timer runs"
        );
    }

    #[test]
    fn post_fill_dwell_requires_touch_off_the_filled_prices() {
        // The oscillation farm: book flickers A → B → A. Each transition
        // clears the move-since-last-FIRE gate, so before this fix the path
        // re-harvested the same two displayed prices forever. The post-fill
        // gate anchors on the FILL's touch instead: returning to the exact
        // prices we already traded is not a new opportunity.
        let symbol = Symbol::new("WLD/USDT");
        let mut aggregator = low_priced_aggregator(&symbol);
        // Zero dwell isolates the price half of the post-fill gate from the
        // timer half (which the test above covers).
        aggregator.set_post_fill_dwell(Duration::ZERO);
        let scoring = refire_scoring();
        let mut fees = HashMap::new();
        fees.insert(ExchangeId::new("sushi"), 10);
        fees.insert(ExchangeId::new("pancake"), 10);

        aggregator.on_market_event(
            make_event("sushi", &symbol, dec!(0.4180), dec!(0.4200), dec!(500)),
            &fees,
            &HashMap::new(),
            &scoring,
        );
        let opportunity = aggregator
            .on_market_event(
                make_event("pancake", &symbol, dec!(0.4240), dec!(0.4260), dec!(500)),
                &fees,
                &HashMap::new(),
                &scoring,
            )
            .expect("first detection should fire");
        aggregator.on_execution_feedback(&fill_feedback(
            &symbol,
            &opportunity.buy_exchange.0,
            &opportunity.sell_exchange.0,
            opportunity.buy_price,
            opportunity.sell_price,
        ));

        // The book genuinely moves well off the filled prices (B): with the
        // dwell timer at zero this is a fresh edge and may fire (not fed back
        // as filled — say this one IOC-missed).
        assert!(
            aggregator
                .on_market_event(
                    make_event("pancake", &symbol, dec!(0.4250), dec!(0.4270), dec!(500)),
                    &fees,
                    &HashMap::new(),
                    &scoring,
                )
                .is_some(),
            "a genuine move off the filled touch may fire once the dwell lapses"
        );

        // ...and flickers straight back to the filled prices (A). The
        // move-since-last-fire gate alone would allow this (B → A is a real
        // move), but we already own the liquidity at A — suppress.
        assert!(
            aggregator
                .on_market_event(
                    make_event("pancake", &symbol, dec!(0.4240), dec!(0.4260), dec!(500)),
                    &fees,
                    &HashMap::new(),
                    &scoring,
                )
                .is_none(),
            "returning to the exact filled touch must not be re-harvested"
        );
    }

    fn delayed_test_aggregator(symbol: &Symbol, delayed: DelayedExitConfig) -> Aggregator {
        let mut aggregator = Aggregator::new(vec![SymbolConfig {
            symbol: symbol.clone(),
            min_edge_bps: dec!(5),
            max_quote_age: Duration::from_secs(1),
            price_scale: 2,
            trade_size: dec!(1),
            trade_notional_usd: Some(dec!(100)),
            quantity_scale: 4,
            slippage_tolerance_bps: Decimal::ZERO,
        }])
        .with_delayed_exit_config(delayed);
        aggregator.cooldown = Duration::ZERO;
        aggregator
    }

    #[test]
    fn delayed_entry_requires_persistent_discount_and_emits_buy_and_hold() {
        let symbol = Symbol::new("BTC/USDT");
        let mut aggregator = delayed_test_aggregator(
            &symbol,
            DelayedExitConfig {
                enabled: true,
                stablecoin_repeg_enabled: false,
                stablecoin_min_consensus_venues: 3,
                stablecoin_max_consensus_deviation_bps: dec!(100),
                stablecoin_grid_levels: 3,
                stablecoin_wall_multiple: dec!(3),
                stablecoin_min_wall_notional: dec!(10000),
                stablecoin_grid_order_ttl_secs: 300,
                min_entry_discount_bps: dec!(30),
                max_entry_discount_bps: dec!(100),
                persistence_ticks: 3,
                max_local_spread_bps: dec!(20),
            },
        );
        let scoring = outlier_scoring();
        let fees = HashMap::from([
            (ExchangeId::new("fair-a"), 100),
            (ExchangeId::new("fair-b"), 100),
            (ExchangeId::new("cheap"), 1),
        ]);
        for venue in ["fair-a", "fair-b"] {
            let _ = aggregator.on_market_event(
                make_event(venue, &symbol, dec!(99.99), dec!(100.01), dec!(10)),
                &fees,
                &HashMap::new(),
                &scoring,
            );
        }
        for _ in 0..2 {
            assert!(
                aggregator
                    .on_market_event(
                        make_event("cheap", &symbol, dec!(99.49), dec!(99.50), dec!(10)),
                        &fees,
                        &HashMap::new(),
                        &scoring,
                    )
                    .is_none()
            );
        }
        let opportunity = aggregator
            .on_market_event(
                make_event("cheap", &symbol, dec!(99.49), dec!(99.50), dec!(10)),
                &fees,
                &HashMap::new(),
                &scoring,
            )
            .expect("third persistent discount should open a delayed entry");
        assert!(matches!(opportunity.plan, ExecutionPlan::BuyAndHold));
        assert_eq!(opportunity.buy_exchange, ExchangeId::new("cheap"));
        assert_eq!(opportunity.sell_exchange, opportunity.buy_exchange);
    }

    #[test]
    fn delayed_entry_respects_learned_route_quality_gate() {
        let symbol = Symbol::new("BTC/USDT");
        let mut aggregator = delayed_test_aggregator(
            &symbol,
            DelayedExitConfig {
                enabled: true,
                stablecoin_repeg_enabled: false,
                stablecoin_min_consensus_venues: 3,
                stablecoin_max_consensus_deviation_bps: dec!(100),
                stablecoin_grid_levels: 3,
                stablecoin_wall_multiple: dec!(3),
                stablecoin_min_wall_notional: dec!(10000),
                stablecoin_grid_order_ttl_secs: 300,
                min_entry_discount_bps: dec!(30),
                max_entry_discount_bps: dec!(100),
                persistence_ticks: 1,
                max_local_spread_bps: dec!(20),
            },
        );
        let scoring = outlier_scoring();
        let fees = HashMap::from([
            (ExchangeId::new("fair-a"), 100),
            (ExchangeId::new("fair-b"), 100),
            (ExchangeId::new("cheap"), 1),
        ]);
        for venue in ["fair-a", "fair-b"] {
            let _ = aggregator.on_market_event(
                make_event(venue, &symbol, dec!(99.99), dec!(100.01), dec!(10)),
                &fees,
                &HashMap::new(),
                &scoring,
            );
        }

        let path = PathKey {
            symbol: symbol.clone(),
            buy_exchange: ExchangeId::new("cheap"),
            sell_exchange: ExchangeId::new("cheap"),
        };
        let stats = HashMap::from([(
            path,
            PathStats {
                attempts: 10,
                successes: 0,
                skipped: 0,
                hedged_failures: 10,
                hard_failures: 0,
                last_attempt_at: Some(Instant::now()),
                realized_edge_sum_bps: Decimal::ZERO,
                detected_edge_sum_bps: Decimal::ZERO,
            },
        )]);
        assert!(aggregator
            .on_market_event(
                make_event("cheap", &symbol, dec!(99.49), dec!(99.50), dec!(10)),
                &fees,
                &stats,
                &scoring,
            )
            .is_none());
    }

    /// The grid buys and sells on one exchange, so a pair listed on a single
    /// venue is not the "cross-venue arbitrage needs two exchanges" case. What
    /// it does give up is the cross-venue peg confirmation, so it has to be
    /// asked for explicitly by lowering the consensus requirement to one.
    #[test]
    fn a_single_venue_stablecoin_pair_trades_the_grid_when_consensus_is_set_to_one() {
        let symbol = Symbol::new("USDF/USDT");
        let config = |venues: usize| DelayedExitConfig {
            enabled: false,
            stablecoin_repeg_enabled: true,
            stablecoin_min_consensus_venues: venues,
            stablecoin_max_consensus_deviation_bps: dec!(100),
            stablecoin_grid_levels: 3,
            stablecoin_wall_multiple: dec!(3),
            stablecoin_min_wall_notional: dec!(10000),
            stablecoin_grid_order_ttl_secs: 300,
            min_entry_discount_bps: dec!(10),
            max_entry_discount_bps: dec!(200),
            persistence_ticks: 1,
            max_local_spread_bps: dec!(25),
        };
        let mut scoring = outlier_scoring();
        scoring.require_breakeven_edge = false;
        let fees = HashMap::from([(ExchangeId::new("only"), 1)]);
        let single_venue_tick = |aggregator: &mut Aggregator| {
            aggregator.on_market_event(
                make_event("only", &symbol, dec!(0.9968), dec!(0.9970), dec!(10_000)),
                &fees,
                &HashMap::new(),
                &scoring,
            )
        };

        // Default of three: one venue cannot confirm the peg, so nothing fires.
        let mut strict = delayed_test_aggregator(&symbol, config(3));
        assert!(single_venue_tick(&mut strict).is_none());

        let mut permissive = delayed_test_aggregator(&symbol, config(1));
        let opportunity = single_venue_tick(&mut permissive)
            .expect("a single-venue grid pair should trade when consensus is set to one");
        assert!(matches!(opportunity.plan, ExecutionPlan::StablecoinRepeg { .. }));
        assert_eq!(opportunity.buy_exchange, opportunity.sell_exchange);
    }

    /// Lowering the requirement is not a bypass: the pair still has to be on
    /// peg. A single venue quoting far off 1.00 is exactly the case the
    /// deviation ceiling exists for, and with no peers there is nothing to
    /// cross-check it against.
    #[test]
    fn single_venue_mode_still_refuses_an_off_peg_market() {
        let symbol = Symbol::new("USDF/USDT");
        let mut aggregator = delayed_test_aggregator(
            &symbol,
            DelayedExitConfig {
                enabled: false,
                stablecoin_repeg_enabled: true,
                stablecoin_min_consensus_venues: 1,
                stablecoin_max_consensus_deviation_bps: dec!(100),
                stablecoin_grid_levels: 3,
                stablecoin_wall_multiple: dec!(3),
                stablecoin_min_wall_notional: dec!(10000),
                stablecoin_grid_order_ttl_secs: 300,
                min_entry_discount_bps: dec!(10),
                max_entry_discount_bps: dec!(2000),
                persistence_ticks: 1,
                max_local_spread_bps: dec!(25),
            },
        );
        let mut scoring = outlier_scoring();
        scoring.require_breakeven_edge = false;
        let fees = HashMap::from([(ExchangeId::new("only"), 1)]);
        assert!(
            aggregator
                .on_market_event(
                    make_event("only", &symbol, dec!(0.94), dec!(0.95), dec!(10_000)),
                    &fees,
                    &HashMap::new(),
                    &scoring,
                )
                .is_none()
        );
    }

    /// One-venue grid config used by the three tests below.
    #[cfg(test)]
    fn grid_only_config() -> DelayedExitConfig {
        DelayedExitConfig {
            enabled: false,
            stablecoin_repeg_enabled: true,
            stablecoin_min_consensus_venues: 1,
            stablecoin_max_consensus_deviation_bps: dec!(100),
            stablecoin_grid_levels: 3,
            stablecoin_wall_multiple: dec!(3),
            stablecoin_min_wall_notional: dec!(10000),
            stablecoin_grid_order_ttl_secs: 300,
            min_entry_discount_bps: dec!(10),
            max_entry_discount_bps: dec!(200),
            persistence_ticks: 1,
            max_local_spread_bps: dec!(25),
        }
    }

    /// The grid enters with a post-only resting bid, so its entry leg pays the
    /// maker rate. Charging it a second taker leg is not conservatism, it is a
    /// wrong number: on a 10bps venue it doubles the assumed cost of a trade
    /// whose entire edge is ~15bps and makes the gate unsatisfiable, which is
    /// how a correctly-wired grid ends up placing no orders for a full day.
    #[test]
    fn the_grid_pays_the_maker_fee_it_actually_posts_at_not_two_taker_legs() {
        let symbol = Symbol::new("USDF/USDT");
        let venue = ExchangeId::new("only");
        let mut scoring = outlier_scoring();
        scoring.require_breakeven_edge = false;
        // 10bps taker, free maker — the zero-fee stablecoin promotion this
        // method is built around.
        let taker = HashMap::from([(venue.clone(), 10)]);
        let maker = HashMap::from([(venue.clone(), 0)]);
        // 15bps below peg: clears 5bps min edge at maker+taker (15-10=5), and
        // cannot clear it at taker+taker (15-20=-5).
        let tick = |aggregator: &mut Aggregator| {
            aggregator.on_market_event(
                make_event("only", &symbol, dec!(0.9984), dec!(0.9985), dec!(10_000)),
                &taker,
                &HashMap::new(),
                &scoring,
            )
        };

        let mut aggregator = delayed_test_aggregator(&symbol, grid_only_config())
            .with_maker_config(crate::config::ExecutionStyle::Taker, maker);
        let opportunity = tick(&mut aggregator)
            .expect("a maker-entry grid should clear its edge bar on a free-maker venue");
        assert_eq!(
            opportunity.buy_fee_bps,
            dec!(0),
            "entry leg is posted, not crossed"
        );
        assert_eq!(
            opportunity.sell_fee_bps,
            dec!(10),
            "exit may fall back to a taker sell"
        );

        // Same market, same discount, but the venue charges to post: now the
        // trade genuinely does not clear and must not fire.
        let mut costly = delayed_test_aggregator(&symbol, grid_only_config())
            .with_maker_config(crate::config::ExecutionStyle::Taker, HashMap::from([(venue, 10)]));
        assert!(tick(&mut costly).is_none());
    }

    /// A grid runs both legs on one venue, and the cross-venue near-miss scan
    /// skips same-exchange pairs — so before this the strategy had no way to
    /// report anything at all, and "no trades" was indistinguishable from "no
    /// opportunity". It must say which gate blocked it and by how much.
    #[test]
    fn a_blocked_grid_reports_a_same_venue_near_miss_rather_than_staying_silent() {
        let symbol = Symbol::new("USDF/USDT");
        let venue = ExchangeId::new("only");
        let mut scoring = outlier_scoring();
        scoring.require_breakeven_edge = false;
        // 30bps each side: no realistic peg dip covers it.
        let taker = HashMap::from([(venue.clone(), 30)]);
        let mut aggregator = delayed_test_aggregator(&symbol, grid_only_config())
            .with_maker_config(crate::config::ExecutionStyle::Taker, HashMap::from([(venue.clone(), 30)]));

        assert!(
            aggregator
                .on_market_event(
                    make_event("only", &symbol, dec!(0.9984), dec!(0.9985), dec!(10_000)),
                    &taker,
                    &HashMap::new(),
                    &scoring,
                )
                .is_none()
        );

        let miss = aggregator
            .take_near_miss()
            .expect("a blocked grid must explain itself");
        assert_eq!(miss.buy_exchange, venue);
        assert_eq!(
            miss.sell_exchange, venue,
            "the grid is a same-venue strategy"
        );
        assert_eq!(
            miss.gross_spread_bps, 15,
            "the market did offer 15bps below peg"
        );
        assert_eq!(miss.buy_fee_bps + miss.sell_fee_bps, 60);
        assert_eq!(miss.reason, "discount too thin to cover fees + min edge");
        assert!(miss.short_by_bps > 0, "must quantify how far short it fell");
    }

    /// A pegged stablecoin holds the same top-of-book for minutes at a time.
    /// That is the sticky market the grid exists to trade, not a dead feed —
    /// but the price-frozen rule caps out at three seconds, so it rejected
    /// every tick of exactly the condition the strategy is premised on. Feed
    /// liveness is still enforced through the quote's own age.
    #[test]
    fn a_pegged_book_that_has_not_ticked_is_still_tradeable_by_the_grid() {
        let symbol = Symbol::new("USDF/USDT");
        let venue = ExchangeId::new("only");
        let mut scoring = outlier_scoring();
        scoring.require_breakeven_edge = false;
        let taker = HashMap::from([(venue.clone(), 0)]);
        let mut aggregator = delayed_test_aggregator(&symbol, grid_only_config())
            .with_maker_config(
                crate::config::ExecutionStyle::Taker,
                HashMap::from([(venue.clone(), 0)]),
            );

        // Feed the identical top-of-book repeatedly: `price_changed_at` stops
        // advancing, which is what the frozen rule keys off.
        let event = || make_event("only", &symbol, dec!(0.9984), dec!(0.9985), dec!(10_000));
        assert!(
            aggregator
                .on_market_event(event(), &taker, &HashMap::new(), &scoring)
                .is_some(),
            "first tick should trade"
        );
        std::thread::sleep(Duration::from_millis(20));
        // A repeat of the same price must still be tradeable, and must not be
        // rejected as untradeable.
        aggregator.cooldown = Duration::ZERO;
        let _ = aggregator.on_market_event(event(), &taker, &HashMap::new(), &scoring);
        if let Some(miss) = aggregator.take_near_miss() {
            assert!(
                !miss.reason.contains("untradeable"),
                "an unchanged peg must not read as untradeable, got: {}",
                miss.reason
            );
        }
    }

    /// Near-miss rows are the surface for debugging fee-sensitive spreads, so a
    /// rejection that reports "0 + 0 bps" reads as "this venue is free" — the
    /// opposite of the truth and indistinguishable from a real zero-fee
    /// promotion. Fees are resolved before the gates so every rejection carries
    /// them, including ones that fail before a price is ever measured.
    #[test]
    fn a_gate_rejection_still_reports_the_pairs_real_fees() {
        let symbol = Symbol::new("USDF/USDT");
        let venue = ExchangeId::new("only");
        let mut scoring = outlier_scoring();
        scoring.require_breakeven_edge = false;
        let taker = HashMap::from([(venue.clone(), 7)]);
        // Consensus set to three venues on a one-venue book: rejects at the
        // peg-health gate, before any discount is computed.
        let mut aggregator = delayed_test_aggregator(
            &symbol,
            DelayedExitConfig {
                stablecoin_min_consensus_venues: 3,
                ..grid_only_config()
            },
        )
        .with_maker_config(
            crate::config::ExecutionStyle::Taker,
            HashMap::from([(venue.clone(), 2)]),
        );

        assert!(
            aggregator
                .on_market_event(
                    make_event("only", &symbol, dec!(0.9984), dec!(0.9985), dec!(10_000)),
                    &taker,
                    &HashMap::new(),
                    &scoring,
                )
                .is_none()
        );

        let miss = aggregator.take_near_miss().expect("gate must be reported");
        assert_eq!(miss.buy_fee_bps, 2, "entry is posted, so it pays maker");
        assert_eq!(miss.sell_fee_bps, 7, "exit may fall back to a taker sell");
    }

    /// The grid enters post-only and can exit resting, so a maker-style profile
    /// is a natural home for it. It used to be routed exclusively through
    /// maker-then-hedge, which needs a cross-venue pair — so enabling the grid
    /// on a maker bot produced a bot that could never trade and never explained
    /// itself.
    #[test]
    fn a_maker_style_profile_still_runs_the_stablecoin_grid() {
        let symbol = Symbol::new("USDF/USDT");
        let venue = ExchangeId::new("only");
        let mut scoring = outlier_scoring();
        scoring.require_breakeven_edge = false;
        let taker = HashMap::from([(venue.clone(), 10)]);
        let mut aggregator = delayed_test_aggregator(&symbol, grid_only_config())
            .with_maker_config(
                crate::config::ExecutionStyle::Maker,
                HashMap::from([(venue.clone(), 0)]),
            );

        let opportunity = aggregator
            .on_market_event(
                make_event("only", &symbol, dec!(0.9984), dec!(0.9985), dec!(10_000)),
                &taker,
                &HashMap::new(),
                &scoring,
            )
            .expect("a maker profile with the grid enabled must still trade the grid");
        assert!(matches!(opportunity.plan, ExecutionPlan::StablecoinRepeg { .. }));
        assert_eq!(opportunity.buy_exchange, opportunity.sell_exchange);
    }

    /// The answer of last resort. Every near-miss scan enumerates *venue pairs*
    /// and skips same-exchange ones, so a one-venue book produced no trade, no
    /// near-miss and no log line — a running bot was indistinguishable from a
    /// dead one. Whatever the book looks like, the operator gets a row.
    #[test]
    fn a_one_venue_book_reports_why_instead_of_nothing_at_all() {
        let symbol = Symbol::new("BTC/USDT");
        let mut scoring = outlier_scoring();
        scoring.require_breakeven_edge = false;
        // Plain taker profile, no delayed path enabled: previously the exact
        // shape that returned in total silence.
        let mut aggregator = delayed_test_aggregator(
            &symbol,
            DelayedExitConfig {
                enabled: false,
                stablecoin_repeg_enabled: false,
                ..grid_only_config()
            },
        );
        let fees = HashMap::from([(ExchangeId::new("only"), 10)]);

        assert!(
            aggregator
                .on_market_event(
                    make_event("only", &symbol, dec!(100), dec!(100.1), dec!(10)),
                    &fees,
                    &HashMap::new(),
                    &scoring,
                )
                .is_none()
        );

        let miss = aggregator
            .take_near_miss()
            .expect("a one-venue book must still produce an explanation");
        assert!(
            miss.reason.contains("only one venue quoting"),
            "unexpected reason: {}",
            miss.reason
        );
        assert_eq!(miss.gross_spread_bps, 0, "no pair existed, so nothing was measured");
    }

    /// The peg-health gate is the most common silent blocker: a grid pointed at
    /// a pair that only lists on one venue, left on the default requirement of
    /// three, rejects every tick forever. Say so instead of nothing.
    #[test]
    fn a_grid_short_of_consensus_venues_names_that_gate() {
        let symbol = Symbol::new("USDF/USDT");
        let mut scoring = outlier_scoring();
        scoring.require_breakeven_edge = false;
        let taker = HashMap::from([(ExchangeId::new("only"), 0)]);
        let mut aggregator = delayed_test_aggregator(
            &symbol,
            DelayedExitConfig {
                stablecoin_min_consensus_venues: 3,
                ..grid_only_config()
            },
        );

        assert!(
            aggregator
                .on_market_event(
                    make_event("only", &symbol, dec!(0.9984), dec!(0.9985), dec!(10_000)),
                    &taker,
                    &HashMap::new(),
                    &scoring,
                )
                .is_none()
        );

        let miss = aggregator
            .take_near_miss()
            .expect("the consensus gate must be visible, not silent");
        assert_eq!(
            miss.reason,
            "fewer fresh venues quoting than min consensus venues"
        );
    }

    #[test]
    fn stablecoin_repeg_requires_opt_in_and_healthy_multivenue_consensus() {
        let symbol = Symbol::new("USDC/USDT");
        let mut aggregator = delayed_test_aggregator(
            &symbol,
            DelayedExitConfig {
                enabled: false,
                stablecoin_repeg_enabled: true,
                stablecoin_min_consensus_venues: 3,
                stablecoin_max_consensus_deviation_bps: dec!(100),
                stablecoin_grid_levels: 3,
                stablecoin_wall_multiple: dec!(3),
                stablecoin_min_wall_notional: dec!(10000),
                stablecoin_grid_order_ttl_secs: 300,
                min_entry_discount_bps: dec!(10),
                max_entry_discount_bps: dec!(200),
                persistence_ticks: 1,
                max_local_spread_bps: dec!(25),
            },
        );
        let scoring = outlier_scoring();
        let fees = HashMap::from([
            (ExchangeId::new("fair-a"), 300),
            (ExchangeId::new("fair-b"), 300),
            (ExchangeId::new("fair-c"), 300),
            (ExchangeId::new("fair-d"), 300),
            (ExchangeId::new("cheap"), 1),
        ]);
        for venue in ["fair-a", "fair-b", "fair-c", "fair-d"] {
            let _ = aggregator.on_market_event(
                make_event(venue, &symbol, dec!(0.9999), dec!(1.0001), dec!(10_000)),
                &fees,
                &HashMap::new(),
                &scoring,
            );
        }
        let opportunity = aggregator
            .on_market_event(
                make_event("cheap", &symbol, dec!(0.9968), dec!(0.9970), dec!(10_000)),
                &fees,
                &HashMap::new(),
                &scoring,
            )
            .expect("venue-local stablecoin discount should qualify");
        assert!(matches!(opportunity.plan, ExecutionPlan::StablecoinRepeg { .. }));
        assert!(opportunity.sell_price >= dec!(0.9999));
    }

    #[test]
    fn immediate_arbitrage_has_priority_over_delayed_entry() {
        let symbol = Symbol::new("BTC/USDT");
        let mut aggregator = delayed_test_aggregator(
            &symbol,
            DelayedExitConfig {
                enabled: true,
                stablecoin_repeg_enabled: false,
                stablecoin_min_consensus_venues: 3,
                stablecoin_max_consensus_deviation_bps: dec!(100),
                stablecoin_grid_levels: 3,
                stablecoin_wall_multiple: dec!(3),
                stablecoin_min_wall_notional: dec!(10000),
                stablecoin_grid_order_ttl_secs: 300,
                min_entry_discount_bps: dec!(10),
                max_entry_discount_bps: dec!(100),
                persistence_ticks: 1,
                max_local_spread_bps: dec!(20),
            },
        );
        let scoring = outlier_scoring();
        let fees = HashMap::new();
        for venue in ["a", "b"] {
            let _ = aggregator.on_market_event(
                make_event(venue, &symbol, dec!(99.99), dec!(100.01), dec!(10)),
                &fees,
                &HashMap::new(),
                &scoring,
            );
        }
        let opportunity = aggregator
            .on_market_event(
                make_event("cheap", &symbol, dec!(99.78), dec!(99.80), dec!(10)),
                &fees,
                &HashMap::new(),
                &scoring,
            )
            .expect("crossed books should emit immediate arbitrage");
        assert!(matches!(opportunity.plan, ExecutionPlan::Taker));
        assert_ne!(opportunity.buy_exchange, opportunity.sell_exchange);
    }

    #[test]
    fn delayed_entry_rejects_implausible_gap_and_stable_pair() {
        let scoring = outlier_scoring();
        let fees = HashMap::new();
        let delayed = DelayedExitConfig {
            enabled: true,
            stablecoin_repeg_enabled: false,
            stablecoin_min_consensus_venues: 3,
            stablecoin_max_consensus_deviation_bps: dec!(100),
            stablecoin_grid_levels: 3,
            stablecoin_wall_multiple: dec!(3),
            stablecoin_min_wall_notional: dec!(10000),
            stablecoin_grid_order_ttl_secs: 300,
            min_entry_discount_bps: dec!(20),
            max_entry_discount_bps: dec!(100),
            persistence_ticks: 1,
            max_local_spread_bps: dec!(30),
        };
        for symbol in [Symbol::new("BTC/USDT"), Symbol::new("USDC/USDT")] {
            let mut aggregator = delayed_test_aggregator(&symbol, delayed.clone());
            for venue in ["a", "b"] {
                let _ = aggregator.on_market_event(
                    make_event(venue, &symbol, dec!(99.99), dec!(100.01), dec!(1000)),
                    &fees,
                    &HashMap::new(),
                    &scoring,
                );
            }
            assert!(
                aggregator
                    .on_market_event(
                        make_event("cheap", &symbol, dec!(97.9), dec!(98), dec!(1000)),
                        &fees,
                        &HashMap::new(),
                        &scoring,
                    )
                    .is_none()
            );
        }
    }
}
