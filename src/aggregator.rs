use crate::config::{
    AllocationConfig, DelayedExitConfig, ExecutionStyle, SymbolConfig, TriangleConfig,
    min_price_scale_for, venue_max_price_scale, venue_max_quantity_scale, venue_min_notional_quote,
};
use crate::domain::{
    ArbOpportunity, ExchangeId, ExecutionFeedback, ExecutionPlan, ExecutionStatus, MarketEvent,
    PathKey, Quote, Side, Symbol,
};
use crate::gas_oracle::GasCosts;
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

/// Ceiling on how long the near-miss panel may stay silent about a symbol that
/// is still being evaluated every tick. The row-change gate above exists to stop
/// a parked book re-posting an identical row every cadence, but taken alone it
/// makes "nothing to report" and "this bot died two days ago" look the same on
/// screen. Re-posting the unchanged row on this much slower beat keeps the panel
/// a liveness signal (~4 rows/hour/symbol) without returning to the per-cadence
/// spam it replaced.
const NEARMISS_REPOST_AFTER: Duration = Duration::from_secs(900);

/// Sub-buckets the stablecoin grid's range window
/// (`DelayedExitConfig::stablecoin_range_window_secs`) is divided into.
///
/// Chronological order is what makes a forward swing measurable at all - two
/// tumbling buckets can say "it was here and now it is there" but not "it went
/// down and then came back". Twelve is enough resolution to place a low before
/// or after a high across a day (two-hour granularity) while keeping the query
/// a fixed twelve-step scan on a struct that lives per venue per symbol.
const GRID_RANGE_BUCKETS: usize = 12;

/// A chronological ring of `(high, low)` observations spanning the grid's range
/// window, one entry per [`GRID_RANGE_BUCKETS`]-th of it.
///
/// This replaced a pair of tumbling buckets holding a running high and low. The
/// pair could express how far apart the extremes of a window were and nothing
/// about their order, which is the only thing a grid cares about: buying a
/// support pays only if the market later trades back up. Keeping the sequence
/// lets [`Self::forward_swing_bps`] answer that directly instead of
/// approximating it with "was the high recent", a proxy that went slack
/// whenever the window was long enough to be useful.
///
/// Highs are best *ask* and lows are best *bid*, deliberately: that is the
/// round trip the grid actually performs - rest a bid near a support, sell into
/// a resistance - so the measured travel is denominated the same way as the
/// move the executor will ask for.
#[derive(Debug, Clone, Copy, PartialEq)]
struct RangeRing {
    /// `buckets[head]` is the bucket currently filling; earlier buckets walk
    /// backwards from it, wrapping. A never-written slot is `(0, 0)`.
    buckets: [(Decimal, Decimal); GRID_RANGE_BUCKETS],
    head: usize,
    bucket_started_at: Instant,
}

impl RangeRing {
    fn seeded(ask: Decimal, bid: Decimal, at: Instant) -> Self {
        let mut ring = Self {
            buckets: [(Decimal::ZERO, Decimal::ZERO); GRID_RANGE_BUCKETS],
            head: 0,
            bucket_started_at: at,
        };
        ring.buckets[0] = (ask.max(Decimal::ZERO), bid.max(Decimal::ZERO));
        ring
    }

    /// Fold one quote in, rolling the ring forward first if the filling bucket
    /// has expired. Buckets skipped entirely (a feed that went quiet, or a
    /// market nobody quoted) are cleared rather than carried, so a stale high
    /// ages out on schedule instead of persisting until the next tick happens
    /// to arrive.
    fn observe(&mut self, ask: Decimal, bid: Decimal, at: Instant, bucket_window: Duration) {
        let bucket_window = bucket_window.max(Duration::from_millis(1));
        let elapsed = at.saturating_duration_since(self.bucket_started_at);
        let rolls = (elapsed.as_millis() / bucket_window.as_millis().max(1)) as usize;
        if rolls > 0 {
            for step in 1..=rolls.min(GRID_RANGE_BUCKETS) {
                self.buckets[(self.head + step) % GRID_RANGE_BUCKETS] =
                    (Decimal::ZERO, Decimal::ZERO);
            }
            self.head = (self.head + rolls) % GRID_RANGE_BUCKETS;
            self.bucket_started_at = at;
        }
        let (high, low) = &mut self.buckets[self.head];
        if ask > *high {
            *high = ask;
        }
        // Zero means "nothing recorded in this bucket yet", not a real low, so
        // the first observation seeds it rather than losing to it.
        if bid > Decimal::ZERO && (*low <= Decimal::ZERO || bid < *low) {
            *low = bid;
        }
    }

    /// Buckets oldest-first. The head is the newest, so the walk starts just
    /// past it and wraps around to land on it last.
    fn chronological(&self) -> impl Iterator<Item = (Decimal, Decimal)> + '_ {
        (1..=GRID_RANGE_BUCKETS).map(|step| self.buckets[(self.head + step) % GRID_RANGE_BUCKETS])
    }

    fn high(&self) -> Decimal {
        self.buckets
            .iter()
            .map(|(high, _)| *high)
            .fold(Decimal::ZERO, Decimal::max)
    }

    /// The largest low-to-later-high move the ring holds, in bps.
    fn forward_swing_bps(&self) -> Decimal {
        let series: Vec<(Decimal, Decimal)> = self.chronological().collect();
        crate::stablecoin_grid::max_forward_swing_bps(&series)
    }
}

/// How often the book-state fallback may be recorded per symbol. It carries no
/// prices, so it is a status line rather than something to scroll through, and
/// it gets its *own* budget: sharing `NEARMISS_RECORD_EVERY` would let a tick
/// with no usable pair spend the allowance that the next tick's real near-miss
/// needs, silently starving the rows that actually carry numbers.
const BOOK_STATE_RECORD_EVERY: Duration = Duration::from_secs(60);

/// Multiple of a symbol's own freshness window (`max_quote_age`) after which an
/// *unchanged* price reads as a thin / heartbeating feed rather than a live
/// market. A genuine cross-venue gap on a liquid pair is constantly re-priced;
/// a price frozen for several freshness windows is the classic source of
/// phantom, persistent cross-venue "edges" (one venue's stale quote vs
/// another's live one). The old flat 5 s bar was far too loose - a venue
/// re-pricing a liquid alt every 1-4 s sailed through it while still feeding a
/// dead gap. Deriving the bar from `max_quote_age` holds a fast book to a
/// tighter standard than a slow one.
const STALE_QUOTE_AGE_MULTIPLE: u32 = 3;

/// Floor on the price-frozen threshold, so a momentarily-quiet but healthy
/// liquid book (no print for a beat) isn't misread as a dead feed.
const STALE_QUOTE_FLOOR: Duration = Duration::from_millis(1500);

/// Ceiling on the price-frozen threshold. Caps slow/illiquid configs (large
/// `max_quote_age`) so even they reject a genuinely frozen leg within a few
/// seconds - still far tighter than the old flat 5 s for fast pairs.
const STALE_QUOTE_CEILING: Duration = Duration::from_secs(3);

/// How long a leg's top-of-book price may sit unchanged before it's treated as
/// frozen (a stale/thin feed). Scaled off the symbol's own freshness window
/// (`max_quote_age`) and clamped to `[STALE_QUOTE_FLOOR, STALE_QUOTE_CEILING]`.
/// See [`STALE_QUOTE_AGE_MULTIPLE`] for the rationale.
fn frozen_after(max_quote_age: Duration) -> Duration {
    (max_quote_age * STALE_QUOTE_AGE_MULTIPLE).clamp(STALE_QUOTE_FLOOR, STALE_QUOTE_CEILING)
}

/// How often the stale/off-peg rejection diagnostic may log. Throttled like
/// the near-miss log since the check runs per quote tick.
const STALE_LOG_EVERY: Duration = Duration::from_secs(15);

/// Minimum combined top-of-book move (bps, summed across both executing
/// touches) required before the same path may re-fire once its wall-clock
/// cooldown lapses. The old gate only blocked a *byte-identical* re-quote, so a
/// feed that jittered either touch by a single tick re-fired the same phantom
/// edge indefinitely - the dominant source of the runaway paper P&L. Requiring
/// a real move means a re-fire reflects a genuinely new book, not heartbeat
/// noise. Only applied in live/paper mode (`cooldown > 0`); the backtester's
/// zero-cooldown replay path is untouched.
const REFIRE_MIN_MOVE_BPS: Decimal = dec!(2);

/// Companion floor to [`REFIRE_MIN_MOVE_BPS`], denominated in the symbol's own
/// price ticks (summed across both executing touches). The bps floor alone is
/// defeated on low-priced symbols: on a sub-dollar alt one tick already exceeds
/// 2 bps (WLD at ~$0.42 with a 0.0001 tick is ~2.4 bps/tick), so ordinary
/// single-tick top-of-book flicker re-armed the gate every cooldown and the
/// same displayed spread was harvested as a fresh trade each second - the
/// dominant inflation in weekly paper P&L. Requiring >=2 ticks combined means a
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
/// every cooldown. After the dwell the path additionally needs a genuine
/// touch move off the filled prices (see [`same_book_requote`]) before it may
/// fire again. Only armed by execution feedback (`on_execution_feedback`);
/// the backtester never feeds fills back, so its replay path is untouched.
const POST_FILL_DWELL: Duration = Duration::from_secs(5);

/// Safety timeout on the per-path in-flight guard. While a path has an
/// execution outstanding (emitted but no feedback yet), it is barred from
/// re-emitting - the executor runs paths concurrently, so without this a
/// persistent displayed dislocation is dispatched several times in the same
/// second (the burst pattern that survives the re-fire/dwell gates: the price
/// jitters enough to pass the move gate, but the first fill's feedback - which
/// arms the post-fill dwell - hasn't returned yet). Live, the first order's
/// fill moves the book before the second is sent; paper mode has no such
/// impact, so this guard stands in for it. The timeout only matters if a
/// feedback message is ever lost: it caps how long a path can stay wrongly
/// blocked, comfortably above any single execution (maker TTL + hedge +
/// latency).
const IN_FLIGHT_TIMEOUT: Duration = Duration::from_secs(15);

/// Minimum spacing between two stablecoin-grid entry attempts on one market.
///
/// The grid is exempt from the top-of-book re-fire gates (see the emission path
/// for why), so it needs a throttle of its own or the ordinary 500ms cooldown
/// would let it re-attempt twice a second. That matters because a refused
/// attempt is not free: the executor fetches L2 and every refusal writes a trade
/// row and a log line, so a market whose book simply cannot arm an order would
/// bury the operator in its own diagnostics. Attempts are not the binding
/// constraint on a grid anyway - a successful one occupies the market for its
/// whole resting TTL, minutes rather than seconds - so this only limits how fast
/// a *rejected* attempt is retried.
const GRID_REENTRY_EVERY: Duration = Duration::from_secs(15);

/// How long a path stays blocked as in-flight, given what its plan actually
/// does. [`IN_FLIGHT_TIMEOUT`] is sized for an execution that reports back in
/// seconds; the stablecoin grid instead rests a post-only bid for its full
/// configured TTL - five minutes by default - and only then says whether it
/// filled. Timing that out at fifteen seconds means the aggregator re-emits the
/// same market twenty times per resting order, and the executor refuses every
/// one of them ("a stablecoin support order is already resting"), burying the
/// real diagnostics under churn. The safety slack keeps this a lost-feedback
/// backstop rather than a second, tighter cooldown.
fn in_flight_budget(plan: &ExecutionPlan) -> Duration {
    match plan {
        ExecutionPlan::StablecoinRepeg {
            resting_ttl_secs, ..
        } => Duration::from_secs(*resting_ttl_secs) + IN_FLIGHT_TIMEOUT,
        _ => IN_FLIGHT_TIMEOUT,
    }
}

/// EWMA weight for the per-venue live-volatility estimate (see
/// [`QuoteLevel::vol_bps_per_sec`]). One observation contributes 25%, so a
/// single spike decays over ~4-5 subsequent calm updates and a lone jump can't
/// permanently poison a symbol's cushion.
const VOL_EWMA_ALPHA: Decimal = dec!(0.25);

/// Floor on the inter-update interval used when converting an observed mid
/// move into a per-second rate. Two updates that arrive (nearly)
/// back-to-back would otherwise divide by ~zero and register an absurd
/// rate; clamping to 50 ms (a realistic fast feed interval) bounds the
/// contribution of any single observation.
const VOL_SAMPLE_FLOOR_MS: i64 = 50;

/// How much of one second of measured volatility the adaptive cushion must
/// cover. The stranding window (buy fill -> hedge IOC arrival) is a couple
/// hundred ms; half a second of drift is a conservative cover for it.
const VOL_CUSHION_WINDOW_SECS: Decimal = dec!(0.5);

/// Ceiling on the volatility-derived cushion term, in bps. Beyond this the
/// tape is moving so fast that no cushion honestly protects a sequential
/// two-leg fill - the breakeven gate (which scales with the cushion) will
/// demand a correspondingly huge edge, effectively pausing entries on that
/// symbol until it calms. Keeps a burst from demanding a 500 bps edge.
const VOL_CUSHION_MAX_BPS: Decimal = dec!(50);

/// Relative move (bps) between two touch prices. `0` when the basis is
/// non-positive (treated as "no measurable move").
fn move_bps(prev: Decimal, cur: Decimal) -> Decimal {
    if prev <= Decimal::ZERO {
        return Decimal::ZERO;
    }
    ((cur - prev).abs() / prev) * dec!(10_000)
}

/// True when the combined top-of-book move between two `(buy ask, sell bid)`
/// touch snapshots clears NEITHER re-fire floor - i.e. we can prove this is
/// the same book re-quoted, not a fresh edge. Two floors, both required:
/// [`REFIRE_MIN_MOVE_BPS`] catches jitter on high-priced symbols (where one
/// tick is a tiny fraction of a bp) and [`REFIRE_MIN_MOVE_TICKS`] catches it
/// on low-priced ones (where one tick alone exceeds the bps bar). `false`
/// when any touch is unmeasurable - we only suppress what we can prove.
fn same_book_requote(
    prev: (Option<Decimal>, Option<Decimal>),
    cur: (Option<Decimal>, Option<Decimal>),
    price_scale: u32,
) -> bool {
    let (Some(pb), Some(cb), Some(ps), Some(cs)) = (prev.0, cur.0, prev.1, cur.1) else {
        return false;
    };
    let moved_bps = move_bps(pb, cb) + move_bps(ps, cs);
    // `price_scale` is the symbol's effective tick exponent (venue tickSize and
    // family cap), so 10^-scale is the real minimum price increment.
    let tick = Decimal::new(1, price_scale);
    let moved_ticks = ((cb - pb).abs() + (cs - ps).abs()) / tick;
    moved_bps < REFIRE_MIN_MOVE_BPS || moved_ticks < REFIRE_MIN_MOVE_TICKS
}

/// How far a single venue's mid may sit from the cross-venue consensus (median
/// of the other fresh venues' mids) before its leg is excluded from trading, in
/// bps. The staleness gate only catches a *frozen* feed; a bad/laggy feed that
/// re-prices every tick but stays persistently tens of bps off the pack sails
/// through it and manufactures an unlimited stream of phantom cross-venue
/// "edges" (CoinEx on liquid alts was the smoking gun). On a liquid pair every
/// honest venue's mid clusters within a few bps; a mid this far from the median
/// is bad data, not edge. Deliberately generous so a genuine fast-move
/// dislocation isn't suppressed - only an implausible, sustained offset trips
/// it. Requires >=3 fresh venues (below that there's no consensus to judge an
/// outlier against). Tune if real venues legitimately diverge more.
const MAX_VENUE_DEVIATION_BPS: Decimal = dec!(30);

/// How stale a venue's mid may be and still count toward the *fallback*
/// consensus, and how far a venue may sit from that looser consensus before its
/// leg is excluded.
///
/// [`MAX_VENUE_DEVIATION_BPS`] is judged against venues quoting inside the
/// profile's trade-freshness window, which on a 120-pair alt run is 500 ms. A
/// thin alt rarely has three venues tick inside any 500 ms, so on exactly the
/// pairs where bad data is most likely the gate computes no consensus and
/// disables itself - and the next gate up is [`MAX_PAIR_PRICE_RATIO`] at 50%,
/// which is a ticker-collision test, not a feed test. Everything between 0.3%
/// and 50% went unjudged, which is where the expensive mistakes live: MEXC
/// quoted EGLD/USDT ~313 bps under eight other venues for minutes (the
/// signature of suspended withdrawals, not edge) and HTX quoted the same pair
/// 1,935 bps *over* the pack from a market nobody trades. A 15-minute paper run
/// booked eight "profitable" trades on the pair, every one of them fiction.
///
/// So when the tight consensus is unavailable, fall back to one built from mids
/// up to [`CONSENSUS_FALLBACK_WINDOW`] old - plenty fresh to answer "is this
/// venue even quoting the same asset" - and judge against a threshold far
/// looser than the tight gate's, so a genuine fast-move dislocation still
/// trades. Venues that honestly disagree cluster inside a few tens of bps even
/// through a shock; nothing legitimate sits 3% off the pack for minutes.
const CONSENSUS_FALLBACK_WINDOW: Duration = Duration::from_secs(10);
const MAX_VENUE_DEVIATION_FALLBACK_BPS: Decimal = dec!(150);

/// Median of a slice of decimals (upper-middle for even counts). Caller ensures
/// non-empty. Sorts a local copy - fine for the handful of venues per symbol.
fn median(values: &[Decimal]) -> Decimal {
    let mut v = values.to_vec();
    v.sort();
    v[v.len() / 2]
}

/// Gas cost of a venue's leg expressed in bps against the trade notional.
///
/// On-chain venues carry a fixed per-fill gas cost (quote currency); a fixed
/// cost is a larger bps bite on smaller trades, so it must be amortized over
/// the notional. CEX venues have no gas and return zero.
///
/// **Returns a `Decimal`, deliberately.** Rounding this to whole bps used to
/// erase it entirely on exactly the chains where DEX arbitrage is viable: at a
/// $1,000 notional, Arbitrum's ~$0.03 swap is 0.3 bps, which rounds to zero.
/// Every L2 venue was therefore charged nothing, and "free swaps" is precisely
/// the assumption that makes on-chain paper trading look profitable and then
/// bleed on-chain. Callers keep the exact value in their edge arithmetic and
/// round once, at the end.
///
/// `price` supplies a notional basis when the profile configures none. Without
/// it there is nothing to amortize a fixed cost over, and the old behaviour was
/// to charge zero - a silent, one-sided error, and the reason the DEX↔DEX
/// profile (which sets no notional) never paid for gas at all. Falling back to
/// `trade_size x price` is the same notional the sizing path would use.
fn gas_cost_bps(
    gas_costs_usd: &GasCosts,
    venue: &ExchangeId,
    config: &RuntimeSymbolConfig,
    price: Decimal,
) -> Decimal {
    let gas = gas_costs_usd.get(venue);
    if gas <= Decimal::ZERO {
        return Decimal::ZERO;
    }
    let notional = match config.trade_notional_usd {
        Some(notional) if notional > Decimal::ZERO => notional,
        _ if price > Decimal::ZERO && config.trade_size > Decimal::ZERO => {
            config.trade_size * price
        }
        _ => return Decimal::ZERO,
    };
    if notional <= Decimal::ZERO {
        return Decimal::ZERO;
    }
    (gas / notional) * Decimal::from(10_000)
}

/// True when a leg shouldn't be traded against: its price is frozen (stale
/// feed) or, for a stable/stable pair, it's quoting off-peg (bad/garbage
/// data - e.g. a testnet feed pricing a stablecoin at 9.49). Reason string
/// is for the throttled diagnostic log.
fn leg_untradeable_reason(
    level: &QuoteLevel,
    symbol: &Symbol,
    max_quote_age: Duration,
) -> Option<&'static str> {
    // An AMM is exempt from the price-frozen rule, for the same reason the
    // same-venue grid is: the rule catches a *feed* that has died, and a pool
    // has no feed. Its price is arithmetic on reserves, so a price that has not
    // moved means nobody has swapped since the last look - and the pool will
    // quote that exact price to anyone who asks right now. That is the freshest
    // a price gets, not the stalest.
    //
    // The bar is three seconds at its loosest and pools sit still far longer
    // than that: sampled every two seconds, Base's USDC/USDT 0.01% pool held one
    // price for two minutes without a break, and every unchanged run on
    // Avalanche's ran past three seconds too. Applying the rule here does not
    // filter on-chain legs, it deletes them.
    //
    // What still protects these legs is `observed_at` against `max_quote_age`,
    // checked before this function is reached: that timestamp advances on every
    // poll whether or not the price moved, so an RPC that stops answering drops
    // the leg on the next window. What it does not catch is a node serving an
    // old block while answering promptly - the cross-venue outlier gate is the
    // backstop for that.
    if !level.is_amm && level.price_changed_at.elapsed() > frozen_after(max_quote_age) {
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
fn same_venue_leg_untradeable_reason(level: &QuoteLevel, symbol: &Symbol) -> Option<&'static str> {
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
    /// Last actual FILL per path (vs. `cooldowns`, which records mere
    /// emissions). Armed by [`Aggregator::on_execution_feedback`]; gates
    /// re-taking a path until [`POST_FILL_DWELL`] elapses AND the touch has
    /// genuinely moved off the filled prices. Empty in backtests (no feedback).
    fill_dwells: HashMap<(Symbol, ExchangeId, ExchangeId), LastFire>,
    /// Effective post-fill dwell. [`POST_FILL_DWELL`] in production; settable
    /// so tests can exercise the two halves of the gate independently.
    post_fill_dwell: Duration,
    /// Effective grid re-attempt spacing. [`GRID_REENTRY_EVERY`] in production;
    /// settable so tests need not sleep through it.
    grid_reentry_every: Duration,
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
    /// Queue-priority improvement for resting maker orders, in ticks. `0`
    /// rests at the touch (back of the FIFO queue); higher posts that many
    /// ticks inside the touch (still post-only) to gain queue priority, with
    /// the edge re-accounted against the improved price. Set via
    /// [`Aggregator::with_maker_improve_ticks`]; only consulted in maker mode.
    maker_improve_ticks: u32,
    /// Throttle for the maker near-miss diagnostic. In maker mode, when no
    /// opportunity clears the gate, we periodically log the *best* gap we
    /// did see vs. the bar it missed - so the operator can tell whether the
    /// pair ever gets close (tune fees/edge) or never does (wrong pair).
    nearmiss_last_log: Option<Instant>,
    /// Throttle for the stale/off-peg rejection diagnostic - logs which venue
    /// legs are being excluded as frozen/bad data and for how long, so the
    /// operator can confirm a phantom gap is a dead feed, not real edge.
    stale_last_log: Option<Instant>,
    /// Per-symbol throttle for *recording* a near-miss to the dashboard. The
    /// detection path runs per quote tick, so without this an idle stablecoin
    /// pair would flood the near-miss list with near-identical rows. Sampled
    /// to one record per symbol per `NEARMISS_LOG_EVERY`.
    nearmiss_last_record: HashMap<Symbol, Instant>,
    /// The last priced near-miss *as displayed* for each symbol. A time
    /// throttle alone still turns an unchanged book into duplicate rows.
    nearmiss_last_row: HashMap<Symbol, NearMissFingerprint>,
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
    /// Per-venue gas cost in quote currency (~ USD) for one fill - only
    /// on-chain (DEX) venues are non-zero. Converted to bps against the
    /// trade notional and charged against the edge, so a CEX↔DEX opportunity
    /// reflects the swap's gas. Empty for pure-CEX profiles.
    gas_costs_usd: Arc<GasCosts>,
    /// Adaptive sizing: master switch plus the edge-proportional cap (see
    /// [`crate::config::AllocationConfig`]). Defaults to flat base sizing;
    /// builder-set from the profile's execution config.
    allocation: AllocationConfig,
    /// Background L2 snapshots used to size past the touch. `None` (the
    /// default, and every test that doesn't opt in) keeps the historical
    /// top-of-book clamp. See [`Aggregator::with_depth_cache`].
    depth_cache: Option<Arc<crate::depth_cache::DepthCache>>,
    /// Daily-bar seed for the stablecoin grid's range measurement, when one is
    /// running. See [`Aggregator::with_grid_range_cache`].
    grid_range_cache: Option<Arc<crate::grid_range_cache::GridRangeCache>>,
    /// Venue ids whose market is a derivative (perp/futures). Quotes from
    /// these venues are stamped [`QuoteLevel::is_derivative`] at intake and
    /// thereby excluded from instant taker/maker pairing and the outlier
    /// consensus (see that field's doc for why). Built in `app.rs` from
    /// [`crate::venue::Venue::is_derivative`]; left empty when the profile
    /// opts into `allow_derivative_instant_arb` - and in tests, which then
    /// behave exactly as before.
    derivative_venues: HashSet<ExchangeId>,
    /// Venue ids whose market is an AMM pool rather than an order book. Quotes
    /// from these venues are stamped `QuoteLevel::rests_orders = false` and are
    /// thereby barred from being the resting leg of a maker-then-hedge plan
    /// (see that field's doc). They remain fully eligible as the hedge. Built
    /// in `app.rs` from [`crate::venue::Venue::is_amm`]; empty in tests,
    /// which then behave exactly as before.
    amm_venues: HashSet<ExchangeId>,
    /// Opt-in volatile buy-now/sell-later entry policy.
    delayed_exit: DelayedExitConfig,
    /// Consecutive qualifying quote updates per (symbol, entry venue).
    delayed_persistence: HashMap<(Symbol, ExchangeId), u32>,
}

#[derive(Debug, Default)]
struct AggregatedBook {
    quotes: HashMap<ExchangeId, QuoteLevel>,
    bids: BTreeSet<(i64, ExchangeId)>,
    asks: BTreeSet<(i64, ExchangeId)>,
    /// Per-tick memo for [`consensus_mid`]. Rebuilding+sorting the cross-venue
    /// mid vec is invariant within a single scan but was recomputed O(n²) times
    /// per tick (`is_outlier_venue` is called per venue in both the maker
    /// nested loop and the taker `best_*_excluding` finds). Cached keyed by
    /// `max_quote_age` and invalidated on every `upsert`, so it's computed at
    /// most once per tick. Cell is sound because the book is single-threaded
    /// (owned by the aggregator, touched only on the main loop).
    consensus_cache: std::cell::Cell<Option<(Duration, Option<Decimal>)>>,
    /// Same memo for the looser [`CONSENSUS_FALLBACK_WINDOW`] consensus. Kept
    /// separate so alternating tight/fallback lookups don't evict each other.
    fallback_consensus_cache: std::cell::Cell<Option<Option<Decimal>>>,
}

#[derive(Debug, Clone)]
struct RuntimeSymbolConfig {
    symbol: Symbol,
    min_edge_bps_i64: i64,
    max_quote_age: Duration,
    /// Effective price precision. Capped against both the family default and
    /// any venue-reported `tickSize` at construction, then *raised* lazily
    /// toward [`max_price_scale`] by [`min_price_scale_for`] once the live
    /// price reveals the symbol is low-priced (a flat profile value is often
    /// too coarse for sub-dollar alts). Never exceeds `max_price_scale`.
    price_scale: u32,
    /// Hard ceiling on `price_scale`: `family_cap and venue-reported tickSize`.
    /// The price-magnitude floor may raise `price_scale` up to here but never
    /// past it, so live orders can't trip a venue's PRICE_FILTER (`-1111`).
    max_price_scale: u32,
    trade_size: Decimal,
    trade_notional_usd: Option<Decimal>,
    /// Same story as `price_scale` - pre-capped against the family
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
    /// at least one venue reported it - `None` means no per-qty floor.
    min_qty: Option<Decimal>,
    slippage_tolerance_bps: Decimal,
}

#[derive(Debug, Clone)]
struct QuoteLevel {
    quote: Quote,
    bid_ticks: i64,
    ask_ticks: i64,
    /// When this venue's top-of-book *price* (bid/ask ticks) last actually
    /// changed - carried forward across ticks that re-broadcast the same
    /// price. `observed_at` only tells us when we last *received* a quote;
    /// this tells us when the price last *moved*. A large gap here is the
    /// signature of a thin / heartbeating feed (a stale market masquerading
    /// as fresh), which produces phantom, persistent cross-venue gaps.
    price_changed_at: Instant,
    /// EWMA of this venue's mid-price move rate, in bps per second - the live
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
    /// convergence), so "arbitraging" it books unrealizable profit - and its
    /// legitimately-offset mid would drag the consensus median that polices
    /// the true spot venues. Basis capture belongs to the carry strategy.
    is_derivative: bool,
    /// True when this leg's venue is an AMM - a liquidity pool priced by a
    /// curve, with no order book. Stamped at quote intake from the venue set the
    /// aggregator is built with, the same way `is_derivative` is.
    ///
    /// Two gates read it, in opposite directions:
    ///
    /// * It is excluded from the **maker** role and only that role. Swapping
    ///   against a pool is a taker action and hedges fine, but nothing can rest
    ///   passively in a pool. Without this the maker path picks its resting
    ///   venue by side alone and will choose a pool, then book the resulting
    ///   instant swap at the maker fee - manufacturing exactly the fee saving
    ///   that let the candidate clear its gate.
    /// * It is **exempt** from the price-frozen rule. A pool's price is derived
    ///   from reserves, so a price that has not moved means nobody has swapped,
    ///   not that a feed has died - and it is still the price the pool will
    ///   quote right now. Feed liveness for these legs rests on `observed_at`
    ///   against `max_quote_age`, which advances on every poll regardless.
    is_amm: bool,
    /// Highest ask seen on this venue during the bucket that is currently
    /// filling, and during the one before it. Carried forward by `upsert`.
    /// Two tumbling buckets approximate a sliding window in O(1) per tick,
    /// which matters because this runs on every quote.
    /// Chronological highs and lows across the grid's range window. Paired so
    /// the grid can state how far this pair has actually travelled *and come
    /// back*, which is a different question from how far apart its walls are.
    range: RangeRing,
}

impl QuoteLevel {
    /// The volatility term of the effective slippage cushion: enough bps to
    /// cover [`VOL_CUSHION_WINDOW_SECS`] of this venue's measured move rate,
    /// capped at [`VOL_CUSHION_MAX_BPS`]. Zero on a calm book - the static
    /// family floor then binds, exactly the pre-adaptive behaviour.
    fn vol_cushion_bps(&self) -> Decimal {
        (self.vol_bps_per_sec * VOL_CUSHION_WINDOW_SECS).min(VOL_CUSHION_MAX_BPS)
    }

    /// The highest ask this venue has quoted inside the range window: the
    /// stablecoin grid's resistance reference.
    ///
    /// The grid used to measure its entry against the nominal 1.0 peg, which is
    /// the wrong reference for the strategy it became. The peg answers "how
    /// depegged is this coin", but the grid does not trade depegs - it bids a
    /// support wall and sells a resistance wall, and what it can earn is the
    /// distance between them. A healthy stablecoin oscillating 0.9990-1.0005 is
    /// an *ideal* grid pair and is never more than a few bps under par, so a
    /// peg-depth entry bar written in tens of bps rejected it on every tick
    /// while the screener was busy qualifying it on exactly that oscillation.
    /// Measuring the retracement from the pair's own recent high asks the
    /// question the strategy actually depends on.
    ///
    /// Zero (no usable reference) until a real quote has been seen; the entry
    /// path treats that as "no range observed yet" rather than as free edge.
    fn observed_high(&self) -> Decimal {
        self.range.high()
    }

    /// How far this pair has travelled *and come back*, in bps of the low it
    /// travelled from.
    ///
    /// The wall selector proves the *geometry* of a book - that a support and a
    /// resistance sit far enough apart to cover a round trip - and geometry is
    /// not movement. A pair can hold walls 26 bps apart while its price moves 5
    /// bps a day, and a grid entered against those walls is bought and never
    /// sold. This is the runtime's own measure of whether the exit is somewhere
    /// the market has recently been. Zero until a low and a subsequent high have
    /// both been observed.
    ///
    /// This used to be high-minus-low over two tumbling buckets, with the high
    /// taken from the current bucket only so that a market which had slid would
    /// lose its old high in one step. That worked, but only for as long as the
    /// window stayed short - and a short window is exactly what a grid cannot
    /// use. The strategy will hold for days; asking "did this pair move 12 bps
    /// in the last half hour" is a question 144 times smaller than the one that
    /// matters, and on a thin book it is answered `0` for most of the day. A
    /// stablecoin that prints a handful of times daily, sitting perfectly still
    /// between prints, measured zero travel during precisely the quiet hours
    /// when its support bid needed to be resting - so the entry was refused
    /// until minutes after each move, by which time the price was at the top of
    /// it. Bybit's TUSD/USDT swung 26-44 bps on six separate days that way,
    /// untraded.
    ///
    /// Ordering the observations dissolves the tradeoff. `max_forward_swing_bps`
    /// scores a one-way slide at essentially nothing no matter how long the
    /// window, because every high after the slide's low is beneath it - so the
    /// window is now free to span the strategy's real horizon and the guard
    /// against buying into a repricing gets *stronger* rather than slacker as it
    /// lengthens.
    fn observed_range_bps(&self) -> Decimal {
        self.range.forward_swing_bps()
    }
}

/// Record of the last time a given arb path fired, for the per-path
/// re-fire gate. Couples the wall-clock instant with the exact top-of-book
/// touch prices (buy leg's ask, sell leg's bid) traded at that fire so the
/// engine can tell a genuinely new edge from the same one re-detected on a
/// thin/heartbeating feed.
#[derive(Debug, Clone, Copy)]
struct LastFire {
    at: Instant,
    /// `(buy ask, sell bid)` touch prices at the last fire. The price-movement
    /// gate requires the combined move across both to clear
    /// [`REFIRE_MIN_MOVE_BPS`] before re-firing: a sub-threshold move is the
    /// same opportunity re-quoted, not a fresh one. Each leg is `Option` purely
    /// for defensiveness - both are always present when a fire is recorded.
    touch: (Option<Decimal>, Option<Decimal>),
}

impl Aggregator {
    /// Build without venue-reported filters - falls back to the
    /// family-default caps in [`crate::config`]. Kept for tests and any
    /// caller that doesn't have a populated filter map.
    pub fn new(configs: Vec<SymbolConfig>) -> Self {
        Self::with_effective_filters(configs, HashMap::new())
    }

    /// Build with per-symbol filters merged from each venue's
    /// `exchangeInfo` / `instruments` endpoint. The merged values
    /// override the family-default caps in [`crate::config`] when
    /// stricter - the caps still apply as an additional safety net for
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
                // Strictness chain: configured scale, family cap, venue-reported cap. The
                // venue cap is u32::MAX when the adapter returned no filters, a no-op under min.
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
                // Hard ceiling = family knowledge and what the venue actually
                // accepts. The price-magnitude floor (applied lazily once a
                // live price arrives) may raise the effective scale up to here.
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
                    // Family default acts as a floor - even if a venue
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
            grid_reentry_every: GRID_REENTRY_EVERY,
            in_flight: HashMap::new(),
            execution_style: ExecutionStyle::Taker,
            maker_fees_bps: HashMap::new(),
            maker_improve_ticks: 0,
            nearmiss_last_log: None,
            stale_last_log: None,
            nearmiss_last_record: HashMap::new(),
            nearmiss_last_row: HashMap::new(),
            pending_near_miss: None,
            book_state_last_record: HashMap::new(),
            triangles: Vec::new(),
            gas_costs_usd: Arc::new(GasCosts::default()),
            allocation: AllocationConfig::flat(),
            depth_cache: None,
            grid_range_cache: None,
            derivative_venues: HashSet::new(),
            amm_venues: HashSet::new(),
            delayed_exit: DelayedExitConfig::default(),
            delayed_persistence: HashMap::new(),
        }
    }

    pub fn with_delayed_exit_config(mut self, config: DelayedExitConfig) -> Self {
        self.delayed_exit = config;
        self
    }

    /// Size two-leg taker opportunities off cached L2 depth instead of the
    /// displayed top-of-book size.
    ///
    /// Without this the trade is clamped to whatever rests at the best level,
    /// which caps every fill at the thinnest venue's touch and throws away the
    /// depth behind it - the allocation envelope can ask for 5x and still be
    /// cut to a tenth of that by one shallow best level. With it, the size
    /// grows to whatever the *executable* VWAP on both legs still supports at
    /// the configured edge bar, and the opportunity carries those VWAPs rather
    /// than the touch, so the recorded edge is the edge that will actually
    /// print.
    ///
    /// A stale or missing snapshot falls back to the top-of-book clamp, so this
    /// can only ever add size that depth was observed to support.
    pub fn with_depth_cache(mut self, cache: Arc<crate::depth_cache::DepthCache>) -> Self {
        self.depth_cache = Some(cache);
        self
    }

    /// Let the stablecoin grid consult venue daily bars for how far a pair
    /// recently travelled, instead of relying solely on the tape this process
    /// has personally witnessed.
    ///
    /// The live measurement is correct but starts empty, and a grid that cannot
    /// yet tell "this pair does not move" from "I have not been watching long
    /// enough" refuses to trade - so a restart costs a full window of entries on
    /// precisely the slow-oscillating markets the strategy exists for. The two
    /// measures are combined with `max`, because each is evidence of travel and
    /// neither can disprove the other: the tape cannot see before the process
    /// started, and yesterday's candles cannot see this morning's burst.
    pub fn with_grid_range_cache(
        mut self,
        cache: Arc<crate::grid_range_cache::GridRangeCache>,
    ) -> Self {
        self.grid_range_cache = Some(cache);
        self
    }

    /// Opt into adaptive sizing: a fat edge on a route that has been paying
    /// asks for a bigger slice of the base amount, a weak route asks for less
    /// (still clamped by depth / filters / risk caps downstream). Disabled
    /// keeps flat base sizing. Builder-chained from `app.rs`/`backtest.rs`
    /// off the profile's execution config.
    pub fn with_allocation(mut self, allocation: AllocationConfig) -> Self {
        self.allocation = allocation;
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
            .map_or(true, |last| {
                now.duration_since(*last) >= BOOK_STATE_RECORD_EVERY
            })
    }

    pub fn take_near_miss(&mut self) -> Option<NearMiss> {
        self.pending_near_miss.take()
    }

    /// Share the live per-venue gas costs (quote currency / fill) used by the
    /// CEX↔DEX and DEX↔DEX paths. A no-op for pure-CEX profiles (empty map).
    ///
    /// Takes a shared handle rather than a snapshot so the gas-price refresher
    /// can keep it current: a swap's cost is a property of the moment, and a
    /// number captured at startup is stale by the first fee spike. Builder-
    /// chained from app.rs.
    pub fn with_gas_costs(mut self, gas_costs_usd: Arc<GasCosts>) -> Self {
        self.gas_costs_usd = gas_costs_usd;
        self
    }

    /// Name the venues whose market is a derivative (perp/futures) so their
    /// legs are kept out of instant taker/maker pairing and the outlier
    /// consensus - a derivative's gap vs spot is basis, not capturable-now
    /// edge (see [`QuoteLevel::is_derivative`]). Pass an empty set to allow
    /// derivative pairing (the `allow_derivative_instant_arb` escape hatch).
    /// Builder-chained from app.rs.
    pub fn with_derivative_venues(mut self, venues: HashSet<ExchangeId>) -> Self {
        self.derivative_venues = venues;
        self
    }

    /// Name the venues that are AMM pools, so they are never chosen as the
    /// venue to rest a maker order on. They stay eligible as the hedge leg,
    /// which is a swap and therefore honest. Builder-chained from app.rs.
    pub fn with_amm_venues(mut self, venues: HashSet<ExchangeId>) -> Self {
        self.amm_venues = venues;
        self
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

    /// Set how many ticks inside the touch resting maker orders are posted to
    /// gain FIFO queue priority. `0` keeps the legacy at-the-touch behaviour.
    /// Builder-chained from `app.rs`/`backtest.rs` off
    /// `ExecutionConfig::maker_improve_ticks`.
    pub fn with_maker_improve_ticks(mut self, ticks: u32) -> Self {
        self.maker_improve_ticks = ticks;
        self
    }

    /// Override the per-path cooldown. The backtester sets this to
    /// `Duration::ZERO` because it enforces a *recorded-time* cooldown instead -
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
    /// (`Skipped`, `Failed`) change nothing - the book was never touched, so
    /// the ordinary cooldown/move gates remain the right bar. Called from the
    /// app's feedback loop; the backtester intentionally does not call this.
    pub fn on_execution_feedback(&mut self, feedback: &ExecutionFeedback) {
        let key = (
            feedback.path.symbol.clone(),
            feedback.path.buy_exchange.clone(),
            feedback.path.sell_exchange.clone(),
        );
        // The execution is done whatever the outcome, so clear the guard regardless
        // of status rather than leaving the path blocked until the safety timeout.
        self.in_flight.remove(&key);

        match feedback.status {
            ExecutionStatus::Success
            | ExecutionStatus::BuyOnlyHedged
            | ExecutionStatus::SellOnlyHedged
            | ExecutionStatus::BuyOnlyHeld => {}
            // Nothing filled - the book was never touched, so no post-fill
            // dwell. The ordinary cooldown/move gates remain the right bar.
            ExecutionStatus::Skipped | ExecutionStatus::Failed => return,
        }
        // Anchor on the detection-time touch, the same basis the re-fire gate compares
        // future touches to. Executed prices carry the slippage cushion and would skew
        // the "has the book moved" comparison.
        let touch = (
            Some(feedback.trade.buy_price),
            Some(feedback.trade.sell_price),
        );
        self.fill_dwells.insert(
            key,
            LastFire {
                at: Instant::now(),
                touch,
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
        // A flat profile scale that suits the majors rounds a sub-dollar alt to whole
        // cents (~200 bps of forced slippage) and manufactures phantom tick gaps.
        // Monotonic and capped at the venue/family ceiling so live PRICE_FILTERs hold;
        // on a scale change we drop the book so the tick index rebuilds consistently.
        if let Some(target) = self.configs.get(&symbol).map(|cfg| {
            // Stable/stable pairs straddle 1.0 by design. Deriving precision
            // independently from 1.0001 and 0.997 would flip 4 -> 5 decimals
            // and clear the whole cross-venue book exactly when a discount
            // appears. Anchor their precision to the nominal peg instead.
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
                is_amm: self.amm_venues.contains(&exchange),
                // Seed the window from this tick; `upsert` merges in the prior
                // level's buckets and rolls them when they age out.
                range: RangeRing::seeded(quote.best_ask, quote.best_bid, quote.observed_at),
                quote,
            };
            // The ring holds [`GRID_RANGE_BUCKETS`] buckets spanning the
            // configured window, so each bucket is that fraction of it.
            let range_bucket = Duration::from_secs(
                self.delayed_exit.stablecoin_range_window_secs.max(60) / GRID_RANGE_BUCKETS as u64,
            )
            .max(Duration::from_secs(1));
            self.books.entry(symbol.clone()).or_default().upsert(
                exchange.clone(),
                level,
                range_bucket,
            );
        }

        let now = Instant::now();

        // Triangular detection is self-contained: it reads three legs' top-of-book on
        // one venue and never touches the 2-leg machinery below. Dispatch here while
        // no &mut borrow of self.books is outstanding.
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
                &mut self.nearmiss_last_row,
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

        // Throttled staleness diagnostic: name the venue leg we're excluding and how
        // long its price has been stuck. This is the proof that a persistent phantom
        // gap is a dead feed rather than real edge.
        let stale_due = self
            .stale_last_log
            .map_or(true, |last| now.duration_since(last) >= STALE_LOG_EVERY);
        if stale_due {
            let flagged: Vec<(String, &'static str, u64)> = book
                .quotes
                .iter()
                .filter(|(_, level)| level.quote.observed_at.elapsed() <= config.max_quote_age)
                .filter_map(|(venue, level)| {
                    leg_untradeable_reason(level, &config.symbol, config.max_quote_age).map(
                        |reason| {
                            (
                                venue.0.clone(),
                                reason,
                                level.price_changed_at.elapsed().as_millis() as u64,
                            )
                        },
                    )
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

        let opportunity = match self.execution_style {
            // Triangular is fully handled by the early return above; this 2-leg
            // dispatch is only reached for Taker/Maker. Defensive arm in case
            // the early return is ever refactored away.
            ExecutionStyle::Triangular => return None,
            // Carry is a long-lived position strategy driven by `crate::carry`
            // + the position manager, not the instant two-leg pair dispatch.
            ExecutionStyle::Carry => return None,
            ExecutionStyle::Taker => {
                // The just-updated venue is a mandatory leg of the taker pair. If its mid is a
                // cross-venue outlier the edge it anchors is phantom, so skip the tick rather
                // than trade against fake data.
                let venue_is_outlier = book.is_outlier_venue(&exchange, config.max_quote_age);
                // A derivative leg never forms an instant pair: its gap vs spot is basis, not
                // capturable-now edge. The counterparty search below filters derivative levels
                // too, so between the two checks no pair can include one.
                if latest.is_derivative {
                    return None;
                }
                // An explicitly enabled stablecoin grid is a same-venue,
                // buy-then-exit-later strategy. Do not let an incidental
                // cross-venue gap divert it into the normal immediate arb path.
                let stablecoin_grid_only = crate::config::is_stable_pair(&config.symbol.0)
                    && self.delayed_exit.stablecoin_repeg_enabled;
                let immediate = (!stablecoin_grid_only && !venue_is_outlier)
                    .then(|| {
                        best_candidate(
                            [
                                book.best_bid_excluding(&exchange, config.max_quote_age)
                                    .and_then(|best_bid| {
                                        build_opportunity(
                                            latest,
                                            best_bid,
                                            config,
                                            fees_bps,
                                            &self.gas_costs_usd,
                                            now,
                                            path_stats,
                                            scoring,
                                            self.allocation,
                                            self.depth_cache.as_ref(),
                                        )
                                    }),
                                book.best_ask_excluding(&exchange, config.max_quote_age)
                                    .and_then(|best_ask| {
                                        build_opportunity(
                                            best_ask,
                                            latest,
                                            config,
                                            fees_bps,
                                            &self.gas_costs_usd,
                                            now,
                                            path_stats,
                                            scoring,
                                            self.allocation,
                                            self.depth_cache.as_ref(),
                                        )
                                    }),
                            ]
                            .into_iter(),
                        )
                    })
                    .flatten();
                match immediate {
                    Some(opportunity) => opportunity,
                    None => {
                        // No taker pair cleared the gates. Periodically capture the closest miss so
                        // the operator can see why this pair isn't trading. Throttled per-symbol.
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
                            // breakeven bar is 2x the cushion (mirrors the gate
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
                                &self.gas_costs_usd,
                                config.min_edge_bps_i64,
                                slippage_bps,
                                breakeven_bps,
                            ) {
                                capture_priced_near_miss(
                                    &mut self.nearmiss_last_record,
                                    &mut self.nearmiss_last_row,
                                    &mut self.pending_near_miss,
                                    miss,
                                    now,
                                );
                            }
                        }
                        if !self.delayed_exit.enabled && !self.delayed_exit.stablecoin_repeg_enabled
                        {
                            // No delayed path to fall through to. If the scan
                            // above also found nothing, say why rather than
                            // returning in silence.
                            if self.pending_near_miss.is_none() && self.book_state_due(&symbol, now)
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
                            &self.gas_costs_usd,
                            now,
                            &self.delayed_exit,
                            &mut self.delayed_persistence,
                            path_stats,
                            scoring,
                            self.grid_range_cache.as_ref(),
                        ) {
                            Ok(opportunity) => opportunity,
                            Err(rejected) => {
                                // The single-venue grid's only voice. Without
                                // this the bot is silent for days whether the
                                // market never dipped or the config can never
                                // fire, and those need different answers.
                                if due && stablecoin_grid_only {
                                    capture_priced_near_miss(
                                        &mut self.nearmiss_last_record,
                                        &mut self.nearmiss_last_row,
                                        &mut self.pending_near_miss,
                                        rejected.into_near_miss(
                                            config,
                                            latest,
                                            slippage_bps,
                                            scoring.require_breakeven_edge,
                                        ),
                                        now,
                                    );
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
                // maker bot got a bot that could never run it - no trades and,
                // because the maker near-miss scan also needs a cross-venue
                // pair, no near-misses either. Run the grid here too.
                let stablecoin_grid_only = crate::config::is_stable_pair(&config.symbol.0)
                    && self.delayed_exit.stablecoin_repeg_enabled;
                let maker = (!stablecoin_grid_only)
                    .then(|| {
                        best_maker_opportunity(
                            book,
                            config,
                            fees_bps,
                            &self.maker_fees_bps,
                            &self.gas_costs_usd,
                            now,
                            path_stats,
                            scoring,
                            self.maker_improve_ticks,
                            self.allocation,
                        )
                    })
                    .flatten();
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
                        &self.gas_costs_usd,
                        now,
                        &self.delayed_exit,
                        &mut self.delayed_persistence,
                        path_stats,
                        scoring,
                        self.grid_range_cache.as_ref(),
                    ) {
                        Ok(opportunity) => opportunity,
                        Err(rejected) => {
                            if due {
                                capture_priced_near_miss(
                                    &mut self.nearmiss_last_record,
                                    &mut self.nearmiss_last_row,
                                    &mut self.pending_near_miss,
                                    rejected.into_near_miss(
                                        config,
                                        latest,
                                        slippage_bps,
                                        scoring.require_breakeven_edge,
                                    ),
                                    now,
                                );
                            }
                            return None;
                        }
                    }
                } else {
                    match maker {
                        Some(opportunity) => opportunity,
                        None => {
                            // Nothing cleared the gate. Periodically surface the closest gap so the
                            // operator can tell whether the pair ever approaches the bar. Throttled to
                            // once per 15s across all symbols. The maker leg only eats slippage on the
                            // hedge, so the breakeven bar is 1x the cushion.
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
                            let log_due = self.nearmiss_last_log.map_or(true, |last| {
                                now.duration_since(last) >= NEARMISS_LOG_EVERY
                            });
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
                                        capture_priced_near_miss(
                                            &mut self.nearmiss_last_record,
                                            &mut self.nearmiss_last_row,
                                            &mut self.pending_near_miss,
                                            miss,
                                            now,
                                        );
                                    }
                                }
                            }
                            // The maker scan needs a cross-venue pair too, so
                            // it goes quiet on a one-venue book. Never return
                            // without an answer.
                            if self.pending_near_miss.is_none() && self.book_state_due(&symbol, now)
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

        // The exact touches this fire would trade against. The price-movement gate
        // below compares them against the previous fire to tell a fresh edge from the
        // same one re-detected on a barely-changed book.
        let touch = (
            book.quotes
                .get(&opportunity.buy_exchange)
                .map(|level| level.quote.best_ask),
            book.quotes
                .get(&opportunity.sell_exchange)
                .map(|level| level.quote.best_bid),
        );
        // The price-movement gates below all ask the same question: "is this the
        // same top-of-book edge I already traded?" That question only means
        // something for a strategy whose opportunity *is* the touch - a taker
        // pair crossing two displayed quotes. The stablecoin grid is neither: it
        // rests a post-only bid at a support wall well behind the touch, and its
        // re-entry is bounded by things the aggregator does not need to
        // second-guess - one working order per market (`active_grid_entries`) and
        // one position per capital bucket (`occupied_buckets`).
        //
        // Applying the touch gates to it inverts the strategy. A pegged pair
        // whose top of book sits still is not a stale re-quote, it is precisely
        // the book a grid wants to keep an order working in; and the grid's
        // second bucket deliberately bids a *different, lower* support, which
        // requires no top-of-book movement at all. Gating on that movement is
        // what throttled a grid down to the handful of fires a quiet stablecoin's
        // touch happens to produce. The wall-clock cooldown below still applies:
        // that one is an emission throttle, not an edge-freshness test.
        let touch_gates_apply = !matches!(opportunity.plan, ExecutionPlan::StablecoinRepeg { .. });
        // Losing the touch gate means losing the throttle that came with it, so
        // the grid gets an explicit one in its place. See [`GRID_REENTRY_EVERY`].
        // Live/paper only, like every other gate here: the backtester runs a zero
        // cooldown and does its own time gating on recorded data.
        let wall_clock_cooldown = if touch_gates_apply || self.cooldown.is_zero() {
            self.cooldown
        } else {
            self.cooldown.max(self.grid_reentry_every)
        };

        if let Some(last) = self.cooldowns.get(&cooldown_key) {
            // Wall-clock cooldown: never re-fire a path faster than this.
            if last.at.elapsed() < wall_clock_cooldown {
                return None;
            }
            // Price-movement gate. Even after the timer lapses, refuse to re-fire the same
            // edge: if both executing touches moved less than the bps AND tick floors (see
            // same_book_requote), this is one opportunity re-quoted by a heartbeating feed.
            // A bps-only gate is defeated on low-priced symbols where a single tick
            // exceeds 2 bps. Scoped to live/paper (cooldown > 0); the backtester runs a
            // zero cooldown with its own recorded-time gating.
            if touch_gates_apply
                && self.cooldown > Duration::ZERO
                && same_book_requote(last.touch, touch, config.price_scale)
            {
                return None;
            }
        }

        // Post-fill dwell: a path whose last trade FILLED is barred until the dwell
        // lapses and the touch has moved off the prices we filled at. This stands in
        // for the market impact paper mode lacks, without which one persistent
        // dislocation is harvested as a new profitable trade every cooldown. Same
        // live/paper scoping; fill_dwells is only armed by execution feedback.
        //
        // A maker fill *added* liquidity at a price nobody was showing, so there is
        // no consumed touch to model impact on - hence the grid exemption above
        // covers this gate too. Its own re-entry control is the bucket count.
        if touch_gates_apply && self.cooldown > Duration::ZERO {
            if let Some(fill) = self.fill_dwells.get(&cooldown_key) {
                if fill.at.elapsed() < self.post_fill_dwell
                    || same_book_requote(fill.touch, touch, config.price_scale)
                {
                    return None;
                }
            }
        }

        // In-flight guard: the executor runs paths concurrently, so a just-emitted path
        // may still be executing on the next tick. The post-fill dwell can't catch the
        // duplicate because it only arms once feedback returns, seconds later for a
        // resting maker leg. Live scoping only, the backtester wires no feedback.
        //
        // A grid entry is deliberately slow: it rests an order for its whole TTL
        // before reporting anything. Timing it out after the flat cross-venue
        // budget means every tick of that wait re-emits a path the executor can
        // only refuse, so the guard tracks the plan's own resting window.
        if self.cooldown > Duration::ZERO {
            if let Some(emitted_at) = self.in_flight.get(&cooldown_key) {
                if emitted_at.elapsed() < in_flight_budget(&opportunity.plan) {
                    return None;
                }
            }
        }

        self.cooldowns
            .insert(cooldown_key.clone(), LastFire { at: now, touch });
        if self.cooldown > Duration::ZERO {
            self.in_flight.insert(cooldown_key, now);
        }

        // Freshness diagnostic on the emitted opportunity: each leg's age and how long
        // its price has been unchanged. A leg sitting still for seconds while producing
        // an edge is a stale feed, not a live market.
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
                "opportunity emitted (check leg freshness - a price unchanged for seconds is a stale feed)"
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
/// satisfied reports nothing at all - no trades, no near-misses, no reason -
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
    /// The price this rejection measured against - the grid's own recent high,
    /// or the cross-venue consensus. Zero when the gate failed before any
    /// reference existed. Displayed as the row's exit price, so the panel shows
    /// the level the strategy is actually aiming at.
    reference: Decimal,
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
            reference: Decimal::ZERO,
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
            // The resistance the grid is aiming at, which is the pair's own
            // recent high rather than the peg - showing 1.0000 here described an
            // exit the strategy stopped taking when the entry reference moved off
            // the peg, and made every row look like free money to par. Falls back
            // to par only for gates that failed before a reference was measured.
            sell_price: if self.reference > Decimal::ZERO {
                self.reference
            } else {
                Decimal::ONE
            },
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
    gas_costs_usd: &GasCosts,
    now: Instant,
    delayed: &DelayedExitConfig,
    persistence: &mut HashMap<(Symbol, ExchangeId), u32>,
    path_stats: &HashMap<PathKey, PathStats>,
    scoring: &ScoringConfig,
    grid_range_cache: Option<&Arc<crate::grid_range_cache::GridRangeCache>>,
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
        // These all fail before an entry reference is measured.
        reference: Decimal::ZERO,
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
        return reject(
            persistence,
            gate("entry venue quote is older than the freshness budget"),
        );
    }
    if untradeable.is_some() {
        return reject(
            persistence,
            gate("entry venue quote is untradeable (frozen or off-peg)"),
        );
    }

    let Some(consensus) = book.consensus_mid_with_min(
        config.max_quote_age,
        delayed.stablecoin_min_consensus_venues,
    ) else {
        return reject(
            persistence,
            gate("fewer fresh venues quoting than min consensus venues"),
        );
    };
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
    // reference. Measured against the consensus, a pair listed on one venue is
    // its own reference: the ask is always at or above the mid it just
    // contributed, so the discount is never positive and no entry can ever
    // form regardless of configuration.
    //
    // The stablecoin grid is a range trade on a single venue - it bids a
    // support wall and exits at a resistance wall - so its reference is the
    // resistance it is aiming at, i.e. the pair's own recent high. See
    // [`QuoteLevel::observed_high`]. The peg is not the reference for either
    // strategy; it stays on above as the peg-health gate it is documented to
    // be, bounding how far the whole market may drift from par.
    let reference = if stablecoin_repeg {
        entry.observed_high()
    } else {
        consensus
    };
    let ask = entry.quote.best_ask;
    if stablecoin_repeg && reference <= Decimal::ZERO {
        return reject(
            persistence,
            gate("no range observed yet on this venue (still sampling)"),
        );
    }
    if reference <= Decimal::ZERO || ask <= Decimal::ZERO {
        return reject(persistence, gate("no usable entry price"));
    }

    let gas_bps = gas_cost_bps(gas_costs_usd, &entry.quote.exchange, config, ask) * Decimal::TWO;
    let effective_slippage_bps = crate::config::effective_slippage_cushion_bps(
        &config.symbol.0,
        config.slippage_tolerance_bps,
    );
    let effective_slippage_bps = if effective_slippage_bps > Decimal::ZERO {
        effective_slippage_bps.max(entry.vol_cushion_bps())
    } else {
        effective_slippage_bps
    };

    let discount_bps = ((reference - ask) / reference) * dec!(10_000);
    let net_edge_of = |discount: Decimal| {
        discount
            - Decimal::from(entry_fee_bps + exit_fee_bps)
            - gas_bps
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
        reference,
    };
    // A grid must rest its support bid *before* the dip arrives. Requiring the
    // touch to be discounted first meant we noticed a dip, then posted below it
    // and waited for a *second* dip within the order's TTL. That is a
    // delayed-entry strategy wearing a grid's name, and it can quite reasonably
    // do nothing for days. The grid bids near support, not at the ask, so an ask
    // sitting at the top of the range is not a reason to stand down.
    if !stablecoin_repeg && ask >= reference {
        return reject(
            persistence,
            measured("entry venue is not below the cross-venue consensus"),
        );
    }

    let local_spread_bps =
        ((entry.quote.best_ask - entry.quote.best_bid) / entry.quote.best_ask) * dec!(10_000);
    if !stablecoin_repeg && discount_bps < delayed.min_entry_discount_bps {
        return reject(persistence, measured("discount below the entry band"));
    }
    // The upper bound still applies to both. Against a range reference it stops
    // meaning "this is a depeg" and starts meaning "the resistance I measured
    // from has broken": a falling market keeps the recent high elevated, so this
    // is what stops the grid bidding all the way down one.
    if discount_bps > delayed.max_entry_discount_bps {
        return reject(
            persistence,
            measured(if stablecoin_repeg {
                "retracement past the band (the range broke, not a dip)"
            } else {
                "discount above the entry band (treated as a depeg, not a dip)"
            }),
        );
    }
    // The two strategies sharing this config read a wide touch spread in
    // opposite directions - the volatile path pays it on the way in, the grid
    // earns it - so they are held to different limits. See
    // `DelayedExitConfig::stablecoin_max_local_spread_bps`.
    let spread_limit = if stablecoin_repeg {
        delayed.stablecoin_max_local_spread_bps
    } else {
        delayed.max_local_spread_bps
    };
    if local_spread_bps > spread_limit {
        return reject(persistence, measured("local spread wider than the limit"));
    }

    // What the grid can earn is not how far the *ask* has fallen but how much
    // room lies between where it can rest a bid and the resistance it intends to
    // sell into. Measuring the touch discount instead is the other half of why
    // the strategy sat flat: a pair can offer a perfectly tradeable range while
    // its ask sits at the top of that range.
    //
    // Reported, not gated. This is the top-of-book estimate, and the top of book
    // is not where the grid trades - the executor prices the real support and
    // resistance walls out of live L2 and proves the round trip against maker +
    // taker + safety + slippage before it posts anything. Holding the estimate
    // to the edge bar as well would re-impose the "wait for a dip you can
    // already see" behaviour this strategy has to avoid, and would veto a deep
    // book whose touch happens to be pinned. On a pair's first tick this is just
    // its spread, which is the honest answer to "what can I see from here".
    let tradeable_bps = if stablecoin_repeg {
        ((reference - entry.quote.best_bid) / reference) * dec!(10_000)
    } else {
        discount_bps
    };
    // Post-range gates report the figure they actually judged, so a near-miss
    // row explains the decision it describes rather than an unrelated one.
    let reach = |reason: &'static str| DelayedReject {
        reason,
        discount_bps: tradeable_bps,
        net_edge_bps: net_edge_of(tradeable_bps),
        entry_fee_bps,
        exit_fee_bps,
        cushion_legs,
        reference,
    };
    let expected_net_edge_bps = net_edge_of(tradeable_bps);
    if !stablecoin_repeg && expected_net_edge_bps < Decimal::from(config.min_edge_bps_i64.max(0)) {
        return reject(
            persistence,
            reach("discount too thin to cover fees + min edge"),
        );
    }

    let path_key = PathKey {
        symbol: config.symbol.clone(),
        buy_exchange: entry.quote.exchange.clone(),
        sell_exchange: entry.quote.exchange.clone(),
    };
    if let Some(stats) = path_stats.get(&path_key) {
        // Judge the grid on its record, not on the top-of-book estimate the
        // min-edge gate above deliberately declines to judge it on. Running
        // that number through the EV arithmetic would apply the same veto from
        // a second door and report it as a history verdict. Everything else
        // keeps the full gate. See `scoring::passes_path_health_gate`.
        let passed = if stablecoin_repeg {
            crate::scoring::passes_path_health_gate(stats, scoring)
        } else {
            crate::scoring::passes_path_gate(stats, scoring, expected_net_edge_bps)
        };
        if !passed {
            return reject(
                persistence,
                reach(if stablecoin_repeg {
                    "path gate: this route is not filling or not succeeding"
                } else {
                    "path gate: this route's own history is losing"
                }),
            );
        }
    }

    let seen = persistence.entry(key).or_default();
    *seen = seen.saturating_add(1);
    if *seen < delayed.persistence_ticks.max(1) {
        // The streak is building, so this is *not* a rejection - leave the
        // counter intact rather than routing through `reject`.
        return Err(reach("edge cleared - waiting for the persistence streak"));
    }
    *seen = 0;

    // Directional risk never receives edge/performance-based size expansion.
    // The grid rests its bid down at support rather than crossing to the ask, so
    // it sizes off the bid it can actually post against; the executor replaces
    // this with the selected wall price once it has live L2.
    let sizing_price = if stablecoin_repeg {
        entry.quote.best_bid
    } else {
        ask
    };
    let desired_qty = match config.trade_notional_usd {
        Some(notional) if sizing_price > Decimal::ZERO => notional / sizing_price,
        _ => config.trade_size,
    };
    // A support signal spends only its equal share of the configured grid.
    // Additional entries require additional persisted signals, avoiding the
    // all-capital-at-the-first-support failure described in the source method.
    let desired_qty = if stablecoin_repeg {
        desired_qty / Decimal::from(delayed.stablecoin_grid_levels.max(2) as u64)
    } else {
        desired_qty
    };
    let available_qty = if stablecoin_repeg {
        desired_qty
    } else {
        desired_qty.min(entry.quote.ask_size)
    };
    let quantity = available_qty.round_dp_with_strategy(
        config.quantity_scale,
        rust_decimal::RoundingStrategy::ToZero,
    );
    if quantity <= Decimal::ZERO
        || config
            .min_qty
            .map(|minimum| quantity < minimum)
            .unwrap_or(false)
        || quantity * sizing_price < config.min_notional
    {
        return Err(reach(
            "edge cleared - blocked by size (top-book depth, min qty or min notional)",
        ));
    }

    Ok(ArbOpportunity {
        symbol: config.symbol.clone(),
        buy_exchange: entry.quote.exchange.clone(),
        sell_exchange: entry.quote.exchange.clone(),
        buy_price: sizing_price,
        // Pre-trade exit reference. The grid overwrites both prices from the
        // live walls once it has a book; until then its own recent high is the
        // resistance it is aiming at.
        sell_price: reference,
        quantity,
        gross_spread_bps: tradeable_bps.round_dp(2),
        net_edge_bps: expected_net_edge_bps.round_dp(2),
        buy_fee_bps: Decimal::from(entry_fee_bps),
        sell_fee_bps: Decimal::from(exit_fee_bps),
        // Already the round-trip figure - both the entry and the eventual exit
        // happen on this one venue, so `gas_bps` was doubled at source.
        gas_cost_bps: gas_bps,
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
                max_entry_discount_bps: delayed.max_entry_discount_bps.max(Decimal::ZERO),
                min_net_edge_bps: Decimal::from(config.min_edge_bps_i64.max(0)),
                // Both measures are evidence of travel and neither disproves
                // the other: the live tape cannot see before this process
                // started, and yesterday's candles cannot see this morning's
                // burst. See `Aggregator::with_grid_range_cache`.
                observed_range_bps: entry
                    .observed_range_bps()
                    .max(
                        grid_range_cache
                            .and_then(|cache| {
                                cache.forward_swing_bps(&entry.quote.exchange, &config.symbol)
                            })
                            .unwrap_or(Decimal::ZERO),
                    )
                    .round_dp(2),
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
    gas_costs_usd: &GasCosts,
    now: Instant,
    path_stats: &HashMap<PathKey, PathStats>,
    scoring: &ScoringConfig,
    allocation: AllocationConfig,
    depth_cache: Option<&Arc<crate::depth_cache::DepthCache>>,
) -> Option<ArbOpportunity> {
    if buy_quote.ask_ticks <= 0 || sell_quote.bid_ticks <= 0 {
        return None;
    }

    // Cheapest, most-rejecting gate first: bail on the bare price comparison before
    // paying for leg_untradeable_reason below. Both rejections return None, so the
    // order is behavior-neutral.
    //
    // Gross spread from the real Decimal touches, NOT the quantized *_ticks. A
    // ~$0.10 symbol at price_scale 2 is only ~10 ticks, so a 1-tick gap misreports
    // as ~1000 bps. Mirrors build_maker_candidate.
    let buy_price = buy_quote.quote.best_ask;
    let sell_price = sell_quote.quote.best_bid;
    if buy_price <= Decimal::ZERO || sell_price <= buy_price {
        return None;
    }

    // Reject stale (price-frozen) or off-peg legs - the same guard the maker
    // path uses, so a garbage/testnet quote can't manufacture a taker "edge".
    if leg_untradeable_reason(buy_quote, &config.symbol, config.max_quote_age).is_some()
        || leg_untradeable_reason(sell_quote, &config.symbol, config.max_quote_age).is_some()
    {
        return None;
    }
    let gross_spread_bps = ((sell_price - buy_price) / buy_price) * Decimal::from(10_000);
    let gross_spread_bps_i64 = match gross_spread_bps.round_dp(0).to_i64() {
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
    // Kept exact here and folded into the edge below rather than rounded on its
    // own - see `gas_cost_bps` for why whole-bps gas silently freed every L2.
    let gas_bps = gas_cost_bps(gas_costs_usd, &buy_quote.quote.exchange, config, buy_price)
        + gas_cost_bps(gas_costs_usd, &sell_quote.quote.exchange, config, buy_price);
    // Subtract exact gas from the exact spread, then floor to whole bps. Floor
    // (not round) so a fractional gas charge can only ever move the edge
    // *down*: the gate must never approve a trade on a bp it did not earn.
    let net_edge_bps_i64 =
        match (gross_spread_bps - Decimal::from(buy_fee_bps + sell_fee_bps) - gas_bps)
            .floor()
            .to_i64()
        {
            Some(value) => value,
            None => return None,
        };
    if net_edge_bps_i64 < config.min_edge_bps_i64 {
        return None;
    }

    // Effective hedge cushion: the profile's tolerance floored by the symbol's
    // liquidity family, so thin/fast alts still cross after a normal adverse tick
    // (the source of stranded legs). Computed once here so the breakeven gate
    // reserves exactly what execution prices the IOC limit with.
    let effective_slippage_bps = crate::config::effective_slippage_cushion_bps(
        &config.symbol.0,
        config.slippage_tolerance_bps,
    );
    // Adaptive volatility term: when either leg's venue is measurably moving the
    // cushion must also cover ~half a second of drift. Calm books contribute zero,
    // so the static family floor binds as before. Honors the explicit-0 opt-out.
    let effective_slippage_bps = if effective_slippage_bps > Decimal::ZERO {
        effective_slippage_bps.max(
            buy_quote
                .vol_cushion_bps()
                .max(sell_quote.vol_cushion_bps()),
        )
    } else {
        effective_slippage_bps
    };

    // Hard breakeven gate - see strategy.rs for the full rationale.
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
    // expected edge) - see `scoring::passes_path_gate`.
    if let Some(stats) = path_stats.get(&path_key) {
        if !crate::scoring::passes_path_gate(stats, scoring, Decimal::from(net_edge_bps_i64)) {
            return None;
        }
    }

    // Sizing: prefer notional mode when set, so one number bounds 1 BTC, 1 ETH and
    // 1 SOL without per-symbol tweaks. Falls back to base-asset trade_size.
    //
    // Edge-proportional: an edge N times the entry bar asks for up to min(N, cap)
    // times the base size. The depth clamp, minQty/MIN_NOTIONAL and the risk
    // controller's max_trade_usd still bound the result.
    let taker_entry_floor_bps = config
        .min_edge_bps_i64
        .max(if scoring.require_breakeven_edge {
            2 * slippage_bps_i64
        } else {
            0
        })
        .max(1);
    // Edge-proportional x learned route performance: allocate more of the base
    // amount to routes that reliably fill, retain their advertised edge and pay
    // well per fill, less to the ones that don't. New routes stay at x1 until
    // the scorer has a meaningful sample; the result never bypasses the
    // depth/risk caps applied below.
    let size_multiplier = allocation.size_multiplier(
        net_edge_bps_i64,
        taker_entry_floor_bps,
        path_stats.get(&path_key),
        scoring,
    );
    let desired_qty = match config.trade_notional_usd {
        Some(notional) if buy_quote.quote.best_ask > Decimal::ZERO => {
            notional * size_multiplier / buy_quote.quote.best_ask
        }
        _ => config.trade_size * size_multiplier,
    };
    // Depth-aware sizing. The displayed touch size is what one level happens to
    // show, not what the venue will fill: clamping to it caps the trade at the
    // thinner leg's best level and discards every level behind it. When a fresh
    // L2 snapshot is available for both legs, take instead the largest size whose
    // *executable* VWAPs still clear this path's edge bar.
    //
    // The bar the size is solved against is the same floor the opportunity had to
    // clear to get here, so growing the size can never dilute the edge below what
    // was already approved - it converts spare depth into notional and stops
    // exactly where the edge would have been given away.
    let depth_sized = depth_cache.and_then(|cache| {
        let buy_book = cache.get_fresh(&buy_quote.quote.exchange, &config.symbol)?;
        let sell_book = cache.get_fresh(&sell_quote.quote.exchange, &config.symbol)?;
        crate::fill_sim::max_quantity_within_edge(
            &buy_book,
            &sell_book,
            desired_qty,
            Decimal::from(buy_fee_bps + sell_fee_bps) + gas_bps,
            Decimal::from(taker_entry_floor_bps),
        )
    });
    // Fall back to the top-of-book clamp whenever depth is missing or stale, so a
    // cold cache behaves exactly as this path did before depth sizing existed.
    let unrounded = match &depth_sized {
        Some(fill) => fill.quantity,
        None => desired_qty
            .min(buy_quote.quote.ask_size)
            .min(sell_quote.quote.bid_size),
    };
    // Round DOWN to the venue's LOT_SIZE precision. quantity_scale was pre-capped
    // in Aggregator::with_effective_filters against the strictest stepSize any
    // participating venue reported, so no extra min is needed.
    let quantity = unrounded.round_dp_with_strategy(
        config.quantity_scale,
        rust_decimal::RoundingStrategy::ToZero,
    );
    if quantity <= Decimal::ZERO {
        return None;
    }
    // LOT_SIZE.minQty pre-flight when a venue reported one - surfaces a
    // floor like Binance USDCUSDT's `minQty=1` before we submit.
    if let Some(min_qty) = config.min_qty {
        if quantity < min_qty {
            return None;
        }
    }
    // Price the opportunity at what it will actually execute at. A depth-sized
    // trade spans several levels, so the touch is no longer its price: carrying
    // the touch forward would overstate the edge on the dashboard and, worse,
    // hand execution an IOC limit priced at a level that only covers the first
    // slice. The VWAPs are what the size was solved against, so they are what
    // the order must be priced and recorded against.
    let (entry_price, exit_price, gross_bps, net_bps) = match &depth_sized {
        Some(fill) => (
            fill.buy_vwap,
            fill.sell_vwap,
            fill.net_edge_bps + Decimal::from(buy_fee_bps + sell_fee_bps) + gas_bps,
            fill.net_edge_bps,
        ),
        None => (
            buy_quote.quote.best_ask,
            sell_quote.quote.best_bid,
            Decimal::from(gross_spread_bps_i64),
            Decimal::from(net_edge_bps_i64),
        ),
    };
    // MIN_NOTIONAL pre-flight - reject opportunities below the venue's
    // minimum order value so we don't burn an API call on a guaranteed
    // `-1013: Filter failure: NOTIONAL` rejection.
    let notional = quantity * entry_price;
    if notional < config.min_notional {
        return None;
    }

    Some(ArbOpportunity {
        symbol: config.symbol.clone(),
        buy_exchange: buy_quote.quote.exchange.clone(),
        sell_exchange: sell_quote.quote.exchange.clone(),
        buy_price: entry_price,
        sell_price: exit_price,
        quantity,
        gross_spread_bps: gross_bps,
        net_edge_bps: net_bps,
        buy_fee_bps: Decimal::from(buy_fee_bps),
        sell_fee_bps: Decimal::from(sell_fee_bps),
        gas_cost_bps: gas_bps,
        slippage_tolerance_bps: effective_slippage_bps,
        max_quote_age: config.max_quote_age,
        // Already capped at construction time - see RuntimeSymbolConfig.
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
/// diverge - not the full ask-over-bid cross a taker arb requires - which
/// is why a 1-3 bps stablecoin dislocation can clear fees here when the
/// taker path can't. Returns the highest-net-edge candidate, or `None`.
#[allow(clippy::too_many_arguments)]
fn best_maker_opportunity(
    book: &AggregatedBook,
    config: &RuntimeSymbolConfig,
    taker_fees_bps: &HashMap<ExchangeId, i64>,
    maker_fees_bps: &HashMap<ExchangeId, i64>,
    gas_costs_usd: &GasCosts,
    now: Instant,
    path_stats: &HashMap<PathKey, PathStats>,
    scoring: &ScoringConfig,
    maker_improve_ticks: u32,
    allocation: AllocationConfig,
) -> Option<ArbOpportunity> {
    // Keep only quotes inside the freshness window; a stale book on either leg
    // makes the maker price fiction. Cross-venue mid outliers are dropped too,
    // since a laggy feed sitting off the pack manufactures phantom maker edges the
    // staleness gate misses. Derivative legs go for a different reason: their gap
    // vs spot is basis, not maker edge.
    let fresh: Vec<&QuoteLevel> = book
        .quotes
        .values()
        .filter(|level| level.quote.observed_at.elapsed() <= config.max_quote_age)
        .filter(|level| !level.is_derivative)
        .filter(|level| !book.is_outlier_venue(&level.quote.exchange, config.max_quote_age))
        .collect();

    let mut best: Option<ArbOpportunity> = None;
    for maker in &fresh {
        // Asymmetric on purpose: a pool can be the hedge (a swap is a taker
        // action) but never the venue we rest on. See `QuoteLevel::rests_orders`.
        if maker.is_amm {
            continue;
        }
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
                    allocation,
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
/// near-miss panel so the operator can see *why* a pair isn't trading - the
/// dominant question for thin stablecoin spreads. All bps are integers;
/// `net_edge_bps = gross_spread_bps - buy_fee - sell_fee - gas`.
#[derive(Debug, Clone)]
pub struct NearMiss {
    pub symbol: Symbol,
    /// Which execution path evaluated this miss - `Taker` or `Maker`. Lets the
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
    /// Configured minimum edge (`min_spread`/`min_edge`) - one input to the
    /// required-edge bar.
    pub min_edge_bps: i64,
    /// Raw per-leg slippage tolerance. The breakeven cushion is a multiple of
    /// this (2x for taker, 1x for maker); `0` here means no cushion configured.
    pub slippage_bps: i64,
    /// The breakeven cushion that must be cleared (multiplier x slippage), or
    /// `0` when the breakeven gate is disabled - the other input to the bar.
    pub breakeven_bps: i64,
    /// The edge bar this near-miss had to clear: `max(min_edge, breakeven)`.
    pub required_edge_bps: i64,
    /// How far short the net edge fell (`required_edge_bps - net_edge_bps`,
    /// clamped at >= 0). The single number that answers "how close were we?".
    pub short_by_bps: i64,
    /// Human-readable classification of the blocking gate.
    pub reason: &'static str,
}

/// Everything a near-miss row actually reports: the route it describes, every
/// figure the panel prints, and the blocking gate. Two ticks sharing a
/// fingerprint render as identical rows.
type NearMissFingerprint = (
    ExchangeId,
    ExchangeId,
    i64,
    i64,
    i64,
    i64,
    i64,
    i64,
    &'static str,
);

impl NearMiss {
    fn fingerprint(&self) -> NearMissFingerprint {
        (
            self.buy_exchange.clone(),
            self.sell_exchange.clone(),
            self.gross_spread_bps,
            self.buy_fee_bps,
            self.sell_fee_bps,
            self.net_edge_bps,
            self.required_edge_bps,
            self.short_by_bps,
            self.reason,
        )
    }
}

/// Capture a priced diagnostic at most once per cadence, and only when it says
/// something the last row didn't. An idle book therefore produces one useful
/// explanation, then stays quiet until the answer changes.
///
/// The comparison is on the *reported* row, not the raw touch prices. Every
/// figure a near-miss carries is a whole number of basis points, so a parked
/// stablecoin whose ask drifts in its fifth decimal moved the touch without
/// moving anything an operator can read: a grid sitting at 0.9996 re-posted the
/// same "4 bps discount, short by 6" row every cadence for as long as it stayed
/// parked. Keying on the rendered content means a row appears when the price
/// moves a full basis point - the resolution the strategy's gates are written
/// in - and not for noise beneath it.
///
/// An unchanged row is still re-posted on the much slower [`NEARMISS_REPOST_AFTER`]
/// beat. Suppressing it forever made a genuinely idle bot and a dead one look
/// identical on the dashboard: a grid that was being evaluated every tick and
/// correctly declining to trade showed no rows for two days, which reads as an
/// outage. The heartbeat costs a few rows an hour and makes silence mean
/// something.
fn capture_priced_near_miss(
    last_record: &mut HashMap<Symbol, Instant>,
    last_rows: &mut HashMap<Symbol, NearMissFingerprint>,
    pending: &mut Option<NearMiss>,
    miss: NearMiss,
    now: Instant,
) {
    let since_last = last_record
        .get(&miss.symbol)
        .map(|last| now.duration_since(*last));
    let due = since_last.is_none_or(|elapsed| elapsed >= NEARMISS_RECORD_EVERY);
    let overdue = since_last.is_none_or(|elapsed| elapsed >= NEARMISS_REPOST_AFTER);
    let fingerprint = miss.fingerprint();
    let changed = last_rows
        .get(&miss.symbol)
        .is_none_or(|previous| *previous != fingerprint);
    if due && (changed || overdue) {
        last_record.insert(miss.symbol.clone(), now);
        last_rows.insert(miss.symbol.clone(), fingerprint);
        *pending = Some(miss);
    }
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
            "edge cleared - blocked by size/liquidity or scoring"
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
/// scoring / sizing gates - i.e. the best gap the market actually offered,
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
                && leg_untradeable_reason(level, &config.symbol, config.max_quote_age).is_none()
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
            // gap math - no gates. Tuple: (buy_price, sell_price, reference,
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
/// to clearing the bar - **ignoring** the min-edge / breakeven / scoring /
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
    gas_costs_usd: &GasCosts,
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
                && leg_untradeable_reason(level, &config.symbol, config.max_quote_age).is_none()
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
            // Signed gross spread from the Decimal touches, NOT the quantized *_ticks. At a
            // coarse price_scale a sub-dollar asset resolves to a handful of ticks, so a
            // 1-tick rounding gap balloons into a bogus four-figure bps spread. Negative
            // when the pair doesn't cross.
            let buy_price = buy.quote.best_ask;
            let gross_bps_exact =
                ((sell.quote.best_bid - buy_price) / buy_price) * Decimal::from(10_000);
            let gross_bps = match gross_bps_exact.round_dp(0).to_i64() {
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
            // Exact gas, folded in before the single rounding - matching
            // `build_opportunity`, so a near miss reports the same shortfall
            // the real gate measured rather than a gas-free version of it.
            let gas_bps = gas_cost_bps(gas_costs_usd, &buy.quote.exchange, config, buy_price)
                + gas_cost_bps(gas_costs_usd, &sell.quote.exchange, config, buy_price);
            let net_bps = match (gross_bps_exact - Decimal::from(buy_fee + sell_fee) - gas_bps)
                .floor()
                .to_i64()
            {
                Some(value) => value,
                None => continue,
            };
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
    gas_costs_usd: &GasCosts,
    now: Instant,
    path_stats: &HashMap<PathKey, PathStats>,
    scoring: &ScoringConfig,
    maker_improve_ticks: u32,
    allocation: AllocationConfig,
) -> Option<ArbOpportunity> {
    // Reject stale (price-frozen) or off-peg legs before anything else - these
    // are the source of phantom persistent stablecoin "edges".
    if leg_untradeable_reason(maker, &config.symbol, config.max_quote_age).is_some()
        || leg_untradeable_reason(hedge, &config.symbol, config.max_quote_age).is_some()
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

    // Queue-priority improvement: rather than rest at the touch (the back of the
    // FIFO queue) post maker_improve_ticks inside it. Capped so the improved price
    // never crosses the maker venue's own spread and only moves in our favour. The
    // edge is re-accounted below, so an improvement that eats it is dropped.
    let tick = Decimal::new(1, config.price_scale);
    let improve = tick * Decimal::from(maker_improve_ticks);
    // Improved resting BUY: a higher bid, never reaching the maker ask.
    let maker_buy_px = (maker.quote.best_bid + improve)
        .min(maker.quote.best_ask - tick)
        .max(maker.quote.best_bid);
    // Improved resting SELL: a lower ask, never reaching the maker bid.
    let maker_sell_px = (maker.quote.best_ask - improve)
        .max(maker.quote.best_bid + tick)
        .min(maker.quote.best_ask);

    // Resolve the canonical (buy_exchange, sell_exchange) framing, the maker resting
    // price, per-leg fill prices, the reference price for the gross-spread %, and
    // the depth we can lean on. The hedge fills at the opposite venue's near touch.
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
        // Rest a BUY on `maker` (fill ~ maker.bid), taker-SELL on `hedge`
        // (fill ~ hedge.bid). We profit when hedge.bid > maker.bid.
        Side::Buy => (
            maker.quote.exchange.clone(),
            hedge.quote.exchange.clone(),
            maker_buy_px,
            hedge.quote.best_bid,
            maker_fee_bps,
            hedge_taker_fee_bps,
            maker_buy_px,
            maker_buy_px,
            hedge.quote.best_bid,
            maker_buy_px,
            hedge.quote.bid_size.min(maker.quote.bid_size),
        ),
        // Rest a SELL on `maker` (fill ~ maker.ask), taker-BUY on `hedge`
        // (fill ~ hedge.ask). We profit when maker.ask > hedge.ask.
        Side::Sell => (
            hedge.quote.exchange.clone(),
            maker.quote.exchange.clone(),
            hedge.quote.best_ask,
            maker_sell_px,
            hedge_taker_fee_bps,
            maker_fee_bps,
            maker_sell_px,
            hedge.quote.best_ask,
            maker_sell_px,
            hedge.quote.best_ask,
            hedge.quote.ask_size.min(maker.quote.ask_size),
        ),
    };

    if spread_ref_price <= Decimal::ZERO || spread_high <= spread_low {
        return None;
    }

    // Gross spread in bps between the two venues' relevant touches.
    let gross_spread_bps = ((spread_high - spread_low) / spread_ref_price) * Decimal::from(10_000);
    let gross_spread_bps_i64 = gross_spread_bps.round_dp(0).to_i64()?;
    // Gas on the on-chain leg (CEX legs are 0) - the whole point of the
    // CEX↔DEX path is that one leg is a DEX swap that costs gas. Exact, then
    // floored once with the rest of the costs; see `gas_cost_bps`.
    let gas_bps = gas_cost_bps(gas_costs_usd, &buy_exchange, config, spread_ref_price)
        + gas_cost_bps(gas_costs_usd, &sell_exchange, config, spread_ref_price);
    let net_edge_bps_i64 = (gross_spread_bps - Decimal::from(buy_fee_bps + sell_fee_bps) - gas_bps)
        .floor()
        .to_i64()?;
    if net_edge_bps_i64 < config.min_edge_bps_i64 {
        return None;
    }

    // Effective hedge cushion: profile tolerance floored by liquidity family, as in
    // the taker path. The maker hedge IOC strands the same way, so it needs the same
    // cushion. Stored on the opportunity so execution prices the IOC with it.
    let effective_slippage_bps = crate::config::effective_slippage_cushion_bps(
        &config.symbol.0,
        config.slippage_tolerance_bps,
    );
    // Adaptive volatility term: only the hedge leg is a taker IOC racing the book,
    // so only the hedge venue's move rate widens the cushion. The resting maker leg
    // fills at its limit price and carries no slippage.
    let effective_slippage_bps = if effective_slippage_bps > Decimal::ZERO {
        effective_slippage_bps.max(hedge.vol_cushion_bps())
    } else {
        effective_slippage_bps
    };

    // Breakeven gate. Unlike the taker pair, only ONE leg (the hedge) is a
    // taker IOC that eats the slippage cushion - the maker leg fills at its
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
    // expected edge) - see `scoring::passes_path_gate`.
    if let Some(stats) = path_stats.get(&path_key) {
        if !crate::scoring::passes_path_gate(stats, scoring, Decimal::from(net_edge_bps_i64)) {
            return None;
        }
    }

    // Sizing mirrors the taker path, clamped to the depth available at the maker
    // price and the hedge touch. Edge-proportional sizing uses the maker entry bar,
    // since only the hedge leg eats slippage.
    let maker_entry_floor_bps = config
        .min_edge_bps_i64
        .max(if scoring.require_breakeven_edge {
            slippage_bps_i64
        } else {
            0
        })
        .max(1);
    let size_multiplier = allocation.size_multiplier(
        net_edge_bps_i64,
        maker_entry_floor_bps,
        path_stats.get(&path_key),
        scoring,
    );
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
        gas_cost_bps: gas_bps,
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
        // Triangular cycles run on a single CEX, which has no gas.
        gas_cost_bps: Decimal::ZERO,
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
/// edge/breakeven/sizing gates - used for the dashboard near-miss panel.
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
                || leg_untradeable_reason(level, &leg.symbol, triangle.max_quote_age).is_some()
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
    nearmiss_last_row: &mut HashMap<Symbol, NearMissFingerprint>,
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
                || leg_untradeable_reason(level, &leg.symbol, triangle.max_quote_age).is_some()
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
                touch: (None, None),
            },
        );
        return Some(opp);
    }

    // Nothing cleared - capture the closest cycle only when it reports
    // something the last dashboard row didn't, as well as respecting the
    // usual per-symbol cadence.
    if let Some(miss) = best_triangular_nearmiss(triangles, books, fees_bps, scoring) {
        capture_priced_near_miss(
            nearmiss_last_record,
            nearmiss_last_row,
            pending_near_miss,
            miss,
            now,
        );
    }
    None
}

fn decimal_price_to_ticks(value: Decimal, price_scale: u32) -> Option<i64> {
    let factor = Decimal::from(10_i64.pow(price_scale));
    (value * factor).round_dp(0).to_i64()
}

impl AggregatedBook {
    /// `range_bucket` is the duration of *one* [`RangeRing`] bucket, i.e. the
    /// configured range window divided by [`GRID_RANGE_BUCKETS`].
    fn upsert(&mut self, exchange: ExchangeId, mut level: QuoteLevel, range_bucket: Duration) {
        // The book is changing, so any cached cross-venue consensus is stale.
        self.consensus_cache.set(None);
        self.fallback_consensus_cache.set(None);
        // Pull out the ticks before moving `level` into the quotes map so we
        // don't have to clone the QuoteLevel just to keep the BTreeSet
        // indexes in sync - this runs on every quote tick.
        let bid_ticks = level.bid_ticks;
        let ask_ticks = level.ask_ticks;
        // Carry forward the price-change time when this tick repeats the previous
        // top-of-book, so price_changed_at.elapsed() measures how long the price has
        // truly been frozen rather than how often the venue re-sends it.
        if let Some(previous) = self.quotes.get(&exchange) {
            if previous.bid_ticks == bid_ticks && previous.ask_ticks == ask_ticks {
                level.price_changed_at = previous.price_changed_at;
            }
            // Live-volatility EWMA (bps/sec of mid movement) for the adaptive cushion.
            // Measured venue-local so a static cross-venue offset contributes nothing and
            // heartbeat re-quotes decay the estimate.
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
                let rate_bps_per_sec = move_bps(prev_mid, mid) * dec!(1000) / dt_ms;
                level.vol_bps_per_sec = VOL_EWMA_ALPHA * rate_bps_per_sec
                    + (Decimal::ONE - VOL_EWMA_ALPHA) * previous.vol_bps_per_sec;
            } else {
                // One-sided books can't produce an honest mid; keep the prior
                // estimate rather than resetting it.
                level.vol_bps_per_sec = previous.vol_bps_per_sec;
            }
            // Carry the range history forward from the entry being replaced and
            // fold this quote into it. The incoming `level` was built fresh from
            // one quote, so without this the window would restart every tick.
            let mut range = previous.range;
            range.observe(
                level.quote.best_ask,
                level.quote.best_bid,
                level.quote.observed_at,
                range_bucket,
            );
            level.range = range;
        }
        if let Some(previous) = self.quotes.insert(exchange.clone(), level) {
            self.bids.remove(&(previous.bid_ticks, exchange.clone()));
            self.asks.remove(&(previous.ask_ticks, exchange.clone()));
        }

        self.bids.insert((bid_ticks, exchange.clone()));
        self.asks.insert((ask_ticks, exchange));
    }

    fn best_bid_excluding(
        &self,
        exchange: &ExchangeId,
        max_quote_age: Duration,
    ) -> Option<&QuoteLevel> {
        self.bids
            .iter()
            .rev()
            .filter(|(_, candidate_exchange)| candidate_exchange != exchange)
            .filter_map(|(_, candidate_exchange)| self.quotes.get(candidate_exchange))
            .find(|level| {
                level.quote.observed_at.elapsed() <= max_quote_age
                    && level.bid_ticks > 0
                    && !level.is_derivative
                    && !self.is_outlier_venue(&level.quote.exchange, max_quote_age)
            })
    }

    fn best_ask_excluding(
        &self,
        exchange: &ExchangeId,
        max_quote_age: Duration,
    ) -> Option<&QuoteLevel> {
        self.asks
            .iter()
            .filter(|(_, candidate_exchange)| candidate_exchange != exchange)
            .filter_map(|(_, candidate_exchange)| self.quotes.get(candidate_exchange))
            .find(|level| {
                level.quote.observed_at.elapsed() <= max_quote_age
                    && level.ask_ticks > 0
                    && !level.is_derivative
                    && !self.is_outlier_venue(&level.quote.exchange, max_quote_age)
            })
    }

    /// Median mid-price across every venue with a fresh, two-sided quote.
    /// `None` when fewer than three venues are fresh - too few to tell a real
    /// cross-venue gap from a single bad-data outlier, so the outlier gate is
    /// disabled rather than guessing.
    fn consensus_mid(&self, max_quote_age: Duration) -> Option<Decimal> {
        // Memoized per tick, invalidated on every upsert, so the rebuild+sort runs at
        // most once per scan even though outlier checks call this O(n^2) times. Keyed
        // by max_quote_age so a different freshness window can't read a stale memo.
        if let Some((age, cached)) = self.consensus_cache.get() {
            if age == max_quote_age {
                return cached;
            }
        }
        let mids: Vec<Decimal> = self
            .quotes
            .values()
            .filter(|l| {
                l.quote.observed_at.elapsed() <= max_quote_age
                    && l.bid_ticks > 0
                    && l.ask_ticks > 0
                    // A derivative venue's mid legitimately sits off the spot
                    // pack (basis) - including it would drag the median that
                    // polices the true spot venues.
                    && !l.is_derivative
            })
            .map(|l| (l.quote.best_bid + l.quote.best_ask) / dec!(2))
            .collect();
        let result = if mids.len() < 3 {
            None
        } else {
            Some(median(&mids))
        };
        self.consensus_cache.set(Some((max_quote_age, result)));
        result
    }

    /// Stablecoin-grid reference price. The normal cross-venue outlier detector
    /// retains its three-venue requirement; a user can explicitly run the grid
    /// with one fresh venue while the absolute-peg, history and L2 safeguards
    /// remain in force.
    fn consensus_mid_with_min(
        &self,
        max_quote_age: Duration,
        min_venues: usize,
    ) -> Option<Decimal> {
        let mids = self
            .quotes
            .values()
            .filter(|level| {
                level.quote.observed_at.elapsed() <= max_quote_age
                    && level.bid_ticks > 0
                    && level.ask_ticks > 0
                    && !level.is_derivative
            })
            .map(|level| (level.quote.best_bid + level.quote.best_ask) / dec!(2))
            .collect::<Vec<_>>();
        (mids.len() >= min_venues.max(1)).then(|| median(&mids))
    }

    /// True when this venue's mid sits more than [`MAX_VENUE_DEVIATION_BPS`]
    /// from the cross-venue consensus - the signature of a bad/laggy feed
    /// manufacturing a persistent phantom gap, which the staleness gate misses
    /// because the feed still re-prices every tick. Excludes the venue's leg
    /// from both the taker and maker paths. No-op when there's no consensus.
    fn is_outlier_venue(&self, exchange: &ExchangeId, max_quote_age: Duration) -> bool {
        let Some(level) = self.quotes.get(exchange) else {
            return false;
        };
        if level.bid_ticks <= 0 || level.ask_ticks <= 0 {
            return false;
        }
        let mid = (level.quote.best_bid + level.quote.best_ask) / dec!(2);

        // Tight gate first: venues quoting inside the profile's own freshness
        // window, judged strictly.
        if let Some(consensus) = self.consensus_mid(max_quote_age) {
            if consensus > Decimal::ZERO {
                return move_bps(consensus, mid) > MAX_VENUE_DEVIATION_BPS;
            }
        }

        // No tight consensus (a thin pair, where three venues rarely tick
        // inside the same window). Judge against the looser one instead.
        match self.fallback_consensus_mid() {
            Some(consensus) if consensus > Decimal::ZERO => {
                move_bps(consensus, mid) > MAX_VENUE_DEVIATION_FALLBACK_BPS
            }
            _ => false,
        }
    }

    /// Consensus mid over a window wide enough that thin pairs still have one.
    ///
    /// Same median-of-mids as [`Self::consensus_mid`], but admitting quotes up
    /// to [`CONSENSUS_FALLBACK_WINDOW`] old. Only ever compared against
    /// [`MAX_VENUE_DEVIATION_FALLBACK_BPS`], so a mid that has drifted a little
    /// while sitting in the window cannot exclude an honest venue.
    fn fallback_consensus_mid(&self) -> Option<Decimal> {
        if let Some(cached) = self.fallback_consensus_cache.get() {
            return cached;
        }
        let mids: Vec<Decimal> = self
            .quotes
            .values()
            .filter(|l| {
                l.quote.observed_at.elapsed() <= CONSENSUS_FALLBACK_WINDOW
                    && l.bid_ticks > 0
                    && l.ask_ticks > 0
                    && !l.is_derivative
            })
            .map(|l| (l.quote.best_bid + l.quote.best_ask) / dec!(2))
            .collect();
        let result = (mids.len() >= 3).then(|| median(&mids));
        self.fallback_consensus_cache.set(Some(result));
        result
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
    use super::{
        Aggregator, Arc, GRID_REENTRY_EVERY, NEARMISS_RECORD_EVERY, NEARMISS_REPOST_AFTER,
        NearMiss, capture_priced_near_miss,
    };
    use crate::config::{AllocationConfig, DelayedExitConfig, ExecutionStyle, SymbolConfig};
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
    fn frozen_after_scales_with_freshness_window_and_clamps() {
        use super::{STALE_QUOTE_CEILING, STALE_QUOTE_FLOOR, frozen_after};
        // Mid-range alt window scales by the multiple (3x).
        assert_eq!(
            frozen_after(Duration::from_millis(800)),
            Duration::from_millis(2400)
        );
        // A very fast pair is held to the floor, not 3x a tiny window.
        assert_eq!(frozen_after(Duration::from_millis(200)), STALE_QUOTE_FLOOR);
        // A slow/illiquid pair is still capped at the ceiling - far tighter
        // than the old flat 5 s.
        assert_eq!(frozen_after(Duration::from_secs(3)), STALE_QUOTE_CEILING);
    }

    /// Build a level whose range ring holds `series` as chronological
    /// `(ask high, bid low)` buckets, oldest first.
    fn level_with_range(series: &[(Decimal, Decimal)]) -> super::QuoteLevel {
        let (ask, bid) = *series.last().expect("series must not be empty");
        let mut ring = super::RangeRing::seeded(Decimal::ZERO, Decimal::ZERO, Instant::now());
        // Write the buckets directly rather than replaying ticks: this fixes
        // the ordering under test without depending on wall-clock timing.
        for (index, (high, low)) in series.iter().rev().enumerate() {
            ring.buckets[(super::GRID_RANGE_BUCKETS - index) % super::GRID_RANGE_BUCKETS] =
                (*high, *low);
        }
        ring.head = 0;
        super::QuoteLevel {
            quote: Quote {
                exchange: ExchangeId::new("mexc"),
                symbol: Symbol::new("USDF/USDT"),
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
            is_amm: false,
            range: ring,
        }
    }

    /// A one-way slide must not read as a tradeable range. Raw high-minus-low
    /// cannot tell a stablecoin that swung 40 bps repeatedly from one that
    /// quietly repriced 40 bps lower and stayed there, and the dead one looks
    /// *better* because its book is calmer. The grid must refuse it - there is
    /// no resistance to sell into, only a price that used to be higher.
    #[test]
    fn a_pair_that_slid_and_stayed_down_reports_no_tradeable_range() {
        // Slid: high first, then a steady decline that never recovers.
        let slid = level_with_range(&[
            (dec!(1.0000), dec!(0.9999)),
            (dec!(0.9990), dec!(0.9989)),
            (dec!(0.9975), dec!(0.9974)),
            (dec!(0.9961), dec!(0.9960)),
        ]);
        assert!(
            slid.observed_range_bps() < dec!(2),
            "a pair that repriced down and stayed there has no range to trade, got {}",
            slid.observed_range_bps()
        );

        // Swung: the same 40 bps of travel, but the low came *first* and the
        // market traded back up to the top of it afterwards. That is a grid pair.
        let swung = level_with_range(&[
            (dec!(0.9961), dec!(0.9960)),
            (dec!(0.9975), dec!(0.9974)),
            (dec!(1.0000), dec!(0.9999)),
        ]);
        assert!(
            swung.observed_range_bps() > dec!(38),
            "an oscillating pair must keep its full range, got {}",
            swung.observed_range_bps()
        );
    }

    /// The failure this rework exists to fix. A stablecoin that prints a couple
    /// of times a day and sits perfectly still in between - Bybit's TUSD/USDT -
    /// used to measure zero travel during every quiet stretch, because the old
    /// statistic read the running high of the *current* bucket only. The support
    /// bid therefore could not be armed except in the minutes right after a
    /// move, by which point the price was already at the top of it.
    #[test]
    fn a_swing_earlier_in_the_window_survives_a_long_quiet_stretch() {
        let mut series = vec![(dec!(0.9962), dec!(0.9961)), (dec!(1.0002), dec!(1.0001))];
        // Hours of a completely motionless book after the move.
        series.extend(std::iter::repeat_n((dec!(0.9973), dec!(0.9972)), 8));
        let quiet = level_with_range(&series);
        assert!(
            quiet.observed_range_bps() > dec!(38),
            "the swing is still inside the window and must still count, got {}",
            quiet.observed_range_bps()
        );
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
            is_amm: false,
            range: super::RangeRing::seeded(ask, bid, Instant::now()),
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

    /// Build the aggregator + scoring + fee setup shared by the depth-sizing
    /// tests, so the two differ only by whether a depth cache is attached.
    fn depth_sizing_fixture(
        symbol: &Symbol,
    ) -> (Aggregator, ScoringConfig, HashMap<ExchangeId, i64>) {
        let mut aggregator = Aggregator::new(vec![SymbolConfig {
            symbol: symbol.clone(),
            min_edge_bps: dec!(5),
            max_quote_age: Duration::from_secs(1),
            price_scale: 2,
            trade_size: dec!(0),
            slippage_tolerance_bps: dec!(0),
            // Asks for $1000 of notional - far more than the 1-unit touch below
            // can supply, so the clamp is what decides the size.
            trade_notional_usd: Some(dec!(1000)),
            quantity_scale: 6,
        }]);
        aggregator.cooldown = Duration::ZERO;
        let scoring = ScoringConfig {
            min_success_rate: dec!(0.3),
            min_expected_edge_bps: dec!(1),
            miss_penalty_bps: dec!(5),
            warmup_attempts: 3,
            require_breakeven_edge: false,
            min_fill_rate: dec!(0.10),
            skip_penalty_bps: Decimal::ZERO,
            stats_half_life_secs: 1800,
        };
        let mut fees = HashMap::new();
        fees.insert(ExchangeId::new("alpha"), 0);
        fees.insert(ExchangeId::new("beta"), 0);
        (aggregator, scoring, fees)
    }

    fn depth_book(
        exchange: &str,
        symbol: &Symbol,
        bids: Vec<(Decimal, Decimal)>,
        asks: Vec<(Decimal, Decimal)>,
    ) -> crate::domain::OrderBookSnapshot {
        crate::domain::OrderBookSnapshot {
            exchange: ExchangeId::new(exchange),
            symbol: symbol.clone(),
            bids: bids
                .into_iter()
                .map(|(price, quantity)| crate::domain::BookLevel { price, quantity })
                .collect(),
            asks: asks
                .into_iter()
                .map(|(price, quantity)| crate::domain::BookLevel { price, quantity })
                .collect(),
            observed_at: Instant::now(),
        }
    }

    /// The behaviour this whole feature exists to change: with the same quotes
    /// and the same edge bar, a bot that can see the book takes materially more
    /// size than one clamped to the touch.
    #[test]
    fn depth_sizing_takes_more_size_than_the_top_of_book_clamp() {
        let symbol = Symbol::new("WETH/USDC");

        // Baseline: no depth cache, so sizing is clamped to the 1-unit touch.
        let (mut flat, scoring, fees) = depth_sizing_fixture(&symbol);
        assert!(
            flat.on_market_event(
                make_event("alpha", &symbol, dec!(99), dec!(100), dec!(1)),
                &fees,
                &HashMap::new(),
                &scoring,
            )
            .is_none()
        );
        let touch_sized = flat
            .on_market_event(
                make_event("beta", &symbol, dec!(101), dec!(102), dec!(1)),
                &fees,
                &HashMap::new(),
                &scoring,
            )
            .expect("edge exists");
        assert_eq!(
            touch_sized.quantity,
            dec!(1),
            "clamped to the displayed touch"
        );
        assert_eq!(touch_sized.buy_price, dec!(100), "priced at the touch");

        // Same quotes, but now the book behind the touch is visible: 20 more
        // units rest one cent worse on each side, still far inside the 5 bps bar.
        let cache = Arc::new(crate::depth_cache::DepthCache::new(Duration::from_secs(30)));
        cache.insert(depth_book(
            "alpha",
            &symbol,
            vec![],
            vec![(dec!(100), dec!(1)), (dec!(100.01), dec!(20))],
        ));
        cache.insert(depth_book(
            "beta",
            &symbol,
            vec![(dec!(101), dec!(1)), (dec!(100.99), dec!(20))],
            vec![],
        ));

        let (deep, _, _) = depth_sizing_fixture(&symbol);
        let mut deep = deep.with_depth_cache(Arc::clone(&cache));
        assert!(
            deep.on_market_event(
                make_event("alpha", &symbol, dec!(99), dec!(100), dec!(1)),
                &fees,
                &HashMap::new(),
                &scoring,
            )
            .is_none()
        );
        let depth_sized = deep
            .on_market_event(
                make_event("beta", &symbol, dec!(101), dec!(102), dec!(1)),
                &fees,
                &HashMap::new(),
                &scoring,
            )
            .expect("edge exists");

        assert!(
            depth_sized.quantity > touch_sized.quantity,
            "depth sizing took {} vs the touch clamp's {}",
            depth_sized.quantity,
            touch_sized.quantity
        );
        // The whole $1000 envelope is reachable now (10 units at ~$100).
        assert_eq!(depth_sized.quantity, dec!(10));
        // ...and it is priced at the blended VWAP it will really execute at,
        // not at the touch, so the recorded edge is not a fiction.
        assert!(
            depth_sized.buy_price > dec!(100) && depth_sized.buy_price < dec!(100.01),
            "expected a blended entry VWAP, got {}",
            depth_sized.buy_price
        );
        assert!(depth_sized.net_edge_bps > dec!(5));
    }

    /// A stale snapshot must not be used: it is no longer evidence about the
    /// book, and sizing off it would be sizing off a guess.
    #[test]
    fn stale_depth_falls_back_to_the_touch_clamp() {
        let symbol = Symbol::new("WETH/USDC");
        let cache = Arc::new(crate::depth_cache::DepthCache::new(Duration::from_millis(
            1,
        )));
        let mut stale = depth_book(
            "alpha",
            &symbol,
            vec![],
            vec![(dec!(100), dec!(1)), (dec!(100.01), dec!(20))],
        );
        stale.observed_at = Instant::now() - Duration::from_secs(60);
        cache.insert(stale);
        let mut stale_bid = depth_book(
            "beta",
            &symbol,
            vec![(dec!(101), dec!(1)), (dec!(100.99), dec!(20))],
            vec![],
        );
        stale_bid.observed_at = Instant::now() - Duration::from_secs(60);
        cache.insert(stale_bid);

        let (aggregator, scoring, fees) = depth_sizing_fixture(&symbol);
        let mut aggregator = aggregator.with_depth_cache(cache);
        assert!(
            aggregator
                .on_market_event(
                    make_event("alpha", &symbol, dec!(99), dec!(100), dec!(1)),
                    &fees,
                    &HashMap::new(),
                    &scoring,
                )
                .is_none()
        );
        let opportunity = aggregator
            .on_market_event(
                make_event("beta", &symbol, dec!(101), dec!(102), dec!(1)),
                &fees,
                &HashMap::new(),
                &scoring,
            )
            .expect("edge exists");
        assert_eq!(
            opportunity.quantity,
            dec!(1),
            "stale depth must not size up"
        );
        assert_eq!(opportunity.buy_price, dec!(100));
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
        // venue is a perp: the gap is basis, so no instant pair may form -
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

    fn outlier_scoring() -> ScoringConfig {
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
    fn delayed_entry_requires_persistence_and_emits_buy_and_hold() {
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
                stablecoin_range_window_secs: 21_600,
                stablecoin_require_observed_range: true,
                min_entry_discount_bps: dec!(30),
                max_entry_discount_bps: dec!(100),
                persistence_ticks: 3,
                max_local_spread_bps: dec!(20),
                stablecoin_max_local_spread_bps: dec!(20),
            },
        );
        let mut scoring = outlier_scoring();
        scoring.require_breakeven_edge = false;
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
            .expect("persistent discount should open delayed entry");
        assert!(matches!(opportunity.plan, ExecutionPlan::BuyAndHold));
        assert_eq!(opportunity.buy_exchange, opportunity.sell_exchange);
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
                stablecoin_range_window_secs: 21_600,
                stablecoin_require_observed_range: true,
                min_entry_discount_bps: dec!(10),
                max_entry_discount_bps: dec!(200),
                persistence_ticks: 1,
                max_local_spread_bps: dec!(25),
                stablecoin_max_local_spread_bps: dec!(25),
            },
        );
        let mut scoring = outlier_scoring();
        scoring.require_breakeven_edge = false;
        let fees = HashMap::from([
            (ExchangeId::new("fair-a"), 300),
            (ExchangeId::new("fair-b"), 300),
            (ExchangeId::new("fair-c"), 300),
            (ExchangeId::new("fair-d"), 300),
            (ExchangeId::new("cheap"), 1),
        ]);
        for venue in ["fair-a", "fair-b"] {
            assert!(
                aggregator
                    .on_market_event(
                        make_event(venue, &symbol, dec!(0.9999), dec!(1.0001), dec!(10_000)),
                        &fees,
                        &HashMap::new(),
                        &scoring,
                    )
                    .is_none()
            );
        }
        let opportunity = aggregator
            .on_market_event(
                make_event("fair-c", &symbol, dec!(0.9999), dec!(1.0001), dec!(10_000)),
                &fees,
                &HashMap::new(),
                &scoring,
            )
            .expect("the grid should arm once three healthy venues establish the peg");
        assert!(matches!(
            opportunity.plan,
            ExecutionPlan::StablecoinRepeg { .. }
        ));
        assert!(opportunity.buy_price < Decimal::ONE);
        assert_eq!(opportunity.sell_price, dec!(1.0001));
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
            stablecoin_range_window_secs: 21_600,
            stablecoin_require_observed_range: true,
            min_entry_discount_bps: dec!(10),
            max_entry_discount_bps: dec!(200),
            persistence_ticks: 1,
            max_local_spread_bps: dec!(25),
            stablecoin_max_local_spread_bps: dec!(25),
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
        assert!(matches!(
            opportunity.plan,
            ExecutionPlan::StablecoinRepeg { .. }
        ));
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
                stablecoin_range_window_secs: 21_600,
                stablecoin_require_observed_range: true,
                min_entry_discount_bps: dec!(10),
                max_entry_discount_bps: dec!(2000),
                persistence_ticks: 1,
                max_local_spread_bps: dec!(25),
                stablecoin_max_local_spread_bps: dec!(25),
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

    /// One-venue grid config used by the two tests below.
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
            stablecoin_range_window_secs: 21_600,
            stablecoin_require_observed_range: true,
            min_entry_discount_bps: dec!(10),
            max_entry_discount_bps: dec!(200),
            persistence_ticks: 1,
            max_local_spread_bps: dec!(25),
            stablecoin_max_local_spread_bps: dec!(60),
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
        // 10bps taker, free maker - the zero-fee stablecoin promotion this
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

        // Same market, but the venue charges to post. The grid still arms so
        // it can inspect live L2; the executor now requires the selected
        // wall-to-wall path to cover both fees plus minimum edge.
        let mut costly = delayed_test_aggregator(&symbol, grid_only_config()).with_maker_config(
            crate::config::ExecutionStyle::Taker,
            HashMap::from([(venue, 10)]),
        );
        let costly = tick(&mut costly).expect("fee viability is decided from the actual L2 walls");
        assert_eq!(costly.buy_fee_bps + costly.sell_fee_bps, dec!(20));
    }

    /// A grid runs both legs on one venue, and the cross-venue near-miss scan
    /// skips same-exchange pairs - so before this the strategy had no way to
    /// report anything at all, and "no trades" was indistinguishable from "no
    /// opportunity". It must say which gate blocked it and by how much.
    #[test]
    fn a_grid_arms_even_when_the_touch_does_not_cover_fees() {
        let symbol = Symbol::new("USDF/USDT");
        let venue = ExchangeId::new("only");
        let mut scoring = outlier_scoring();
        scoring.require_breakeven_edge = false;
        // 30bps each side: no realistic peg dip covers it.
        let taker = HashMap::from([(venue.clone(), 30)]);
        let mut aggregator = delayed_test_aggregator(&symbol, grid_only_config())
            .with_maker_config(
                crate::config::ExecutionStyle::Taker,
                HashMap::from([(venue.clone(), 30)]),
            );

        let opportunity = aggregator
            .on_market_event(
                make_event("only", &symbol, dec!(0.9984), dec!(0.9985), dec!(10_000)),
                &taker,
                &HashMap::new(),
                &scoring,
            )
            .expect("the grid must arm before a fill; live L2 decides whether walls clear fees");
        assert_eq!(opportunity.buy_exchange, venue);
        assert_eq!(opportunity.buy_exchange, opportunity.sell_exchange);
        assert_eq!(opportunity.buy_fee_bps + opportunity.sell_fee_bps, dec!(60));
    }

    /// The touch spread means opposite things to the two strategies sharing
    /// this config, so one limit could not serve both. Bybit's TUSD/USDT quotes
    /// 0.9972/1.0001 - a 29 bps spread that is not a cost to the grid but the
    /// room it trades in - and the 25 bps bar written for the spread-crossing
    /// volatile path refused it on every tick while a 40 bps round trip sat
    /// inside it.
    #[test]
    fn the_grid_gets_its_own_local_spread_limit() {
        let symbol = Symbol::new("TUSD/USDT");
        let venue = ExchangeId::new("bybit");
        let mut scoring = outlier_scoring();
        scoring.require_breakeven_edge = false;
        let taker = HashMap::from([(venue.clone(), 10)]);
        let maker = HashMap::from([(venue.clone(), 10)]);
        // The real book, to the tick.
        let event = || make_event("bybit", &symbol, dec!(0.9972), dec!(1.0001), dec!(10_000));

        let mut generous = delayed_test_aggregator(&symbol, grid_only_config())
            .with_maker_config(crate::config::ExecutionStyle::Maker, maker.clone());
        assert!(
            generous
                .on_market_event(event(), &taker, &HashMap::new(), &scoring)
                .is_some(),
            "a 29 bps spread is inside the grid's own 60 bps limit"
        );

        // The volatile path's tighter bar, applied to the grid, is what used to
        // happen and must no longer.
        let mut strict_config = grid_only_config();
        strict_config.stablecoin_max_local_spread_bps = dec!(25);
        let mut strict = delayed_test_aggregator(&symbol, strict_config)
            .with_maker_config(crate::config::ExecutionStyle::Maker, maker.clone());
        assert!(
            strict
                .on_market_event(event(), &taker, &HashMap::new(), &scoring)
                .is_none(),
            "the limit still binds when it is genuinely set below the spread"
        );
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

    /// The re-fire gates ask "is this the same top-of-book edge I already
    /// traded?", which is the right question for a taker pair and the wrong one
    /// for the grid: it rests behind the touch, and its second bucket bids a
    /// *lower* support that needs no top-of-book movement to become worth
    /// taking. Left applied, a pegged pair — whose touch by definition sits
    /// still — could re-enter only as often as its touch happened to jitter two
    /// ticks, which is the difference between a grid and a bot that fires once.
    #[test]
    fn a_grid_re_enters_on_a_book_whose_touch_has_not_moved() {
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
        // Live/paper scoping: the gates only engage on a non-zero cooldown. Both
        // wall-clock throttles are set below the tick spacing, so anything that
        // blocks here is a price gate rather than a timer.
        aggregator.cooldown = Duration::from_nanos(1);
        aggregator.grid_reentry_every = Duration::from_nanos(1);

        let event = || make_event("only", &symbol, dec!(0.9984), dec!(0.9985), dec!(10_000));
        let first = aggregator
            .on_market_event(event(), &taker, &HashMap::new(), &scoring)
            .expect("first tick should arm a grid entry");
        assert!(matches!(first.plan, ExecutionPlan::StablecoinRepeg { .. }));

        // The entry filled and is now held inventory. That arms the post-fill
        // dwell, and clears the in-flight guard.
        let mut filled = fill_feedback(&symbol, "only", "only", first.buy_price, first.sell_price);
        filled.status = ExecutionStatus::BuyOnlyHeld;
        aggregator.on_execution_feedback(&filled);

        // Byte-identical book. A taker path would (correctly) be suppressed here.
        assert!(
            aggregator
                .on_market_event(event(), &taker, &HashMap::new(), &scoring)
                .is_some(),
            "the grid must be able to take its next bucket on an unchanged touch"
        );

        // The exemption is from the *price* gates, not from throttling: a
        // refused attempt costs an L2 fetch and a persisted row, so restoring
        // the production spacing must immediately quiet the market down again.
        aggregator.grid_reentry_every = GRID_REENTRY_EVERY;
        aggregator.on_execution_feedback(&skip_feedback(&symbol, "only", "only"));
        assert!(
            aggregator
                .on_market_event(event(), &taker, &HashMap::new(), &scoring)
                .is_none(),
            "grid attempts must still be spaced by GRID_REENTRY_EVERY"
        );
    }

    /// The runtime's own answer to the question the wall selector cannot ask.
    /// A book can hold a support and a resistance far enough apart to cover a
    /// round trip while the price never travels between them - Bybit's USDTB
    /// carries walls 26 bps apart and has moved under 5 bps a day for five
    /// hundred days. The emitted plan carries what the pair has actually done so
    /// the executor can say that on the row.
    #[test]
    fn the_plan_carries_how_far_the_pair_has_actually_moved() {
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

        // Two ticks spanning 0.9990 bid to 1.0005 ask: a 15 bps observed range.
        let _ = aggregator.on_market_event(
            make_event("only", &symbol, dec!(0.9990), dec!(0.9991), dec!(10_000)),
            &taker,
            &HashMap::new(),
            &scoring,
        );
        let opportunity = aggregator
            .on_market_event(
                make_event("only", &symbol, dec!(1.0004), dec!(1.0005), dec!(10_000)),
                &taker,
                &HashMap::new(),
                &scoring,
            )
            .expect("the grid should arm on a pair inside its band");
        let ExecutionPlan::StablecoinRepeg {
            observed_range_bps, ..
        } = opportunity.plan
        else {
            panic!("expected a grid plan");
        };
        // (1.0005 - 0.9990) / 1.0005 = ~14.99 bps.
        assert!(
            observed_range_bps > dec!(14) && observed_range_bps < dec!(16),
            "expected the observed 15 bps range, got {observed_range_bps}"
        );
    }

    /// A pair that has not moved at all must report zero rather than a number
    /// that flatters it - a fresh bot has observed one tick, and one tick is a
    /// spread, not a range.
    #[test]
    fn a_pair_that_has_not_moved_reports_no_range() {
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

        let opportunity = aggregator
            .on_market_event(
                make_event("only", &symbol, dec!(0.9999), dec!(1.0000), dec!(10_000)),
                &taker,
                &HashMap::new(),
                &scoring,
            )
            .expect("the grid should still arm on its first tick");
        let ExecutionPlan::StablecoinRepeg {
            observed_range_bps, ..
        } = opportunity.plan
        else {
            panic!("expected a grid plan");
        };
        // One tick of spread, not a travelled range: ~1 bp, and nothing like the
        // tens of bps a grid exit needs.
        assert!(
            observed_range_bps < dec!(2),
            "a single observation must not read as a range: {observed_range_bps}"
        );
    }

    /// The panel's exit price has to be the level the strategy is aiming at.
    /// Once the entry reference moved off the peg, a hard-coded 1.0000 described
    /// a trade the grid no longer takes and made every rejected row look like
    /// free money to par.
    #[test]
    fn a_grid_near_miss_reports_the_range_it_measured_not_the_peg() {
        let symbol = Symbol::new("USDF/USDT");
        let venue = ExchangeId::new("only");
        let mut scoring = outlier_scoring();
        scoring.require_breakeven_edge = false;
        let taker = HashMap::from([(venue.clone(), 0)]);
        let mut aggregator = delayed_test_aggregator(
            &symbol,
            DelayedExitConfig {
                // Force a measured rejection: nothing may retrace this far.
                max_entry_discount_bps: dec!(1),
                ..grid_only_config()
            },
        )
        .with_maker_config(
            crate::config::ExecutionStyle::Taker,
            HashMap::from([(venue.clone(), 0)]),
        );

        // Establish a high, then drop well under it so the retracement trips.
        let _ = aggregator.on_market_event(
            make_event("only", &symbol, dec!(1.0004), dec!(1.0005), dec!(10_000)),
            &taker,
            &HashMap::new(),
            &scoring,
        );
        let _ = aggregator.take_near_miss();
        let _ = aggregator.on_market_event(
            make_event("only", &symbol, dec!(0.9970), dec!(0.9971), dec!(10_000)),
            &taker,
            &HashMap::new(),
            &scoring,
        );

        let miss = aggregator
            .take_near_miss()
            .expect("a retracement past the band must be reported");
        assert_eq!(
            miss.sell_price,
            dec!(1.0005),
            "the exit shown must be the observed high the grid measured against"
        );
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
        assert!(matches!(
            opportunity.plan,
            ExecutionPlan::StablecoinRepeg { .. }
        ));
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
        assert_eq!(
            miss.gross_spread_bps, 0,
            "no pair existed, so nothing was measured"
        );
    }

    #[test]
    fn delayed_entry_respects_learned_route_gate() {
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
                stablecoin_range_window_secs: 21_600,
                stablecoin_require_observed_range: true,
                min_entry_discount_bps: dec!(30),
                max_entry_discount_bps: dec!(100),
                persistence_ticks: 1,
                max_local_spread_bps: dec!(20),
                stablecoin_max_local_spread_bps: dec!(20),
            },
        );
        let mut scoring = outlier_scoring();
        scoring.require_breakeven_edge = false;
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
        assert!(
            aggregator
                .on_market_event(
                    make_event("cheap", &symbol, dec!(99.49), dec!(99.50), dec!(10)),
                    &fees,
                    &stats,
                    &scoring,
                )
                .is_none()
        );
    }

    fn three_venue_aggregator(symbol: &Symbol) -> Aggregator {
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
        aggregator
    }

    /// Aggregator whose trade-freshness window is short enough that a brief
    /// sleep ages every quote out of it, leaving the fallback consensus as the
    /// only judge - the thin-alt situation, reproduced deterministically.
    fn thin_pair_aggregator(symbol: &Symbol) -> Aggregator {
        let mut aggregator = Aggregator::new(vec![SymbolConfig {
            symbol: symbol.clone(),
            min_edge_bps: dec!(5),
            max_quote_age: Duration::from_millis(200),
            price_scale: 3,
            // EGLD trades near $4, so a 1-unit trade is a $4 notional and the
            // sizing floor refuses it before any gate is consulted.
            trade_size: dec!(25),
            slippage_tolerance_bps: dec!(0),
            trade_notional_usd: None,
            quantity_scale: 4,
        }]);
        aggregator.cooldown = Duration::ZERO;
        aggregator
    }

    #[test]
    fn persistent_offset_venue_is_excluded_when_only_two_venues_are_fresh() {
        // The EGLD/USDT case from a live paper run: MEXC quoted ~313 bps under
        // eight other venues for minutes (suspended withdrawals, not edge) and
        // the bot booked eight "profitable" trades against it. The tight gate
        // never saw it - three venues rarely tick inside the same 500 ms on a
        // thin alt, so it had no consensus and disabled itself.
        let symbol = Symbol::new("EGLD/USDT");
        let mut aggregator = thin_pair_aggregator(&symbol);
        let scoring = outlier_scoring();
        let mut fees = HashMap::new();
        for venue in ["bybit", "gate", "whitebit", "mexc"] {
            fees.insert(ExchangeId::new(venue), 10);
        }

        for venue in ["bybit", "gate", "whitebit"] {
            aggregator.on_market_event(
                make_event(venue, &symbol, dec!(4.335), dec!(4.340), dec!(1000)),
                &fees,
                &HashMap::new(),
                &scoring,
            );
        }

        // Age those three out of the trade-freshness window (but not out of the
        // fallback window), so only the two venues that tick next are fresh.
        std::thread::sleep(Duration::from_millis(250));

        assert!(
            aggregator
                .on_market_event(
                    make_event("mexc", &symbol, dec!(4.200), dec!(4.208), dec!(1000)),
                    &fees,
                    &HashMap::new(),
                    &scoring,
                )
                .is_none(),
            "a venue 313 bps under the pack must not anchor an edge, even with \
             no consensus inside the freshness window"
        );

        assert!(
            aggregator
                .on_market_event(
                    make_event("bybit", &symbol, dec!(4.335), dec!(4.340), dec!(1000)),
                    &fees,
                    &HashMap::new(),
                    &scoring,
                )
                .is_none(),
            "nor may an honest venue pair against that venue's cheap ask"
        );
    }

    #[test]
    fn real_dislocation_still_trades_when_only_two_venues_are_fresh() {
        // Guard against over-suppression: the fallback gate is deliberately
        // loose (150 bps), so a genuine ~60 bps dislocation - too wide for the
        // tight gate, nowhere near bad data - must still trade.
        let symbol = Symbol::new("EGLD/USDT");
        let mut aggregator = thin_pair_aggregator(&symbol);
        let scoring = outlier_scoring();
        let mut fees = HashMap::new();
        for venue in ["bybit", "gate", "whitebit", "mexc"] {
            fees.insert(ExchangeId::new(venue), 5);
        }

        for venue in ["bybit", "gate", "whitebit"] {
            aggregator.on_market_event(
                make_event(venue, &symbol, dec!(4.335), dec!(4.340), dec!(1000)),
                &fees,
                &HashMap::new(),
                &scoring,
            );
        }
        std::thread::sleep(Duration::from_millis(250));

        aggregator.on_market_event(
            make_event("mexc", &symbol, dec!(4.300), dec!(4.305), dec!(1000)),
            &fees,
            &HashMap::new(),
            &scoring,
        );
        let opportunity = aggregator.on_market_event(
            make_event("bybit", &symbol, dec!(4.335), dec!(4.340), dec!(1000)),
            &fees,
            &HashMap::new(),
            &scoring,
        );
        assert!(
            opportunity.is_some(),
            "a ~60 bps cross-venue dislocation must still trade under the \
             fallback gate"
        );
    }

    #[test]
    fn outlier_venue_is_excluded_from_taker_edges() {
        // Two honest venues agree at ~100; a third (coinex) sits ~5% high - the
        // persistent-offset bad feed that manufactured the phantom fills. With a
        // 3-venue consensus, coinex is an outlier and must never anchor an edge.
        let symbol = Symbol::new("AXS/USDT");
        let mut aggregator = three_venue_aggregator(&symbol);
        let scoring = outlier_scoring();
        let mut fees = HashMap::new();
        for v in ["sushi", "pancake", "coinex"] {
            fees.insert(ExchangeId::new(v), 10);
        }

        aggregator.on_market_event(
            make_event("sushi", &symbol, dec!(100.00), dec!(100.02), dec!(10)),
            &fees,
            &HashMap::new(),
            &scoring,
        );
        aggregator.on_market_event(
            make_event("pancake", &symbol, dec!(100.00), dec!(100.02), dec!(10)),
            &fees,
            &HashMap::new(),
            &scoring,
        );
        // The outlier's own update must not anchor a phantom edge.
        assert!(
            aggregator
                .on_market_event(
                    make_event("coinex", &symbol, dec!(105.00), dec!(105.02), dec!(10)),
                    &fees,
                    &HashMap::new(),
                    &scoring,
                )
                .is_none(),
            "an outlier venue's own update must not produce an opportunity"
        );
        // An honest venue re-ticks: the highest cross-venue bid is coinex's 105,
        // but it's excluded as an outlier, leaving no real gap -> no trade.
        // Without the gate this would fire a ~500 bps phantom (100.02 vs 105.00).
        assert!(
            aggregator
                .on_market_event(
                    make_event("sushi", &symbol, dec!(100.00), dec!(100.02), dec!(10)),
                    &fees,
                    &HashMap::new(),
                    &scoring,
                )
                .is_none(),
            "a phantom edge against the outlier's bid must be suppressed"
        );
    }

    #[test]
    fn real_sub_threshold_edge_still_trades_with_three_venues() {
        // Guard against over-suppression: a genuine ~18 bps dislocation (well
        // inside the 30 bps outlier band) must still trade even with the gate on.
        let symbol = Symbol::new("AXS/USDT");
        let mut aggregator = three_venue_aggregator(&symbol);
        let scoring = outlier_scoring();
        let mut fees = HashMap::new();
        for v in ["sushi", "pancake", "okx"] {
            fees.insert(ExchangeId::new(v), 5);
        }

        // sushi has the cheapest ask; okx agrees; both anchor the consensus.
        aggregator.on_market_event(
            make_event("sushi", &symbol, dec!(100.00), dec!(100.02), dec!(10)),
            &fees,
            &HashMap::new(),
            &scoring,
        );
        aggregator.on_market_event(
            make_event("okx", &symbol, dec!(100.00), dec!(100.03), dec!(10)),
            &fees,
            &HashMap::new(),
            &scoring,
        );
        // pancake ticks up ~20 bps - a real edge, not an outlier (< 30 bps off
        // the 100.01 consensus mid).
        let opp = aggregator
            .on_market_event(
                make_event("pancake", &symbol, dec!(100.20), dec!(100.22), dec!(10)),
                &fees,
                &HashMap::new(),
                &scoring,
            )
            .expect("a genuine sub-threshold edge must still trade");
        assert_eq!(opp.sell_exchange, ExchangeId::new("pancake"));
        assert_eq!(opp.buy_exchange, ExchangeId::new("sushi"));
        assert!(opp.net_edge_bps >= dec!(5));
    }

    #[test]
    fn coarse_price_scale_is_auto_raised_for_low_priced_symbol() {
        // A profile ships price_scale 2 but the symbol is a ~$0.49 alt. The engine must
        // raise the effective scale toward the family ceiling from the live price, so
        // the executor's limit rounding isn't stuck at whole-cent resolution.
        let symbol = Symbol::new("WLD/USDT");
        let mut aggregator = Aggregator::new(vec![SymbolConfig {
            symbol: symbol.clone(),
            min_edge_bps: dec!(5),
            max_quote_age: Duration::from_secs(1),
            price_scale: 2,
            trade_size: dec!(0),
            slippage_tolerance_bps: dec!(0),
            trade_notional_usd: Some(dec!(50)),
            quantity_scale: 2,
        }]);
        aggregator.cooldown = Duration::ZERO;
        let scoring = ScoringConfig {
            min_success_rate: dec!(0.3),
            min_expected_edge_bps: dec!(1),
            miss_penalty_bps: dec!(5),
            warmup_attempts: 3,
            require_breakeven_edge: false,
            min_fill_rate: dec!(0.10),
            skip_penalty_bps: Decimal::ZERO,
            stats_half_life_secs: 1800,
        };
        let fees = HashMap::new(); // 0 fees -> the wide gap clears easily

        // Cheap ask on "a", rich bid on "b" -> a real crossing edge.
        assert!(
            aggregator
                .on_market_event(
                    make_event("a", &symbol, dec!(0.4899), dec!(0.4900), dec!(1000)),
                    &fees,
                    &HashMap::new(),
                    &scoring,
                )
                .is_none()
        );
        let opportunity = aggregator
            .on_market_event(
                make_event("b", &symbol, dec!(0.4950), dec!(0.4951), dec!(1000)),
                &fees,
                &HashMap::new(),
                &scoring,
            )
            .expect("a ~100 bps gap should trade");

        assert_eq!(opportunity.buy_exchange, ExchangeId::new("a"));
        // Raised from the profile's 2 up to the unknown-pair family cap of 4.
        assert_eq!(opportunity.price_scale, 4);
    }

    #[test]
    fn near_miss_gross_spread_is_price_based_not_tick_quantized() {
        // Regression: a sub-dollar asset at a coarse price_scale used to report a garbage
        // gross spread because the diagnostic subtracted integer tick counts. At scale 2
        // a real ~-10 bps gap blew up to -1000 bps.
        let symbol = Symbol::new("JUP/USDT");
        let mut aggregator = Aggregator::new(vec![SymbolConfig {
            symbol: symbol.clone(),
            min_edge_bps: dec!(12),
            max_quote_age: Duration::from_secs(1),
            price_scale: 2,
            trade_size: dec!(0),
            slippage_tolerance_bps: dec!(5),
            trade_notional_usd: Some(dec!(100)),
            quantity_scale: 2,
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
        fees.insert(ExchangeId::new("a"), 8);
        fees.insert(ExchangeId::new("b"), 8);

        // Two non-crossing venues with the same ~$0.095 book -> no trade, so the
        // near-miss diagnostic fires. Need both venues present before the pair
        // scan has anything to compare.
        assert!(
            aggregator
                .on_market_event(
                    make_event("a", &symbol, dec!(0.0949), dec!(0.0950), dec!(1000)),
                    &fees,
                    &HashMap::new(),
                    &scoring,
                )
                .is_none()
        );
        assert!(
            aggregator
                .on_market_event(
                    make_event("b", &symbol, dec!(0.0949), dec!(0.0950), dec!(1000)),
                    &fees,
                    &HashMap::new(),
                    &scoring,
                )
                .is_none()
        );

        let miss = aggregator
            .take_near_miss()
            .expect("a non-crossing pair should record a near-miss");
        // Price-based gap is ~ -10.5 bps. The old tick path produced -1000.
        assert!(
            miss.gross_spread_bps > -50 && miss.gross_spread_bps < 0,
            "gross spread should reflect the real ~-10 bps gap, got {}",
            miss.gross_spread_bps
        );
    }

    #[test]
    fn priced_near_misses_require_a_changed_row() {
        let symbol = Symbol::new("BTC/USDT");
        // `gross` is what a price move shows up as: every figure the panel
        // prints is a whole number of basis points.
        let miss = |sell_price, gross| {
            NearMiss::classified(
                symbol.clone(),
                ExecutionStyle::Taker,
                ExchangeId::new("buy"),
                ExchangeId::new("sell"),
                dec!(100),
                sell_price,
                gross,
                1,
                1,
                -1,
                5,
                0,
                0,
            )
        };
        let mut last_record = HashMap::new();
        let mut last_rows = HashMap::new();
        let mut pending = None;
        let now = Instant::now();

        capture_priced_near_miss(
            &mut last_record,
            &mut last_rows,
            &mut pending,
            miss(dec!(100.01), 1),
            now - NEARMISS_RECORD_EVERY,
        );
        assert!(pending.take().is_some(), "the first diagnostic is retained");

        capture_priced_near_miss(
            &mut last_record,
            &mut last_rows,
            &mut pending,
            miss(dec!(100.01), 1),
            now,
        );
        assert!(
            pending.is_none(),
            "an unchanged book must not add a duplicate row"
        );

        // The touch moved, but by less than the basis point the row is
        // rendered in - the operator would see the identical row again. This
        // is the parked-stablecoin case: real drift, nothing new to read.
        capture_priced_near_miss(
            &mut last_record,
            &mut last_rows,
            &mut pending,
            miss(dec!(100.0100001), 1),
            now,
        );
        assert!(
            pending.is_none(),
            "a sub-basis-point drift renders the same row and must not repost it"
        );

        capture_priced_near_miss(
            &mut last_record,
            &mut last_rows,
            &mut pending,
            miss(dec!(100.02), 2),
            now,
        );
        assert!(
            pending.is_some(),
            "a full basis point of movement should be visible"
        );
    }

    #[test]
    fn a_new_blocking_reason_reposts_even_at_an_unchanged_price() {
        // The panel answers "why isn't this trading". When the answer changes,
        // the row is new information regardless of what the price did.
        let symbol = Symbol::new("USDC/USDT");
        let miss = |net_edge_bps| {
            NearMiss::classified(
                symbol.clone(),
                ExecutionStyle::Taker,
                ExchangeId::new("mexc"),
                ExchangeId::new("mexc"),
                dec!(0.9996),
                Decimal::ONE,
                4,
                0,
                0,
                net_edge_bps,
                5,
                0,
                0,
            )
        };
        let mut last_record = HashMap::new();
        let mut last_rows = HashMap::new();
        let mut pending = None;
        let now = Instant::now();

        capture_priced_near_miss(
            &mut last_record,
            &mut last_rows,
            &mut pending,
            miss(4),
            now - NEARMISS_RECORD_EVERY,
        );
        let first = pending.take().expect("first row is retained");
        assert_eq!(first.reason, "spread too thin to cover fees + min edge");

        capture_priced_near_miss(&mut last_record, &mut last_rows, &mut pending, miss(6), now);
        let second = pending
            .take()
            .expect("a new blocking gate is new information");
        assert_eq!(
            second.reason,
            "edge cleared - blocked by size/liquidity or scoring"
        );
    }

    /// Deduping on content alone made an idle bot indistinguishable from a dead
    /// one: a parked grid posted a single row and then nothing for days, which
    /// reads as an outage rather than as "still evaluating, still declining".
    #[test]
    fn an_unchanged_row_still_reposts_on_the_heartbeat() {
        let symbol = Symbol::new("USDC/USDT");
        let miss = || {
            NearMiss::classified(
                symbol.clone(),
                ExecutionStyle::Taker,
                ExchangeId::new("mexc"),
                ExchangeId::new("mexc"),
                dec!(0.9996),
                Decimal::ONE,
                4,
                0,
                0,
                4,
                5,
                0,
                0,
            )
        };
        let mut last_record = HashMap::new();
        let mut last_rows = HashMap::new();
        let mut pending = None;
        let now = Instant::now();

        capture_priced_near_miss(
            &mut last_record,
            &mut last_rows,
            &mut pending,
            miss(),
            now - NEARMISS_REPOST_AFTER,
        );
        assert!(pending.take().is_some(), "the first row is retained");

        // Still inside the quiet period: the panel stays quiet.
        capture_priced_near_miss(
            &mut last_record,
            &mut last_rows,
            &mut pending,
            miss(),
            now - NEARMISS_REPOST_AFTER + NEARMISS_RECORD_EVERY,
        );
        assert!(
            pending.is_none(),
            "an unchanged row must stay suppressed inside the quiet period"
        );

        capture_priced_near_miss(&mut last_record, &mut last_rows, &mut pending, miss(), now);
        assert!(
            pending.is_some(),
            "silence must be bounded: an unchanged row reposts once the heartbeat is due"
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

        // The rich sell leg completes the cross - first fire is allowed.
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
        // guard - otherwise the concurrent-dispatch guard, not the move gate,
        // would be what suppresses the next fire.
        aggregator.on_execution_feedback(&skip_feedback(&symbol, "sushi", "pancake"));

        // The sell leg's price genuinely moves - a new edge - so firing resumes.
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

        // A sub-REFIRE_MIN_MOVE_BPS jitter on the sell leg: 3525 -> 3525.5 is ~1.4 bps,
        // under the 2 bps bar. The old tick-equality gate let this re-fire the same
        // phantom edge.
        assert!(
            aggregator
                .on_market_event(
                    make_event("pancake", &symbol, dec!(3525.5), dec!(3527.5), dec!(5)),
                    &fees,
                    &HashMap::new(),
                    &scoring,
                )
                .is_none(),
            "a sub-threshold jitter must not re-fire (this is the bug #2 fixes)"
        );
    }

    /// Shared scoring for the re-fire/dwell tests below.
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

    /// A sub-dollar alt (WLD-class): price_scale 4 -> tick 0.0001 ~ 2.4 bps at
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

    /// Execution feedback for a filled trade on the given path - what app.rs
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

    #[test]
    fn single_tick_jitter_on_low_priced_symbol_does_not_refire() {
        // On a $0.42 symbol with a 0.0001 tick one tick is ~2.4 bps, above the 2 bps
        // floor, so the bps-only gate let single-tick flicker re-arm the path every
        // cooldown. The tick floor catches what the bps floor structurally cannot.
        let symbol = Symbol::new("WLD/USDT");
        let mut aggregator = low_priced_aggregator(&symbol);
        let scoring = refire_scoring();
        let mut fees = HashMap::new();
        fees.insert(ExchangeId::new("sushi"), 10);
        fees.insert(ExchangeId::new("pancake"), 10);

        // Seed the cheap buy leg, then complete the cross - first fire allowed.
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

        // Sell bid flickers up ONE tick (0.4240 -> 0.4241 ~ +2.4 bps). That
        // clears the bps floor alone - the exact hole that re-armed the gate
        // on sub-dollar alts - but is under the 2-tick floor: suppress.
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
        // guard so the move gate - not the concurrent-dispatch guard - governs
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

    /// Execution feedback for a path whose attempt filled nothing (an IOC /
    /// maker miss). Clears the in-flight guard but arms no post-fill dwell.
    fn skip_feedback(symbol: &Symbol, buy: &str, sell: &str) -> ExecutionFeedback {
        let mut fb = fill_feedback(symbol, buy, sell, dec!(1), dec!(1));
        fb.status = ExecutionStatus::Skipped;
        fb
    }

    #[test]
    fn in_flight_path_does_not_re_emit_until_feedback_returns() {
        // The burst pattern: a path is dispatched to the async executor, then a second
        // tick arrives with a genuine move before feedback returns. Without the in-flight
        // guard the same path runs twice concurrently and the post-fill dwell can't yet
        // help.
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

        // No feedback yet - the first execution is still outstanding. A second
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

        // The trade fills - app.rs feeds the result back, arming the dwell.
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
        // The oscillation farm: the book flickers A -> B -> A, and each transition clears
        // the move-since-last-FIRE gate. The post-fill gate anchors on the fill's touch
        // instead, so returning to prices we already traded is not a new opportunity.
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
        // as filled - say this one IOC-missed).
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
        // move-since-last-fire gate alone would allow this (B -> A is a real
        // move), but we already own the liquidity at A - suppress.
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
        // Books overlap (no cross, zero taker edge) but the bids diverge by ~6 bps. With
        // a 0 maker fee and 5 bps taker hedge that still clears, so maker mode must
        // surface a maker-buy on the lower-bid venue.
        let symbol = stable_symbol();
        let mut aggregator = maker_aggregator();
        let scoring = permissive_scoring();
        let mut taker_fees = HashMap::new();
        taker_fees.insert(ExchangeId::new("binance"), 5);
        taker_fees.insert(ExchangeId::new("mexc"), 5);

        // Bids diverge 10 bps (binance 1.00000 vs mexc 1.00100) but the asks
        // are set wide enough that no taker buy/sell pair crosses - so this is
        // a maker-only edge. Net ~ 10 gross - 0 maker - 5 taker = 5 bps.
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
        // ~6 bps gross - 0 maker - 5 taker ~ 1 bp net; must be > 0 and >= min_edge.
        assert!(opp.net_edge_bps >= dec!(2));
    }

    #[test]
    fn a_pool_can_hedge_a_resting_order() {
        // Same books as `maker_mode_finds_edge_a_taker_pair_cannot`, with mexc
        // - the venue that test *hedges into* - marked as an AMM.
        //
        // Nothing may change. Swapping against a pool is a taker action, which
        // is exactly what a hedge is, so the plan still stands: rest the buy on
        // binance's order book, hedge by selling into the pool. This is the
        // half of the guard that is easy to get wrong in the other direction -
        // banning pools outright would delete the DEX/CEX strategy entirely.
        let symbol = stable_symbol();
        let mut aggregator =
            maker_aggregator().with_amm_venues(std::iter::once(ExchangeId::new("mexc")).collect());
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
        let opp = aggregator
            .on_market_event(
                make_event("mexc", &symbol, dec!(1.00100), dec!(1.00200), dec!(100000)),
                &taker_fees,
                &HashMap::new(),
                &scoring,
            )
            .expect("a pool is a fine hedge - only the resting side may not be one");

        match opp.plan {
            crate::domain::ExecutionPlan::MakerThenHedge { maker_leg, .. } => {
                assert_eq!(maker_leg, crate::domain::Side::Buy);
                assert_eq!(
                    opp.buy_exchange,
                    ExchangeId::new("binance"),
                    "the order book rests the buy"
                );
                assert_eq!(
                    opp.sell_exchange,
                    ExchangeId::new("mexc"),
                    "the pool is sold into - a swap, which is what a hedge is"
                );
            }
            other => panic!("expected MakerThenHedge plan, got {other:?}"),
        }
    }

    #[test]
    fn the_only_plan_that_rests_on_a_pool_is_no_plan() {
        // The same books again, but now binance - the venue the plan wants to
        // *rest* on - is the AMM.
        //
        // These books support exactly one profitable direction: rest the buy on
        // the lower bid and hedge-sell across. The reverse leaves 5 bps gross
        // against a 5 bps taker hedge, which does not clear. So once the
        // profitable direction is unavailable the honest answer is no plan, and
        // the aggregator has to give it rather than resting on the pool anyway.
        //
        // Unguarded it does rest there, and the swap that follows fills
        // instantly at the pool price while being booked at binance's 0 bps
        // maker rate - inventing the very fee saving that cleared the gate.
        let symbol = stable_symbol();
        let mut aggregator = maker_aggregator()
            .with_amm_venues(std::iter::once(ExchangeId::new("binance")).collect());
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
            "the only direction that clears would have rested on a pool"
        );
    }

    #[test]
    fn two_pools_produce_no_maker_plan_at_all() {
        // With both venues AMMs there is nowhere to rest, so the maker path
        // must decline rather than pick the least-bad pool. A DEX/DEX pair is
        // a taker trade or it is nothing.
        let symbol = stable_symbol();
        let mut aggregator = maker_aggregator().with_amm_venues(
            [ExchangeId::new("binance"), ExchangeId::new("mexc")]
                .into_iter()
                .collect(),
        );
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
            "neither venue can hold a resting order, so there is no maker plan to make"
        );
    }

    /// The venue kinds themselves, so adding an exchange variant that happens
    /// to be a pool cannot silently inherit the order-book default.
    #[test]
    fn pool_venue_kinds_are_recognised_as_amms() {
        use crate::exchanges::traits::ExchangeType;
        for pool in [
            ExchangeType::OnChain,
            ExchangeType::PancakeSwap,
            ExchangeType::SushiSwap,
        ] {
            assert!(pool.is_amm(), "{pool:?} is a pool, not an order book");
        }
        for book in [
            ExchangeType::MEXC,
            ExchangeType::BinanceSpot,
            ExchangeType::OKX,
            ExchangeType::Bybit,
            ExchangeType::Kraken,
        ] {
            assert!(!book.is_amm(), "{book:?} has a resting order book");
        }
    }

    /// The measurement that forced this: sampled every two seconds, Base's
    /// USDC/USDT 0.01% pool held a single price for two full minutes, and every
    /// unchanged run on Avalanche's ran past three seconds as well. The
    /// price-frozen bar tops out at three seconds, so applying it to on-chain
    /// legs does not filter them - it deletes them, and every DEX preset in the
    /// dashboard becomes a bot that watches and never trades.
    #[test]
    fn a_pool_that_nobody_swapped_is_not_a_stale_feed() {
        let symbol = stable_symbol();
        let long_ago = Instant::now() - Duration::from_secs(120);
        let level = |is_amm: bool| super::QuoteLevel {
            quote: Quote {
                exchange: ExchangeId::new("pool"),
                symbol: symbol.clone(),
                best_bid: dec!(1.00080),
                best_ask: dec!(1.00100),
                bid_size: dec!(100000),
                ask_size: dec!(100000),
                observed_at: Instant::now(),
            },
            bid_ticks: 100080,
            ask_ticks: 100100,
            // Two minutes without a print - far past any frozen bar.
            price_changed_at: long_ago,
            vol_bps_per_sec: Decimal::ZERO,
            is_derivative: false,
            is_amm,
            range: super::RangeRing::seeded(dec!(1.00100), dec!(1.00080), long_ago),
        };
        let window = Duration::from_millis(2500);

        assert_eq!(
            super::leg_untradeable_reason(&level(true), &symbol, window),
            None,
            "a pool nobody has swapped is quoting the current price, not a dead one"
        );
        assert_eq!(
            super::leg_untradeable_reason(&level(false), &symbol, window),
            Some("price frozen (stale/thin feed)"),
            "an order-book venue frozen for two minutes is still a dead feed - the \
             exemption must not leak to the CEX legs it was written to catch"
        );
    }

    #[test]
    fn maker_improve_ticks_posts_inside_the_touch() {
        // Same diverging-bid setup with a 1-tick queue-priority improvement. The maker-buy
        // must rest one tick above binance's best bid while staying below the ask, and
        // the edge must still clear afterwards.
        use crate::config::ExecutionStyle;
        let symbol = stable_symbol();
        let mut maker_fees = HashMap::new();
        maker_fees.insert(ExchangeId::new("binance"), 0);
        maker_fees.insert(ExchangeId::new("mexc"), 0);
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
        .with_maker_config(ExecutionStyle::Maker, maker_fees)
        .with_maker_improve_ticks(1);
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
        let opp = aggregator
            .on_market_event(
                make_event("mexc", &symbol, dec!(1.00100), dec!(1.00200), dec!(100000)),
                &taker_fees,
                &HashMap::new(),
                &scoring,
            )
            .expect("maker opportunity expected with improvement applied");

        match opp.plan {
            crate::domain::ExecutionPlan::MakerThenHedge {
                maker_leg,
                maker_price,
            } => {
                assert_eq!(maker_leg, crate::domain::Side::Buy);
                // One tick (1e-5) inside the 1.00000 touch.
                assert_eq!(maker_price, dec!(1.00001));
                assert_eq!(opp.buy_price, dec!(1.00001));
            }
            other => panic!("expected MakerThenHedge plan, got {other:?}"),
        }
        // Improvement ate ~0.1 bp; the edge must still clear the gate.
        assert!(opp.net_edge_bps >= dec!(2));
    }

    #[test]
    fn maker_mode_skips_when_fees_swamp_the_bid_divergence() {
        // Same 6 bps bid divergence but a 5 bps maker fee + 5 bps taker hedge
        // (10 bps round trip) swamps it -> no opportunity.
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
        // Reproduces the garbage-feed bug: one venue quotes a stablecoin wildly off peg.
        // Without the guard this is a gigantic phantom edge; with it the leg is excluded.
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

    /// Build a two-venue aggregator for the gas tests below.
    fn gas_test_aggregator(
        symbol: &Symbol,
        trade_size: Decimal,
        trade_notional_usd: Option<Decimal>,
    ) -> Aggregator {
        let mut aggregator = Aggregator::new(vec![SymbolConfig {
            symbol: symbol.clone(),
            min_edge_bps: dec!(1),
            max_quote_age: Duration::from_secs(1),
            price_scale: 2,
            trade_size,
            slippage_tolerance_bps: dec!(0),
            trade_notional_usd,
            quantity_scale: 4,
        }]);
        aggregator.cooldown = Duration::ZERO;
        aggregator
    }

    #[test]
    fn sub_bp_gas_is_charged_rather_than_rounded_away() {
        // The regression this locks down: gas used to be rounded to whole bps
        // *on its own*, so an L2 swap - the only place DEX arbitrage is
        // actually viable - was charged nothing at all. Arbitrum's ~$0.03 swap
        // over a $1,000 notional is 0.3 bps, and 0.3 rounds to 0.
        //
        // Numbers chosen so the two behaviours genuinely disagree. The gap is
        // exactly 2 bps against a 2 bps floor, and each leg's gas is 0.3 bps:
        //   old: each leg rounds to 0  -> net 2 -> clears the floor, trades.
        //   new: exact 0.6 subtracted  -> net 1.4 -> floors to 1, rejected.
        let symbol = Symbol::new("AAA/USDT");
        let scoring = permissive_scoring();
        let mut fees = HashMap::new();
        fees.insert(ExchangeId::new("cex"), 0);
        fees.insert(ExchangeId::new("dex"), 0);

        // $0.015 over a $500 notional = 0.3 bps per leg.
        let mut gas = HashMap::new();
        gas.insert(ExchangeId::new("cex"), dec!(0.015));
        gas.insert(ExchangeId::new("dex"), dec!(0.015));

        let build = |gas: HashMap<ExchangeId, Decimal>| {
            let mut aggregator = Aggregator::new(vec![SymbolConfig {
                symbol: symbol.clone(),
                min_edge_bps: dec!(2),
                max_quote_age: Duration::from_secs(1),
                price_scale: 2,
                trade_size: dec!(5),
                slippage_tolerance_bps: dec!(0),
                trade_notional_usd: Some(dec!(500)),
                quantity_scale: 4,
            }]);
            aggregator.cooldown = Duration::ZERO;
            aggregator.with_gas_costs(Arc::new(crate::gas_oracle::GasCosts::new(gas)))
        };
        let feed = |aggregator: &mut Aggregator| {
            aggregator.on_market_event(
                make_event("cex", &symbol, dec!(99.98), dec!(100.00), dec!(100)),
                &fees,
                &HashMap::new(),
                &scoring,
            );
            aggregator.on_market_event(
                make_event("dex", &symbol, dec!(100.02), dec!(100.04), dec!(100)),
                &fees,
                &HashMap::new(),
                &scoring,
            )
        };

        // Control: the same 2 bps gap with no gas at all is a real opportunity,
        // so the rejection below is attributable to gas and not to the setup.
        let mut without_gas = build(HashMap::new());
        assert!(
            feed(&mut without_gas).is_some(),
            "a 2 bps gap against a 2 bps floor should trade when nothing is charged"
        );

        let mut with_gas = build(gas);
        assert!(
            feed(&mut with_gas).is_none(),
            "two 0.3 bps gas charges must add up and block the same gap"
        );
    }

    #[test]
    fn gas_is_charged_even_when_the_profile_sets_no_usd_notional() {
        // The DEX↔DEX profile sizes in base units and set no notional, so the
        // fixed gas cost had nothing to amortize over and was charged as zero -
        // the profile modeled gas and then never applied it. With no notional
        // configured the basis falls back to `trade_size x price`.
        //
        // 1 base unit at ~$100 = a $100 notional; $1 of gas on the DEX leg is
        // 100 bps, which must bury a 10 bps gap.
        let symbol = Symbol::new("AAA/USDT");
        let scoring = permissive_scoring();
        let mut fees = HashMap::new();
        fees.insert(ExchangeId::new("cex"), 0);
        fees.insert(ExchangeId::new("dex"), 0);

        let mut gas = HashMap::new();
        gas.insert(ExchangeId::new("dex"), dec!(1));

        let mut aggregator = gas_test_aggregator(&symbol, dec!(1), None)
            .with_gas_costs(Arc::new(crate::gas_oracle::GasCosts::new(gas)));
        aggregator.on_market_event(
            make_event("cex", &symbol, dec!(99.90), dec!(100.00), dec!(100)),
            &fees,
            &HashMap::new(),
            &scoring,
        );
        let opp = aggregator.on_market_event(
            make_event("dex", &symbol, dec!(100.10), dec!(100.20), dec!(100)),
            &fees,
            &HashMap::new(),
            &scoring,
        );
        assert!(
            opp.is_none(),
            "gas must be charged against trade_size x price when no notional is set"
        );
    }

    #[test]
    fn detected_opportunities_carry_their_gas_cost_for_pnl() {
        // The executor subtracts this from realized edge, so it has to survive
        // detection. A gas-free opportunity that reports zero here would book
        // the swap's cost as profit.
        let symbol = Symbol::new("AAA/USDT");
        let scoring = permissive_scoring();
        let mut fees = HashMap::new();
        fees.insert(ExchangeId::new("cex"), 0);
        fees.insert(ExchangeId::new("dex"), 0);

        let mut gas = HashMap::new();
        // $0.50 over a $1,000 notional = 5 bps, against a 50 bps gap.
        gas.insert(ExchangeId::new("dex"), dec!(0.50));

        let mut aggregator = gas_test_aggregator(&symbol, dec!(10), Some(dec!(1000)))
            .with_gas_costs(Arc::new(crate::gas_oracle::GasCosts::new(gas)));
        aggregator.on_market_event(
            make_event("cex", &symbol, dec!(99.98), dec!(100.00), dec!(1000)),
            &fees,
            &HashMap::new(),
            &scoring,
        );
        let opp = aggregator
            .on_market_event(
                make_event("dex", &symbol, dec!(100.50), dec!(100.52), dec!(1000)),
                &fees,
                &HashMap::new(),
                &scoring,
            )
            .expect("a 50 bps gap clears 5 bps of gas");

        assert_eq!(opp.gas_cost_bps, dec!(5), "one on-chain leg at 5 bps");
    }

    #[test]
    fn pure_cex_opportunities_carry_no_gas() {
        let symbol = Symbol::new("AAA/USDT");
        let scoring = permissive_scoring();
        let mut fees = HashMap::new();
        fees.insert(ExchangeId::new("cex"), 0);
        fees.insert(ExchangeId::new("dex"), 0);

        let mut aggregator = gas_test_aggregator(&symbol, dec!(10), Some(dec!(1000)));
        aggregator.on_market_event(
            make_event("cex", &symbol, dec!(99.98), dec!(100.00), dec!(1000)),
            &fees,
            &HashMap::new(),
            &scoring,
        );
        let opp = aggregator
            .on_market_event(
                make_event("dex", &symbol, dec!(100.50), dec!(100.52), dec!(1000)),
                &fees,
                &HashMap::new(),
                &scoring,
            )
            .expect("a 50 bps gap is an opportunity");

        assert_eq!(opp.gas_cost_bps, Decimal::ZERO);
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
        let mut with_gas = make().with_gas_costs(Arc::new(crate::gas_oracle::GasCosts::new(gas)));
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

        // Prices are kept within a realistic cross-venue band (~10-15 bps) so the
        // cross-venue outlier gate doesn't (correctly) reject them as phantom -
        // this test exercises *venue selection*, not edge magnitude.
        assert!(
            aggregator
                .on_market_event(
                    make_event("alpha", &symbol, dec!(100.00), dec!(100.02), dec!(1)),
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

        let opportunity = aggregator
            .on_market_event(
                make_event("beta", &symbol, dec!(100.15), dec!(100.17), dec!(1)),
                &fees,
                &HashMap::new(),
                &scoring,
            )
            .expect("expected opportunity against second venue");

        assert_eq!(opportunity.buy_exchange, ExchangeId::new("alpha"));
        assert_eq!(opportunity.sell_exchange, ExchangeId::new("beta"));

        let opportunity = aggregator
            .on_market_event(
                make_event("gamma", &symbol, dec!(100.14), dec!(100.16), dec!(1)),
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
        // 200 bps net edge vs a 5 bps entry bar = 40x the bar, capped at 4x.
        let mut aggregator =
            Aggregator::new(vec![edge_sizing_config(&symbol)]).with_allocation(AllocationConfig {
                enabled: true,
                edge_max_multiplier: dec!(4),
            });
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
        // Base sizing would be 100 USD / 100 = 1; the 4x cap binds well
        // before the 40x edge ratio.
        assert_eq!(opportunity.quantity, dec!(4));
    }

    /// The master switch wins over the cap: a profile that still carries a
    /// non-flat `edge_max_multiplier` from an earlier configuration must trade
    /// the base size once the operator turns adaptive allocation off.
    #[test]
    fn the_allocation_switch_overrides_a_leftover_multiplier() {
        let symbol = Symbol::new("WETH/USDC");
        let mut aggregator =
            Aggregator::new(vec![edge_sizing_config(&symbol)]).with_allocation(AllocationConfig {
                enabled: false,
                edge_max_multiplier: dec!(4),
            });
        aggregator.cooldown = Duration::ZERO;
        let fees = HashMap::new();
        let scoring = permissive_scoring();

        aggregator.on_market_event(
            make_event("a", &symbol, dec!(99.98), dec!(100.00), dec!(100)),
            &fees,
            &HashMap::new(),
            &scoring,
        );
        let opportunity = aggregator
            .on_market_event(
                make_event("b", &symbol, dec!(102.00), dec!(102.02), dec!(100)),
                &fees,
                &HashMap::new(),
                &scoring,
            )
            .expect("fat edge should clear");
        assert_eq!(opportunity.quantity, dec!(1));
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
        let mut clamped =
            Aggregator::new(vec![edge_sizing_config(&symbol)]).with_allocation(AllocationConfig {
                enabled: true,
                edge_max_multiplier: dec!(4),
            });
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
            // Positive -> family floor (3 bps for stables) applies, and the
            // live-vol term may raise it further.
            slippage_tolerance_bps: dec!(1),
            trade_notional_usd: Some(dec!(500)),
            quantity_scale: 2,
        };
        let fees = HashMap::new();
        let scoring = permissive_scoring();

        // Control: calm books. 40 bps gross >= 2 x 3 bps stable cushion -> trades.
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

        // Whipping venue: the buy leg's book flaps ~100 bps per update, so measured vol
        // pins the cushion at its 50 bps cap and the same 40 bps edge no longer covers
        // 2x cushion.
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
}
