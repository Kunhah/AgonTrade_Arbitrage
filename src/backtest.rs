//! Deterministic replay backtester.
//!
//! Reads a JSONL recording produced by [`crate::record`] and replays it
//! through the **real** opportunity detector ([`crate::strategy::StrategyEngine`])
//! and the **real** fill simulator ([`crate::fill_sim`]) — the same two cores
//! the live bot and shadow mode use. For every market tick it reconstructs the
//! order books, asks the strategy whether an edge exists, and if so simulates
//! the taker buy+sell legs against the recorded depth, accumulating realistic
//! P&L. Because it consumes recorded data with recorded timestamps, the run is
//! fully reproducible: same recording in → same report out.
//!
//! Run with `ARB_RUN_MODE=backtest` and `ARB_BACKTEST_IN=<recording.jsonl>`.
//! A recording whose path ends in `.gz` is decompressed transparently. Set
//! `ARB_BACKTEST_OUT=<report.json>` to also write a machine-readable report
//! (what the dashboard's Backtest tab consumes).
//!
//! The recording is **streamed** line-by-line rather than loaded whole, so
//! memory stays bounded regardless of file size (months-long, multi-GB
//! recordings replay in constant memory). Recorder output is only *nearly*
//! sorted by capture time — independent per-venue pollers interleave with a
//! little jitter — so a bounded reorder buffer restores strict time order
//! before replay: an event is released only once a later event more than
//! `ARB_BACKTEST_REORDER_MS` (default 5000) ahead of it has been seen. Inputs
//! disordered by more than that window (e.g. naively concatenated recordings)
//! should be pre-sorted or replayed with a larger window.
//!
//! Modeling notes / honest caveats:
//! - Staleness and per-path cooldown are enforced on **recorded** time (so the
//!   wall-clock-based live gates don't distort a sub-second replay).
//! - A sell leg that can't fill at its slippage-limited price is modeled as a
//!   market hedge against the recorded book (classified `hedged`).
//! - **Maker-then-hedge** opportunities (stablecoin profiles) are modeled as a
//!   resting post-only order that fills only once the recorded market trades
//!   through its limit within the profile's TTL (the same trade-through model
//!   shadow mode uses), then hedges the filled size as a taker on the opposite
//!   venue. Orders that never trade through expire (`maker expired`).
//! - **Inventory** is optional: set `ARB_BACKTEST_SEED_BASE` / `_SEED_QUOTE` to
//!   cap trading by per-venue balances (buy needs quote on the buy venue, sell
//!   needs base on the sell venue; both drift each trade until a side runs dry).
//!   Unset = uncapped, the historical default.
//! - **Latency is modeled** the same way shadow mode does it: an opportunity
//!   detected at recorded time `t` is filled against the book as it has drifted
//!   to `t + latency`, where `latency` is the slower of the two legs' per-venue
//!   `shadow_latency_ms` (default [`DEFAULT_SHADOW_LATENCY_MS`]). Replay can do
//!   this *exactly* — unlike live shadow it has the future books on hand — so an
//!   edge that evaporates before the order lands shows up as a worse fill or a
//!   miss. Note this only bites when the book actually re-ticks within the
//!   latency window; with a coarse recording cadence (e.g. 250 ms polls) a
//!   50 ms latency often lands on the same snapshot and changes nothing.
//! - Still no queue-position modeling. This is inherent to snapshot data, not a
//!   TODO: L2 depth snapshots carry no order IDs, no per-order arrival times and
//!   no trade prints, so there's nothing to reconstruct where in a price level's
//!   FIFO queue our order would have sat or whether a faster participant took the
//!   touch first. Maker fills therefore assume the whole size fills at the limit
//!   the instant the market trades through it (optimistic on busy levels). Only
//!   a live/micro-live run with real order acks can measure that effect.

use crate::aggregator::Aggregator;
use crate::config::{BotConfig, DEFAULT_SHADOW_LATENCY_MS};
use crate::domain::{
    ArbOpportunity, BookLevel, ExchangeId, ExecutionPlan, MarketEvent, OrderBookSnapshot, PathKey,
    Quote, Side, Symbol,
};
use crate::fill_sim::simulate_taker_fill;
use crate::record::RecordedBook;
use crate::scoring::{PathStats, ScoringConfig};
use anyhow::{Result, anyhow};
use flate2::read::GzDecoder;
use rust_decimal::Decimal;
use rust_decimal::prelude::ToPrimitive;
use rust_decimal_macros::dec;
use serde::Serialize;
use std::cmp::{Ordering, Reverse};
use std::collections::{BinaryHeap, HashMap};
use std::fs::File;
use std::io::{BufRead, BufReader};
use std::str::FromStr;
use std::time::{Duration, Instant};
use tracing::info;

/// Recorded-time cooldown per arb path, matching the live engine's 500 ms.
const COOLDOWN_MS: i64 = 500;

/// Default reorder-buffer window (ms). The recorder's per-venue pollers write
/// in roughly — not strictly — capture order; this window is how far we let a
/// later event run ahead before releasing an earlier buffered one, which
/// corrects any out-of-orderness up to this many ms. Overridable via
/// `ARB_BACKTEST_REORDER_MS`.
const DEFAULT_REORDER_MS: i64 = 5000;

#[derive(Debug, Default, Clone)]
struct Stats {
    opportunities: u64,
    skipped_stale: u64,
    skipped_cooldown: u64,
    /// Opportunities skipped because inventory ran out (no quote on the buy
    /// venue / no base on the sell venue). Only nonzero when inventory limits
    /// are enabled.
    skipped_no_funds: u64,
    buy_misses: u64,
    sell_misses: u64,
    clean_fills: u64,
    hedged_fills: u64,
    partial_fills: u64,
    /// Maker orders that rested and filled (market traded through the limit
    /// within the TTL), then hedged. Subset of the fill counters above.
    maker_fills: u64,
    /// Maker orders that expired without the market reaching the limit.
    maker_misses: u64,
    wins: u64,
    losses: u64,
    /// Net P&L in quote currency (after fees), summed across simulated trades.
    net_pnl_quote: Decimal,
    /// Σ gross realized edge (bps) across filled trades, for averaging.
    gross_edge_bps_sum: Decimal,
    filled: u64,
}

/// Optional per-venue balance ledger. Enabled when `ARB_BACKTEST_SEED_BASE`
/// and/or `ARB_BACKTEST_SEED_QUOTE` are set; otherwise trading is uncapped (the
/// historical default, so existing runs are unchanged). Models the real
/// cross-venue constraint: you can only buy with quote held on the buy venue
/// and only sell base held on the sell venue. Inventory drifts every trade —
/// the buy venue gains base and loses quote, the sell venue the reverse — until
/// a side runs dry, which is exactly the capacity limit that forces rebalancing
/// in live trading.
struct Inventory {
    seed_base: Decimal,
    seed_quote: Decimal,
    /// Balance per (venue, asset). Seeded lazily on first touch.
    balances: HashMap<(ExchangeId, String), Decimal>,
}

impl Inventory {
    /// Build from env, or `None` (uncapped) when neither seed is set.
    fn from_env() -> Option<Self> {
        let base = env_decimal("ARB_BACKTEST_SEED_BASE");
        let quote = env_decimal("ARB_BACKTEST_SEED_QUOTE");
        if base.is_none() && quote.is_none() {
            return None;
        }
        Some(Self {
            seed_base: base.unwrap_or(Decimal::ZERO),
            seed_quote: quote.unwrap_or(Decimal::ZERO),
            balances: HashMap::new(),
        })
    }

    fn balance(&mut self, venue: &ExchangeId, asset: &str, is_base: bool) -> Decimal {
        let seed = if is_base {
            self.seed_base
        } else {
            self.seed_quote
        };
        *self
            .balances
            .entry((venue.clone(), asset.to_string()))
            .or_insert(seed)
    }

    fn adjust(&mut self, venue: &ExchangeId, asset: &str, is_base: bool, delta: Decimal) {
        let current = self.balance(venue, asset, is_base);
        self.balances
            .insert((venue.clone(), asset.to_string()), current + delta);
    }
}

fn env_decimal(key: &str) -> Option<Decimal> {
    std::env::var(key)
        .ok()
        .and_then(|v| Decimal::from_str(v.trim()).ok())
}

/// Split `BASE/QUOTE` into uppercased `(base, quote)` asset names.
fn split_symbol(symbol: &Symbol) -> Option<(String, String)> {
    symbol
        .0
        .split_once('/')
        .map(|(base, quote)| (base.to_uppercase(), quote.to_uppercase()))
}

/// Entry point for `ARB_RUN_MODE=backtest`.
pub fn run(config: BotConfig) -> Result<()> {
    let path = std::env::var("ARB_BACKTEST_IN")
        .map_err(|_| anyhow!("ARB_RUN_MODE=backtest requires ARB_BACKTEST_IN=<recording.jsonl>"))?;
    let reorder_ms = std::env::var("ARB_BACKTEST_REORDER_MS")
        .ok()
        .and_then(|v| v.parse::<i64>().ok())
        .filter(|v| *v >= 0)
        .unwrap_or(DEFAULT_REORDER_MS);

    let reader =
        open_reader(&path).map_err(|error| anyhow!("failed to open recording {path}: {error}"))?;

    let mut replay = Replay::new(&config);
    let summary = stream_ordered(reader, reorder_ms, &path, |book| replay.process(book))?;
    // Fill any trades still in flight past the last snapshot.
    replay.finish();

    if summary.snapshots == 0 {
        return Err(anyhow!("recording {path} contained no usable snapshots"));
    }
    print_report(
        &path,
        summary.span_ms(),
        summary.snapshots,
        summary.bad_lines,
        &replay.stats,
    );

    // Machine-readable report for the dashboard / tooling. Written only when
    // `ARB_BACKTEST_OUT` is set so CLI runs stay side-effect free.
    if let Ok(out) = std::env::var("ARB_BACKTEST_OUT") {
        let report = BacktestReport::build(&path, &summary, &replay.stats);
        let json = serde_json::to_string_pretty(&report)
            .map_err(|error| anyhow!("failed to serialize backtest report: {error}"))?;
        std::fs::write(&out, json)
            .map_err(|error| anyhow!("failed to write backtest report {out}: {error}"))?;
        info!(path = %out, "wrote JSON backtest report");
    }
    Ok(())
}

/// Machine-readable backtest result, mirroring the printed report. Decimal
/// fields are serialized as strings to preserve precision across JSON.
#[derive(Debug, Serialize)]
struct BacktestReport {
    recording: String,
    span_ms: i64,
    snapshots: usize,
    bad_lines: u64,
    opportunities: u64,
    skipped_stale: u64,
    skipped_cooldown: u64,
    skipped_no_funds: u64,
    buy_misses: u64,
    sell_misses: u64,
    maker_misses: u64,
    filled: u64,
    clean_fills: u64,
    hedged_fills: u64,
    partial_fills: u64,
    maker_fills: u64,
    wins: u64,
    losses: u64,
    win_rate_pct: f64,
    avg_gross_edge_bps: f64,
    net_pnl_quote: String,
}

impl BacktestReport {
    fn build(path: &str, summary: &StreamSummary, stats: &Stats) -> Self {
        let avg_edge = if stats.filled > 0 {
            (stats.gross_edge_bps_sum / Decimal::from(stats.filled))
                .to_f64()
                .unwrap_or(0.0)
        } else {
            0.0
        };
        let win_rate = if stats.filled > 0 {
            stats.wins as f64 * 100.0 / stats.filled as f64
        } else {
            0.0
        };
        Self {
            recording: path.to_string(),
            span_ms: summary.span_ms(),
            snapshots: summary.snapshots,
            bad_lines: summary.bad_lines,
            opportunities: stats.opportunities,
            skipped_stale: stats.skipped_stale,
            skipped_cooldown: stats.skipped_cooldown,
            skipped_no_funds: stats.skipped_no_funds,
            buy_misses: stats.buy_misses,
            sell_misses: stats.sell_misses,
            maker_misses: stats.maker_misses,
            filled: stats.filled,
            clean_fills: stats.clean_fills,
            hedged_fills: stats.hedged_fills,
            partial_fills: stats.partial_fills,
            maker_fills: stats.maker_fills,
            wins: stats.wins,
            losses: stats.losses,
            win_rate_pct: win_rate,
            avg_gross_edge_bps: avg_edge,
            net_pnl_quote: stats.net_pnl_quote.round_dp(4).to_string(),
        }
    }
}

/// Open a recording for streaming reads, transparently decompressing `.gz`.
fn open_reader(path: &str) -> std::io::Result<Box<dyn BufRead>> {
    let file = File::open(path)?;
    if path.ends_with(".gz") {
        Ok(Box::new(BufReader::new(GzDecoder::new(file))))
    } else {
        Ok(Box::new(BufReader::new(file)))
    }
}

/// Counts gathered while streaming a recording.
struct StreamSummary {
    snapshots: usize,
    bad_lines: u64,
    min_ts: i64,
    max_ts: i64,
}

impl StreamSummary {
    fn span_ms(&self) -> i64 {
        if self.snapshots == 0 {
            0
        } else {
            self.max_ts - self.min_ts
        }
    }
}

/// Stream a recording line-by-line and invoke `on_event` for each snapshot in
/// strict capture-time order. Memory stays bounded: parsed lines pass through a
/// reorder heap that releases an event only once a later event more than
/// `reorder_ms` ahead of it has been read (correcting the recorder's
/// near-but-not-strict ordering), so at most ~`reorder_ms` worth of snapshots
/// are buffered at once. Blank lines are skipped; unparseable lines are counted
/// in `bad_lines` rather than aborting the run.
fn stream_ordered<R: BufRead>(
    reader: R,
    reorder_ms: i64,
    path: &str,
    mut on_event: impl FnMut(&RecordedBook),
) -> Result<StreamSummary> {
    let mut heap: BinaryHeap<Reverse<Pending>> = BinaryHeap::new();
    let mut seq: u64 = 0;
    let mut max_seen_ts = i64::MIN;
    let mut snapshots: usize = 0;
    let mut bad_lines: u64 = 0;
    let mut min_ts = i64::MAX;
    let mut max_ts = i64::MIN;

    for line in reader.lines() {
        let line = line.map_err(|error| anyhow!("error reading {path}: {error}"))?;
        if line.trim().is_empty() {
            continue;
        }
        let book = match serde_json::from_str::<RecordedBook>(&line) {
            Ok(book) => book,
            Err(_) => {
                bad_lines += 1;
                continue;
            }
        };
        snapshots += 1;
        min_ts = min_ts.min(book.ts_ms);
        max_ts = max_ts.max(book.ts_ms);
        max_seen_ts = max_seen_ts.max(book.ts_ms);

        heap.push(Reverse(Pending {
            ts: book.ts_ms,
            seq,
            book,
        }));
        seq += 1;

        // Release everything that can no longer be preceded by a later arrival.
        while let Some(Reverse(front)) = heap.peek() {
            if max_seen_ts - front.ts > reorder_ms {
                let Reverse(item) = heap.pop().expect("peeked");
                on_event(&item.book);
            } else {
                break;
            }
        }
    }
    // Drain the tail in order.
    while let Some(Reverse(item)) = heap.pop() {
        on_event(&item.book);
    }

    Ok(StreamSummary {
        snapshots,
        bad_lines,
        min_ts,
        max_ts,
    })
}

/// One buffered recording line awaiting in-order release. Ordered by capture
/// time, then arrival sequence so equal-timestamp events stay FIFO-stable.
struct Pending {
    ts: i64,
    seq: u64,
    book: RecordedBook,
}

#[derive(Debug, Clone)]
struct DelayedPosition {
    symbol: Symbol,
    venue: ExchangeId,
    quantity: Decimal,
    buy_price: Decimal,
    buy_fee_bps: Decimal,
    sell_fee_bps: Decimal,
    slippage_bps: Decimal,
    opened_at_ms: i64,
}

impl PartialEq for Pending {
    fn eq(&self, other: &Self) -> bool {
        self.ts == other.ts && self.seq == other.seq
    }
}
impl Eq for Pending {}
impl PartialOrd for Pending {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for Pending {
    fn cmp(&self, other: &Self) -> Ordering {
        self.ts.cmp(&other.ts).then(self.seq.cmp(&other.seq))
    }
}

/// Holds the replay's mutable state across events: the real detector plus the
/// per-(venue, symbol) book/time caches and accumulated stats. One `process`
/// call per recorded snapshot, in strict capture-time order.
struct Replay {
    /// The same detector the live bot uses, so replay detection (including the
    /// maker-then-hedge structure) matches production exactly.
    detector: Aggregator,
    fees_bps: HashMap<ExchangeId, i64>,
    /// Per-venue simulated round-trip latency (ms). Missing venues (e.g. mocks)
    /// fall back to [`DEFAULT_SHADOW_LATENCY_MS`].
    latency_ms: HashMap<ExchangeId, i64>,
    scoring: ScoringConfig,
    path_stats: HashMap<PathKey, PathStats>,
    max_quote_age_ms: HashMap<Symbol, i64>,
    /// Latest recorded book per (venue, symbol).
    books: HashMap<(ExchangeId, Symbol), OrderBookSnapshot>,
    /// Capture time of the latest book per (venue, symbol).
    last_ts: HashMap<(ExchangeId, Symbol), i64>,
    /// Recorded-time of the last fire per arb path, for the cooldown gate.
    last_fire: HashMap<(Symbol, ExchangeId, ExchangeId), i64>,
    /// Detected opportunities awaiting their `ready_ts` (detection + latency)
    /// before being filled against the by-then-drifted book.
    scheduled: BinaryHeap<Reverse<ScheduledFill>>,
    /// Monotonic tie-breaker so equal-`ready_ts` fills stay FIFO-stable.
    fill_seq: u64,
    /// Resting maker orders awaiting trade-through or TTL expiry.
    resting: Vec<RestingMaker>,
    /// Maker-order time-to-live (ms) from the profile's execution config.
    maker_ttl_ms: i64,
    /// Per-venue maker fee (bps); falls back to the taker fee where a venue has
    /// no separate maker schedule.
    maker_fees_bps: HashMap<ExchangeId, i64>,
    /// Optional balance ledger; `None` = uncapped (historical default).
    inventory: Option<Inventory>,
    delayed_positions: Vec<DelayedPosition>,
    delayed_max_hold_ms: i64,
    delayed_stop_loss_bps: Decimal,
    delayed_safety_bps: Decimal,
    stats: Stats,
}

impl Replay {
    fn new(config: &BotConfig) -> Self {
        let max_quote_age_ms = config
            .symbols
            .iter()
            .map(|s| (s.symbol.clone(), s.max_quote_age.as_millis() as i64))
            .collect();

        // Per-venue latency from the same config field shadow mode uses. Mocks
        // have no latency field and fall back to the default in `latency_for`.
        let latency_ms = config
            .exchange_venues
            .iter()
            .map(|venue| (venue.id.clone(), venue.shadow_latency().as_millis() as i64))
            .collect();

        // Per-venue maker fee, defaulting to the taker fee when a venue has no
        // separate maker rate (mirrors `ExchangeVenueConfig::fees`).
        let maker_fees_bps: HashMap<ExchangeId, i64> = config
            .exchange_venues
            .iter()
            .map(|venue| {
                let bps = venue.maker_fee_bps.unwrap_or(venue.taker_fee_bps);
                (
                    venue.id.clone(),
                    bps.round_dp(0).to_i64().unwrap_or_default(),
                )
            })
            .collect();

        // Build the live detector so replay detection — taker *and*
        // maker-then-hedge — matches production. Zero the wall-clock cooldown;
        // `process` enforces a recorded-time cooldown instead (see module docs).
        let mut detector = Aggregator::new(config.symbols.clone())
            .with_maker_config(config.execution.execution_style, maker_fees_bps.clone())
            .with_delayed_exit_config(config.execution.delayed_exit.clone())
            .with_maker_improve_ticks(config.execution.maker_improve_ticks)
            .with_edge_sizing_max_multiplier(config.execution.edge_sizing_max_multiplier);
        detector.set_cooldown(Duration::ZERO);

        Self {
            detector,
            fees_bps: build_fee_map(config),
            latency_ms,
            scoring: config.scoring.clone(),
            path_stats: HashMap::new(),
            max_quote_age_ms,
            books: HashMap::new(),
            last_ts: HashMap::new(),
            last_fire: HashMap::new(),
            scheduled: BinaryHeap::new(),
            fill_seq: 0,
            resting: Vec::new(),
            maker_ttl_ms: config.execution.maker_resting_ttl_ms as i64,
            maker_fees_bps,
            inventory: Inventory::from_env(),
            delayed_positions: Vec::new(),
            delayed_max_hold_ms: (config.execution.max_hold_secs as i64).saturating_mul(1000),
            delayed_stop_loss_bps: config.execution.hold_stop_loss_bps,
            delayed_safety_bps: config.execution.breakeven_safety_bps,
            stats: Stats::default(),
        }
    }

    fn maker_fee_for(&self, exchange: &ExchangeId) -> i64 {
        self.maker_fees_bps.get(exchange).copied().unwrap_or(0)
    }

    /// Simulated round-trip latency (ms) for a venue, defaulting when the venue
    /// isn't in the config map (e.g. mock exchanges).
    fn latency_for(&self, exchange: &ExchangeId) -> i64 {
        self.latency_ms
            .get(exchange)
            .copied()
            .unwrap_or(DEFAULT_SHADOW_LATENCY_MS as i64)
    }

    /// Fill every scheduled trade whose `ready_ts` has been reached by `now`,
    /// against the books as they stand at this point in the replay (i.e. how
    /// far the market drifted while the order was in flight).
    fn drain_due_fills(&mut self, now: i64) {
        loop {
            let due = match self.scheduled.peek() {
                Some(Reverse(front)) => front.ready_ts <= now,
                None => false,
            };
            if !due {
                break;
            }
            let Reverse(item) = self.scheduled.pop().expect("peeked");
            simulate_trade(
                &item.opp,
                &self.books,
                &mut self.stats,
                self.inventory.as_mut(),
            );
        }
    }

    /// Drain any fills still in flight when the recording ends, against the
    /// final books. Only fills whose `ready_ts` fell after the last snapshot
    /// remain here; everything earlier was drained during the replay. Maker
    /// orders still resting at the end never traded through, so they expire.
    fn finish(&mut self) {
        while let Some(Reverse(item)) = self.scheduled.pop() {
            simulate_trade(
                &item.opp,
                &self.books,
                &mut self.stats,
                self.inventory.as_mut(),
            );
        }
        self.stats.maker_misses += self.resting.len() as u64;
        self.resting.clear();
        // Mark the recording boundary as a max-age backstop so open delayed
        // positions are valued and closed against the final recorded books.
        self.resolve_delayed_positions(i64::MAX, None);
    }

    /// Feed one recorded snapshot through the detector and, if it yields an
    /// opportunity that passes the recorded-time staleness and cooldown gates,
    /// simulate the trade.
    fn process(&mut self, event: &RecordedBook) {
        // Fill anything whose in-flight time elapsed strictly before this tick,
        // against the books as of prior events (i.e. before this event's update
        // lands) — that's the drifted book the late order actually meets.
        self.drain_due_fills(event.ts_ms);

        let exchange = ExchangeId::new(&event.exchange);
        let symbol = Symbol::new(&event.symbol);
        let book = to_snapshot(event, &exchange, &symbol);

        // Need a usable top-of-book to feed the strategy.
        let (Some(best_bid), Some(best_ask)) = (book.best_bid(), book.best_ask()) else {
            self.books.insert((exchange.clone(), symbol.clone()), book);
            self.last_ts.insert((exchange, symbol), event.ts_ms);
            return;
        };
        let bid_size = book
            .bids
            .first()
            .map(|l| l.quantity)
            .unwrap_or(Decimal::ZERO);
        let ask_size = book
            .asks
            .first()
            .map(|l| l.quantity)
            .unwrap_or(Decimal::ZERO);

        self.books.insert((exchange.clone(), symbol.clone()), book);
        self.last_ts
            .insert((exchange.clone(), symbol.clone()), event.ts_ms);

        self.resolve_delayed_positions(event.ts_ms, Some((&exchange, &symbol)));

        // Resolve resting maker orders against the freshly-updated book before
        // looking for new opportunities.
        self.resolve_resting(event.ts_ms);

        let quote = Quote {
            exchange,
            symbol,
            best_bid,
            best_ask,
            bid_size,
            ask_size,
            // Feed as "fresh now" so the strategy's wall-clock freshness gate
            // always passes — we enforce real staleness on recorded time below.
            observed_at: Instant::now(),
        };

        let Some(opp) = self.detector.on_market_event(
            MarketEvent { quote },
            &self.fees_bps,
            &self.path_stats,
            &self.scoring,
        ) else {
            return;
        };
        self.stats.opportunities += 1;

        // Recorded-time staleness: both legs' books must be recent relative to
        // this tick, per the symbol's max_quote_age.
        let age_limit = self
            .max_quote_age_ms
            .get(&opp.symbol)
            .copied()
            .unwrap_or(i64::MAX);
        let buy_age = event.ts_ms
            - self
                .last_ts
                .get(&(opp.buy_exchange.clone(), opp.symbol.clone()))
                .copied()
                .unwrap_or(event.ts_ms);
        let sell_age = event.ts_ms
            - self
                .last_ts
                .get(&(opp.sell_exchange.clone(), opp.symbol.clone()))
                .copied()
                .unwrap_or(event.ts_ms);
        if buy_age > age_limit || sell_age > age_limit {
            self.stats.skipped_stale += 1;
            return;
        }

        // Recorded-time per-path cooldown.
        let key = (
            opp.symbol.clone(),
            opp.buy_exchange.clone(),
            opp.sell_exchange.clone(),
        );
        if let Some(prev) = self.last_fire.get(&key) {
            if event.ts_ms - prev < COOLDOWN_MS {
                self.stats.skipped_cooldown += 1;
                return;
            }
        }
        self.last_fire.insert(key, event.ts_ms);

        match &opp.plan {
            // Maker-then-hedge: rest a post-only order; it resolves later when
            // the market trades through the limit, or expires at its TTL.
            ExecutionPlan::MakerThenHedge {
                maker_leg,
                maker_price,
            } => {
                let maker_venue = match maker_leg {
                    Side::Buy => opp.buy_exchange.clone(),
                    Side::Sell => opp.sell_exchange.clone(),
                };
                self.resting.push(RestingMaker {
                    maker_leg: *maker_leg,
                    maker_price: *maker_price,
                    maker_venue,
                    deadline_ts: event.ts_ms + self.maker_ttl_ms,
                    opp,
                });
            }
            // Taker pair: model the order's flight — fill once it would have
            // reached the slower venue, against the by-then-drifted book. Zero
            // latency fills now (identical to the no-latency model).
            ExecutionPlan::Taker => {
                let latency = self
                    .latency_for(&opp.buy_exchange)
                    .max(self.latency_for(&opp.sell_exchange));
                if latency <= 0 {
                    simulate_trade(&opp, &self.books, &mut self.stats, self.inventory.as_mut());
                } else {
                    let seq = self.fill_seq;
                    self.fill_seq += 1;
                    self.scheduled.push(Reverse(ScheduledFill {
                        ready_ts: event.ts_ms + latency,
                        seq,
                        opp,
                    }));
                }
            }
            ExecutionPlan::BuyAndHold | ExecutionPlan::StablecoinRepeg { .. } => {
                self.simulate_delayed_entry(&opp, event.ts_ms);
            }
            // The backtester models 2-leg cross-venue fills only; triangular
            // cycles aren't replayed here yet. Skip so 2-leg replays are
            // unaffected (live/paper triangular runs through the executor).
            ExecutionPlan::Triangular { .. } => {}
        }
    }

    fn simulate_delayed_entry(&mut self, opp: &ArbOpportunity, now_ms: i64) {
        let Some(book) = self
            .books
            .get(&(opp.buy_exchange.clone(), opp.symbol.clone()))
        else {
            return;
        };
        let slip = opp.slippage_tolerance_bps / dec!(10_000);
        let limit = opp.buy_price * (Decimal::ONE + slip);
        let mut requested = opp.quantity;
        if let Some(inv) = self.inventory.as_mut() {
            if let Some((_, quote)) = split_symbol(&opp.symbol) {
                let fee = opp.buy_fee_bps / dec!(10_000);
                let affordable = inv.balance(&opp.buy_exchange, &quote, false)
                    / (limit * (Decimal::ONE + fee));
                requested = requested.min(affordable);
            }
        }
        if requested <= Decimal::ZERO {
            self.stats.skipped_no_funds += 1;
            return;
        }
        let fill = simulate_taker_fill(book, Side::Buy, requested, limit);
        if fill.is_empty() {
            self.stats.buy_misses += 1;
            return;
        }
        if let (Some(inv), Some((base, quote))) =
            (self.inventory.as_mut(), split_symbol(&opp.symbol))
        {
            let fee = opp.buy_fee_bps / dec!(10_000);
            let cost = fill.filled_quantity * fill.avg_price * (Decimal::ONE + fee);
            inv.adjust(&opp.buy_exchange, &quote, false, -cost);
            inv.adjust(&opp.buy_exchange, &base, true, fill.filled_quantity);
        }
        self.delayed_positions.push(DelayedPosition {
            symbol: opp.symbol.clone(),
            venue: opp.buy_exchange.clone(),
            quantity: fill.filled_quantity,
            buy_price: fill.avg_price,
            buy_fee_bps: opp.buy_fee_bps,
            sell_fee_bps: opp.sell_fee_bps,
            slippage_bps: opp.slippage_tolerance_bps,
            opened_at_ms: now_ms,
        });
    }

    fn resolve_delayed_positions(
        &mut self,
        now_ms: i64,
        updated: Option<(&ExchangeId, &Symbol)>,
    ) {
        if self.delayed_positions.is_empty() {
            return;
        }
        let positions = std::mem::take(&mut self.delayed_positions);
        for mut position in positions {
            if updated.is_some_and(|(venue, symbol)| {
                venue != &position.venue || symbol != &position.symbol
            }) {
                self.delayed_positions.push(position);
                continue;
            }
            let Some(book) = self
                .books
                .get(&(position.venue.clone(), position.symbol.clone()))
            else {
                self.delayed_positions.push(position);
                continue;
            };
            let Some(best_bid) = book.best_bid() else {
                self.delayed_positions.push(position);
                continue;
            };
            let buy_fee = position.buy_fee_bps / dec!(10_000);
            let sell_fee = position.sell_fee_bps / dec!(10_000);
            let target = position.buy_price
                * (Decimal::ONE + buy_fee + self.delayed_safety_bps / dec!(10_000))
                / (Decimal::ONE - sell_fee);
            let stop = position.buy_price
                * (Decimal::ONE - self.delayed_stop_loss_bps / dec!(10_000));
            let forced = now_ms == i64::MAX
                || (self.delayed_max_hold_ms > 0
                    && now_ms.saturating_sub(position.opened_at_ms)
                        >= self.delayed_max_hold_ms)
                || (self.delayed_stop_loss_bps > Decimal::ZERO && best_bid <= stop);
            if !forced && best_bid < target {
                self.delayed_positions.push(position);
                continue;
            }
            let limit = if forced {
                Decimal::ZERO
            } else {
                target * (Decimal::ONE - position.slippage_bps / dec!(10_000))
            };
            let fill = simulate_taker_fill(book, Side::Sell, position.quantity, limit);
            if fill.is_empty() {
                self.delayed_positions.push(position);
                continue;
            }
            let sold = fill.filled_quantity.min(position.quantity);
            let pnl = sold
                * (fill.avg_price * (Decimal::ONE - sell_fee)
                    - position.buy_price * (Decimal::ONE + buy_fee));
            if let (Some(inv), Some((base, quote))) =
                (self.inventory.as_mut(), split_symbol(&position.symbol))
            {
                inv.adjust(&position.venue, &base, true, -sold);
                inv.adjust(
                    &position.venue,
                    &quote,
                    false,
                    sold * fill.avg_price * (Decimal::ONE - sell_fee),
                );
            }
            self.stats.filled += 1;
            self.stats.clean_fills += 1;
            self.stats.net_pnl_quote += pnl;
            self.stats.gross_edge_bps_sum +=
                (fill.avg_price - position.buy_price) / position.buy_price * dec!(10_000);
            if pnl > Decimal::ZERO {
                self.stats.wins += 1;
            } else {
                self.stats.losses += 1;
            }
            position.quantity -= sold;
            if position.quantity > Decimal::ZERO {
                self.delayed_positions.push(position);
            }
        }
    }

    /// Resolve resting maker orders against the current books: fill any whose
    /// venue has traded through the limit (the same trade-through model shadow
    /// mode uses), expire any past their TTL, and keep the rest waiting.
    fn resolve_resting(&mut self, now: i64) {
        if self.resting.is_empty() {
            return;
        }
        // Drain into a scratch vec; push back the still-open ones.
        let resting = std::mem::take(&mut self.resting);
        for order in resting {
            let traded_through = self
                .books
                .get(&(order.maker_venue.clone(), order.opp.symbol.clone()))
                .map(|book| match order.maker_leg {
                    // A resting bid fills once the ask falls to/through it.
                    Side::Buy => book.best_ask().is_some_and(|ask| ask <= order.maker_price),
                    // A resting ask fills once the bid rises to/through it.
                    Side::Sell => book.best_bid().is_some_and(|bid| bid >= order.maker_price),
                })
                .unwrap_or(false);

            if traded_through {
                self.fill_maker(&order);
            } else if now >= order.deadline_ts {
                self.stats.maker_misses += 1;
            } else {
                self.resting.push(order);
            }
        }
    }

    /// Settle a maker order that filled: the maker leg trades the full size at
    /// its limit (paying the maker fee), then the opposite leg hedges as a
    /// taker against the current book.
    fn fill_maker(&mut self, order: &RestingMaker) {
        let opp = &order.opp;
        let maker_fee_bps = Decimal::from(self.maker_fee_for(&order.maker_venue));

        let (hedge_venue, hedge_side) = match order.maker_leg {
            Side::Buy => (&opp.sell_exchange, Side::Sell),
            Side::Sell => (&opp.buy_exchange, Side::Buy),
        };
        let Some(hedge_book) = self.books.get(&(hedge_venue.clone(), opp.symbol.clone())) else {
            // No book to hedge against — treat as a miss rather than a fill.
            self.stats.maker_misses += 1;
            return;
        };

        // Inventory cap on the maker size (quote to buy / base to sell).
        let mut qty = opp.quantity;
        if let Some(inv) = self.inventory.as_mut() {
            if let Some((base, quote)) = split_symbol(&opp.symbol) {
                qty = match order.maker_leg {
                    Side::Buy => {
                        let fee = maker_fee_bps / dec!(10000);
                        let affordable = if order.maker_price > Decimal::ZERO {
                            inv.balance(&order.maker_venue, &quote, false)
                                / (order.maker_price * (Decimal::ONE + fee))
                        } else {
                            Decimal::ZERO
                        };
                        qty.min(affordable)
                    }
                    Side::Sell => qty.min(inv.balance(&order.maker_venue, &base, true)),
                };
            }
        }
        if qty <= Decimal::ZERO {
            self.stats.skipped_no_funds += 1;
            return;
        }

        // Hedge as a taker at market (limit 0 = cross whatever's there).
        let hedge_fill = simulate_taker_fill(hedge_book, hedge_side, qty, Decimal::ZERO);
        let matched = qty.min(hedge_fill.filled_quantity);
        if matched <= Decimal::ZERO {
            // Maker filled but the hedge couldn't — a real risk, counted as a
            // sell/buy miss so it shows up rather than silently vanishing.
            self.stats.sell_misses += 1;
            return;
        }

        // Map maker/hedge legs back to buy-venue / sell-venue terms for P&L.
        let (buy_venue, buy_avg, buy_fee, sell_venue, sell_avg, sell_fee) = match order.maker_leg {
            Side::Buy => (
                &order.maker_venue,
                order.maker_price,
                maker_fee_bps,
                hedge_venue,
                hedge_fill.avg_price,
                opp.sell_fee_bps,
            ),
            Side::Sell => (
                hedge_venue,
                hedge_fill.avg_price,
                opp.buy_fee_bps,
                &order.maker_venue,
                order.maker_price,
                maker_fee_bps,
            ),
        };

        // The resting maker leg filled `qty`; the taker hedge only filled
        // `matched`. Map each to the buy/sell leg so the unhedged remainder is
        // carried as inventory rather than dropped (the leak the old single
        // `matched` argument caused on a partial hedge).
        let (buy_qty, sell_qty) = match order.maker_leg {
            Side::Buy => (qty, matched),
            Side::Sell => (matched, qty),
        };
        self.stats.maker_fills += 1;
        record_fill(
            &mut self.stats,
            self.inventory.as_mut(),
            &opp.symbol,
            buy_venue,
            buy_avg,
            buy_fee,
            sell_venue,
            sell_avg,
            sell_fee,
            buy_qty,
            sell_qty,
            FillClass::Maker,
        );
    }
}

/// A resting post-only maker order awaiting trade-through or TTL expiry.
struct RestingMaker {
    maker_leg: Side,
    maker_price: Decimal,
    maker_venue: ExchangeId,
    deadline_ts: i64,
    opp: ArbOpportunity,
}

/// A detected opportunity waiting out its in-flight latency before it fills.
/// Ordered by `ready_ts` then arrival `seq` so the heap releases fills in the
/// order their orders would have reached the exchange.
struct ScheduledFill {
    ready_ts: i64,
    seq: u64,
    opp: ArbOpportunity,
}

impl PartialEq for ScheduledFill {
    fn eq(&self, other: &Self) -> bool {
        self.ready_ts == other.ready_ts && self.seq == other.seq
    }
}
impl Eq for ScheduledFill {}
impl PartialOrd for ScheduledFill {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for ScheduledFill {
    fn cmp(&self, other: &Self) -> Ordering {
        self.ready_ts
            .cmp(&other.ready_ts)
            .then(self.seq.cmp(&other.seq))
    }
}

/// How a completed fill is classified, for the report counters.
#[derive(Clone, Copy)]
enum FillClass {
    Clean,
    Hedged,
    Partial,
    Maker,
}

/// Simulate the taker buy then sell legs of `opp` against the recorded books,
/// folding the outcome into `stats`. When `inventory` is `Some`, the size is
/// capped by available quote on the buy venue and base on the sell venue, and
/// balances are settled; when `None`, trading is uncapped (historical default).
fn simulate_trade(
    opp: &ArbOpportunity,
    books: &HashMap<(ExchangeId, Symbol), OrderBookSnapshot>,
    stats: &mut Stats,
    mut inventory: Option<&mut Inventory>,
) {
    let (Some(buy_book), Some(sell_book)) = (
        books.get(&(opp.buy_exchange.clone(), opp.symbol.clone())),
        books.get(&(opp.sell_exchange.clone(), opp.symbol.clone())),
    ) else {
        return;
    };

    let slip = opp.slippage_tolerance_bps / dec!(10000);
    let buy_limit = opp.buy_price * (Decimal::ONE + slip);
    let sell_limit = opp.sell_price * (Decimal::ONE - slip);

    // Inventory-limit the requested size: you can only buy with quote held on
    // the buy venue and only sell base held on the sell venue.
    let mut requested = opp.quantity;
    if let Some(inv) = inventory.as_deref_mut() {
        if let Some((base, quote)) = split_symbol(&opp.symbol) {
            let buy_fee = opp.buy_fee_bps / dec!(10000);
            let affordable = if buy_limit > Decimal::ZERO {
                inv.balance(&opp.buy_exchange, &quote, false)
                    / (buy_limit * (Decimal::ONE + buy_fee))
            } else {
                Decimal::ZERO
            };
            let sellable = inv.balance(&opp.sell_exchange, &base, true);
            requested = requested.min(affordable).min(sellable);
        }
        if requested <= Decimal::ZERO {
            stats.skipped_no_funds += 1;
            return;
        }
    }

    let buy_fill = simulate_taker_fill(buy_book, Side::Buy, requested, buy_limit);
    if buy_fill.is_empty() {
        stats.buy_misses += 1;
        return;
    }
    let bought = buy_fill.filled_quantity;

    // Try to sell at the slippage-limited price; if it can't fully fill,
    // model a market hedge against the recorded book.
    let sell_clean = simulate_taker_fill(sell_book, Side::Sell, bought, sell_limit);
    let (sell_fill, hedged) = if sell_clean.filled_quantity >= bought {
        (sell_clean, false)
    } else {
        (
            simulate_taker_fill(sell_book, Side::Sell, bought, Decimal::ZERO),
            true,
        )
    };

    let matched = bought.min(sell_fill.filled_quantity);
    if matched <= Decimal::ZERO {
        stats.sell_misses += 1;
        return;
    }

    let class = if hedged {
        FillClass::Hedged
    } else if matched < bought {
        FillClass::Partial
    } else {
        FillClass::Clean
    };
    record_fill(
        stats,
        inventory,
        &opp.symbol,
        &opp.buy_exchange,
        buy_fill.avg_price,
        opp.buy_fee_bps,
        &opp.sell_exchange,
        sell_fill.avg_price,
        opp.sell_fee_bps,
        // The buy leg acquired `bought`; the sell leg only moved
        // `sell_fill.filled_quantity`. Settling each on its real size leaves
        // the unsold `bought − sell` base as carried inventory on the buy venue.
        bought,
        sell_fill.filled_quantity,
        class,
    );
}

/// Settle a two-leg fill: optional inventory bookkeeping plus P&L and stat
/// counters. `buy_qty` / `sell_qty` are the base quantities each leg actually
/// filled — they can differ (a partial hedge or under-filled sell). Inventory
/// is settled on each leg's real quantity so the unmatched remainder is carried
/// as real inventory (at its cost basis) instead of silently vanishing;
/// realized P&L is booked only on the matched round-trip. `*_avg` are the
/// per-leg average prices and `*_fee_bps` the per-leg fees.
#[allow(clippy::too_many_arguments)]
fn record_fill(
    stats: &mut Stats,
    inventory: Option<&mut Inventory>,
    symbol: &Symbol,
    buy_venue: &ExchangeId,
    buy_avg: Decimal,
    buy_fee_bps: Decimal,
    sell_venue: &ExchangeId,
    sell_avg: Decimal,
    sell_fee_bps: Decimal,
    buy_qty: Decimal,
    sell_qty: Decimal,
    class: FillClass,
) {
    let buy_fee = buy_fee_bps / dec!(10000);
    let sell_fee = sell_fee_bps / dec!(10000);
    // Full cash flow on each leg — the buy paid for everything it bought, the
    // sell received proceeds for everything it sold, even when the two sizes
    // differ.
    let buy_cost = buy_qty * buy_avg * (Decimal::ONE + buy_fee);
    let sell_proceeds = sell_qty * sell_avg * (Decimal::ONE - sell_fee);
    // Realized P&L is the matched round-trip only; the unmatched base remains
    // on its venue as inventory carried at cost (recovered when a later trade
    // consumes it), not booked as an immediate gain/loss.
    let matched = buy_qty.min(sell_qty);
    let pnl = matched * (sell_avg * (Decimal::ONE - sell_fee) - buy_avg * (Decimal::ONE + buy_fee));
    let gross_edge_bps = if buy_avg > Decimal::ZERO {
        (sell_avg - buy_avg) / buy_avg * dec!(10000)
    } else {
        Decimal::ZERO
    };

    // Move inventory on each leg's real quantity: buy venue spends quote and
    // gains base; sell venue the reverse. When the quantities differ, the
    // difference correctly persists as base inventory on the over-filled side.
    if let Some(inv) = inventory {
        if let Some((base, quote)) = split_symbol(symbol) {
            inv.adjust(buy_venue, &quote, false, -buy_cost);
            inv.adjust(buy_venue, &base, true, buy_qty);
            inv.adjust(sell_venue, &base, true, -sell_qty);
            inv.adjust(sell_venue, &quote, false, sell_proceeds);
        }
    }

    stats.filled += 1;
    stats.net_pnl_quote += pnl;
    stats.gross_edge_bps_sum += gross_edge_bps;
    if pnl > Decimal::ZERO {
        stats.wins += 1;
    } else {
        stats.losses += 1;
    }
    match class {
        FillClass::Clean | FillClass::Maker => stats.clean_fills += 1,
        FillClass::Hedged => stats.hedged_fills += 1,
        FillClass::Partial => stats.partial_fills += 1,
    }
}

fn to_snapshot(event: &RecordedBook, exchange: &ExchangeId, symbol: &Symbol) -> OrderBookSnapshot {
    OrderBookSnapshot {
        exchange: exchange.clone(),
        symbol: symbol.clone(),
        bids: event
            .bids
            .iter()
            .map(|(price, quantity)| BookLevel {
                price: *price,
                quantity: *quantity,
            })
            .collect(),
        asks: event
            .asks
            .iter()
            .map(|(price, quantity)| BookLevel {
                price: *price,
                quantity: *quantity,
            })
            .collect(),
        observed_at: Instant::now(),
    }
}

/// Per-venue taker fee map in bps (rounded to i64), mirroring what `app.rs`
/// feeds the live strategy. Reads both real exchange venues and mocks.
fn build_fee_map(config: &BotConfig) -> HashMap<ExchangeId, i64> {
    let mut map = HashMap::new();
    for venue in &config.exchange_venues {
        map.insert(
            venue.id.clone(),
            venue.taker_fee_bps.round_dp(0).to_i64().unwrap_or_default(),
        );
    }
    for mock in &config.mock_exchanges {
        map.insert(
            mock.id.clone(),
            mock.taker_fee_bps.round_dp(0).to_i64().unwrap_or_default(),
        );
    }
    map
}

fn print_report(path: &str, span_ms: i64, snapshots: usize, bad_lines: u64, stats: &Stats) {
    let avg_edge = if stats.filled > 0 {
        stats.gross_edge_bps_sum / Decimal::from(stats.filled)
    } else {
        Decimal::ZERO
    };
    let win_rate = if stats.filled > 0 {
        Decimal::from(stats.wins) * dec!(100) / Decimal::from(stats.filled)
    } else {
        Decimal::ZERO
    };
    let span_s = span_ms as f64 / 1000.0;

    info!(net_pnl = %stats.net_pnl_quote.round_dp(4), filled = stats.filled, "backtest complete");

    println!("\n=========== BACKTEST REPORT ===========");
    println!("recording        : {path}");
    println!("snapshots        : {snapshots} ({bad_lines} unparseable)");
    println!("time span        : {span_s:.1}s");
    println!("---------------------------------------");
    println!("opportunities    : {}", stats.opportunities);
    println!("  skipped stale  : {}", stats.skipped_stale);
    println!("  skipped cooldn : {}", stats.skipped_cooldown);
    println!("  skipped funds  : {}", stats.skipped_no_funds);
    println!("  buy  missed    : {}", stats.buy_misses);
    println!("  sell missed    : {}", stats.sell_misses);
    println!("  maker expired  : {}", stats.maker_misses);
    println!("---------------------------------------");
    println!("filled trades    : {}", stats.filled);
    println!("  clean fills    : {}", stats.clean_fills);
    println!("  hedged (mkt)   : {}", stats.hedged_fills);
    println!("  partial fills  : {}", stats.partial_fills);
    println!("  maker fills    : {}", stats.maker_fills);
    println!("---------------------------------------");
    println!("wins / losses    : {} / {}", stats.wins, stats.losses);
    println!(
        "win rate         : {:.1}%",
        win_rate.to_f64().unwrap_or(0.0)
    );
    println!(
        "avg gross edge   : {:.2} bps",
        avg_edge.to_f64().unwrap_or(0.0)
    );
    println!("NET P&L (quote)  : {}", stats.net_pnl_quote.round_dp(4));
    println!("=======================================\n");
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::SymbolConfig;
    use crate::scoring::ScoringConfig;
    use crate::strategy::StrategyEngine;

    fn lvl(price: i64, qty: i64) -> (Decimal, Decimal) {
        (Decimal::from(price), Decimal::from(qty))
    }

    fn book(ex: &str, sym: &str, ts: i64, bid: (i64, i64), ask: (i64, i64)) -> RecordedBook {
        RecordedBook {
            ts_ms: ts,
            exchange: ex.to_string(),
            symbol: sym.to_string(),
            bids: vec![lvl(bid.0, bid.1)],
            asks: vec![lvl(ask.0, ask.1)],
        }
    }

    fn min_config() -> BotConfig {
        let mut config = BotConfig::demo();
        config.symbols = vec![SymbolConfig {
            symbol: Symbol::new("BTC/USDT"),
            min_edge_bps: dec!(1),
            max_quote_age: Duration::from_secs(3600),
            price_scale: 2,
            trade_size: dec!(1),
            trade_notional_usd: None,
            quantity_scale: 4,
            slippage_tolerance_bps: dec!(0),
        }];
        config.scoring = ScoringConfig {
            min_success_rate: dec!(0.4),
            min_expected_edge_bps: dec!(0),
            miss_penalty_bps: dec!(6),
            warmup_attempts: 5,
            require_breakeven_edge: false,
            min_fill_rate: dec!(0.10),
            skip_penalty_bps: Decimal::ZERO,
            stats_half_life_secs: 1800,
        };
        config
    }

    /// End-to-end: a recording where venue B's bid sits well above venue A's
    /// ask should produce a detected opportunity and a profitable simulated
    /// fill with positive net P&L.
    #[test]
    fn detects_and_fills_a_profitable_spread() {
        let mut config = min_config();
        // Two zero-fee venues so the gross spread survives to net P&L.
        config.mock_exchanges[0].id = ExchangeId::new("a");
        config.mock_exchanges[0].taker_fee_bps = dec!(0);
        config.mock_exchanges[1].id = ExchangeId::new("b");
        config.mock_exchanges[1].taker_fee_bps = dec!(0);
        config.mock_exchanges.truncate(2);

        // a: ask 10000 (we buy here); b: bid 10100 (we sell here). 100/10000 = 100 bps edge.
        let events = vec![
            book("a", "BTC/USDT", 0, (9990, 5), (10000, 5)),
            book("b", "BTC/USDT", 1, (10100, 5), (10110, 5)),
        ];

        let mut strategy = StrategyEngine::new(config.symbols.clone());
        strategy.set_cooldown(Duration::ZERO);
        let fees = build_fee_map(&config);
        let scoring = config.scoring.clone();
        let path_stats: HashMap<crate::domain::PathKey, PathStats> = HashMap::new();

        let mut books: HashMap<(ExchangeId, Symbol), OrderBookSnapshot> = HashMap::new();
        let mut stats = Stats::default();

        for event in &events {
            let ex = ExchangeId::new(&event.exchange);
            let sym = Symbol::new(&event.symbol);
            let snap = to_snapshot(event, &ex, &sym);
            let bid = snap.best_bid().unwrap();
            let ask = snap.best_ask().unwrap();
            books.insert((ex.clone(), sym.clone()), snap);
            let quote = Quote {
                exchange: ex,
                symbol: sym,
                best_bid: bid,
                best_ask: ask,
                bid_size: dec!(5),
                ask_size: dec!(5),
                observed_at: Instant::now(),
            };
            if let Some(opp) =
                strategy.on_market_event(MarketEvent { quote }, &fees, &path_stats, &scoring)
            {
                stats.opportunities += 1;
                simulate_trade(&opp, &books, &mut stats, None);
            }
        }

        assert_eq!(stats.opportunities, 1, "should detect exactly one edge");
        assert_eq!(stats.filled, 1, "the edge should fill");
        assert_eq!(stats.wins, 1);
        assert!(
            stats.net_pnl_quote > Decimal::ZERO,
            "net P&L should be positive"
        );
    }

    #[test]
    fn delayed_position_is_bought_then_sold_on_a_later_book() {
        let mut config = min_config();
        config.execution.delayed_exit = crate::config::DelayedExitConfig {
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
        };
        config.execution.breakeven_safety_bps = dec!(3);
        config.execution.max_hold_secs = 3600;
        config.execution.hold_stop_loss_bps = dec!(50);

        config.mock_exchanges[0].id = ExchangeId::new("fair-a");
        config.mock_exchanges[0].taker_fee_bps = dec!(25);
        config.mock_exchanges[1].id = ExchangeId::new("fair-b");
        config.mock_exchanges[1].taker_fee_bps = dec!(25);
        config.mock_exchanges[2].id = ExchangeId::new("cheap");
        config.mock_exchanges[2].taker_fee_bps = dec!(1);

        let mut replay = Replay::new(&config);
        replay.process(&book("fair-a", "BTC/USDT", 0, (9999, 10), (10001, 10)));
        replay.process(&book("fair-b", "BTC/USDT", 100, (9999, 10), (10001, 10)));
        for ts in [200, 300, 400] {
            replay.process(&book("cheap", "BTC/USDT", ts, (9949, 10), (9950, 10)));
        }
        assert_eq!(replay.delayed_positions.len(), 1);
        assert_eq!(replay.stats.filled, 0, "entry alone must not book profit");

        replay.process(&book("cheap", "BTC/USDT", 500, (10010, 10), (10011, 10)));
        assert!(replay.delayed_positions.is_empty());
        assert_eq!(replay.stats.filled, 1);
        assert_eq!(replay.stats.wins, 1);
        assert!(replay.stats.net_pnl_quote > Decimal::ZERO);
    }

    fn jsonl(events: &[RecordedBook]) -> Vec<u8> {
        let mut out = String::new();
        for event in events {
            out.push_str(&serde_json::to_string(event).unwrap());
            out.push('\n');
        }
        out.into_bytes()
    }

    /// A nearly-sorted stream (events arrive out of capture-time order) is
    /// released in strict ts order, and blank/garbage lines are tolerated.
    #[test]
    fn stream_ordered_releases_in_capture_time_order() {
        use std::io::Cursor;

        let events = vec![
            book("a", "BTC/USDT", 100, (1, 1), (2, 1)),
            book("a", "BTC/USDT", 50, (1, 1), (2, 1)), // earlier ts, later in file
            book("a", "BTC/USDT", 200, (1, 1), (2, 1)),
            book("a", "BTC/USDT", 150, (1, 1), (2, 1)),
        ];
        let mut bytes = jsonl(&events);
        bytes.extend_from_slice(b"\n"); // blank line
        bytes.extend_from_slice(b"{not valid json}\n"); // garbage line

        let mut seen = Vec::new();
        let summary = stream_ordered(Cursor::new(bytes), 1000, "test", |book| {
            seen.push(book.ts_ms)
        })
        .unwrap();

        assert_eq!(summary.snapshots, 4);
        assert_eq!(summary.bad_lines, 1);
        assert_eq!(summary.span_ms(), 150);
        assert_eq!(seen, vec![50, 100, 150, 200], "released in ts order");
    }

    /// A gzip recording round-trips: written with the same encoder the recorder
    /// uses, then read back transparently via `open_reader` by extension.
    #[test]
    fn open_reader_decompresses_gz_roundtrip() {
        use flate2::Compression;
        use flate2::write::GzEncoder;
        use std::io::{BufWriter, Write};

        let path = std::env::temp_dir().join("arb_backtest_gz_roundtrip.jsonl.gz");
        let path_str = path.to_str().unwrap().to_string();
        let events = vec![
            book("a", "BTC/USDT", 10, (1, 1), (2, 1)),
            book("a", "BTC/USDT", 20, (1, 1), (2, 1)),
        ];
        {
            let file = std::fs::File::create(&path).unwrap();
            let mut encoder = GzEncoder::new(BufWriter::new(file), Compression::default());
            encoder.write_all(&jsonl(&events)).unwrap();
            encoder.finish().unwrap();
        }

        let reader = open_reader(&path_str).unwrap();
        let mut seen = Vec::new();
        let summary = stream_ordered(reader, 0, &path_str, |book| seen.push(book.ts_ms)).unwrap();
        let _ = std::fs::remove_file(&path);

        assert_eq!(summary.snapshots, 2);
        assert_eq!(seen, vec![10, 20]);
    }

    /// Latency modeling: an edge that's real at detection but gone by the time
    /// the order lands fills against the drifted book — here a profitable spread
    /// becomes a hedged loss. The sibling test
    /// `detects_and_fills_a_profitable_spread` is the zero-delay baseline where
    /// the same initial edge is a win.
    #[test]
    fn latency_lets_the_edge_evaporate_before_the_fill() {
        let mut config = min_config();
        config.mock_exchanges[0].id = ExchangeId::new("a");
        config.mock_exchanges[0].taker_fee_bps = dec!(0);
        config.mock_exchanges[1].id = ExchangeId::new("b");
        config.mock_exchanges[1].taker_fee_bps = dec!(0);
        config.mock_exchanges.truncate(2);

        let mut replay = Replay::new(&config);
        // Mocks aren't in the latency map, so they use the (non-zero) default —
        // meaning fills defer rather than settling at detection time.
        assert!(replay.latency_for(&ExchangeId::new("a")) > 0);

        let events = vec![
            book("a", "BTC/USDT", 0, (9990, 5), (10000, 5)),
            // Edge appears at t=1: buy a@10000, sell b@10100 (~100 bps). The
            // fill is scheduled for t=1 + default latency.
            book("b", "BTC/USDT", 1, (10100, 5), (10110, 5)),
            // Before the order lands, b's bid collapses (ask kept above a's bid
            // so no reverse opportunity appears). The edge is gone.
            book("b", "BTC/USDT", 40, (9000, 5), (9995, 5)),
            // A tick past ready_ts triggers the deferred fill against the
            // drifted book.
            book("a", "BTC/USDT", 60, (9990, 5), (10000, 5)),
        ];
        for event in &events {
            replay.process(event);
        }
        replay.finish();

        assert_eq!(replay.stats.opportunities, 1, "edge detected once, at t=1");
        assert_eq!(
            replay.stats.filled, 1,
            "the in-flight order still completes"
        );
        assert_eq!(
            replay.stats.hedged_fills, 1,
            "sell can't make its limit → market hedge against the drifted bid"
        );
        assert_eq!(replay.stats.losses, 1);
        assert!(
            replay.stats.net_pnl_quote < Decimal::ZERO,
            "buy ~10000 then hedge the sell ~9000 is a loss"
        );
    }

    fn mk_opp(buy: &str, sell: &str, buy_price: i64, sell_price: i64, qty: i64) -> ArbOpportunity {
        ArbOpportunity {
            symbol: Symbol::new("BTC/USDT"),
            buy_exchange: ExchangeId::new(buy),
            sell_exchange: ExchangeId::new(sell),
            buy_price: Decimal::from(buy_price),
            sell_price: Decimal::from(sell_price),
            quantity: Decimal::from(qty),
            gross_spread_bps: Decimal::ZERO,
            net_edge_bps: Decimal::ZERO,
            slippage_tolerance_bps: Decimal::ZERO,
            buy_fee_bps: Decimal::ZERO,
            sell_fee_bps: Decimal::ZERO,
            max_quote_age: Duration::from_secs(3600),
            price_scale: 2,
            detected_at: Instant::now(),
            db_id: None,
            plan: ExecutionPlan::Taker,
        }
    }

    fn snap(ex: &str, bid: (i64, i64), ask: (i64, i64)) -> OrderBookSnapshot {
        to_snapshot(
            &book(ex, "BTC/USDT", 0, bid, ask),
            &ExchangeId::new(ex),
            &Symbol::new("BTC/USDT"),
        )
    }

    fn books_ab(
        a: OrderBookSnapshot,
        b: OrderBookSnapshot,
    ) -> HashMap<(ExchangeId, Symbol), OrderBookSnapshot> {
        let sym = Symbol::new("BTC/USDT");
        let mut books = HashMap::new();
        books.insert((ExchangeId::new("a"), sym.clone()), a);
        books.insert((ExchangeId::new("b"), sym), b);
        books
    }

    /// Inventory caps the trade to what the venues can fund: only quote for 5
    /// units on the buy venue → 5 fill (not the requested 10), and balances move.
    #[test]
    fn inventory_caps_trade_size_to_available_funds() {
        let opp = mk_opp("a", "b", 100, 110, 10);
        let books = books_ab(
            snap("a", (99, 100), (100, 100)),
            snap("b", (110, 100), (111, 100)),
        );
        // 500 quote on the buy venue affords 5 units at 100; plenty of base to sell.
        let mut inv = Inventory {
            seed_base: dec!(1000),
            seed_quote: dec!(500),
            balances: HashMap::new(),
        };
        let mut stats = Stats::default();

        simulate_trade(&opp, &books, &mut stats, Some(&mut inv));

        assert_eq!(stats.filled, 1);
        // 5 units * (110 - 100) spread, zero fees.
        assert_eq!(stats.net_pnl_quote, dec!(50));
        assert_eq!(
            inv.balance(&ExchangeId::new("a"), "USDT", false),
            Decimal::ZERO
        );
        assert_eq!(inv.balance(&ExchangeId::new("b"), "BTC", true), dec!(995));
    }

    /// With no quote on the buy venue the opportunity is skipped, not filled.
    #[test]
    fn inventory_skips_when_no_funds() {
        let opp = mk_opp("a", "b", 100, 110, 10);
        let books = books_ab(
            snap("a", (99, 100), (100, 100)),
            snap("b", (110, 100), (111, 100)),
        );
        let mut inv = Inventory {
            seed_base: dec!(1000),
            seed_quote: dec!(0),
            balances: HashMap::new(),
        };
        let mut stats = Stats::default();

        simulate_trade(&opp, &books, &mut stats, Some(&mut inv));

        assert_eq!(stats.filled, 0);
        assert_eq!(stats.skipped_no_funds, 1);
    }

    /// A resting maker buy fills once the venue's ask trades through its limit,
    /// then hedges as a taker sell — a profitable maker round trip.
    #[test]
    fn maker_fills_on_trade_through_then_hedges() {
        let config = min_config();
        let mut replay = Replay::new(&config);
        let sym = Symbol::new("BTC/USDT");
        // a's ask is at 100 (== our resting bid) → trade-through; b bids 110.
        replay.books.insert(
            (ExchangeId::new("a"), sym.clone()),
            snap("a", (99, 100), (100, 100)),
        );
        replay.books.insert(
            (ExchangeId::new("b"), sym),
            snap("b", (110, 100), (111, 100)),
        );
        replay.resting.push(RestingMaker {
            maker_leg: Side::Buy,
            maker_price: dec!(100),
            maker_venue: ExchangeId::new("a"),
            deadline_ts: 1000,
            opp: mk_opp("a", "b", 100, 110, 1),
        });

        replay.resolve_resting(10);

        assert_eq!(replay.stats.maker_fills, 1);
        assert_eq!(replay.stats.filled, 1);
        assert!(replay.resting.is_empty(), "filled maker leaves the book");
        assert_eq!(replay.stats.net_pnl_quote, dec!(10), "sold 110, bought 100");
    }

    /// A resting maker order the market never reaches expires at its TTL.
    #[test]
    fn maker_expires_when_never_traded_through() {
        let config = min_config();
        let mut replay = Replay::new(&config);
        let sym = Symbol::new("BTC/USDT");
        // a's ask stays at 200, well above the 100 resting bid → never fills.
        replay.books.insert(
            (ExchangeId::new("a"), sym.clone()),
            snap("a", (99, 100), (200, 100)),
        );
        replay.books.insert(
            (ExchangeId::new("b"), sym),
            snap("b", (110, 100), (111, 100)),
        );
        replay.resting.push(RestingMaker {
            maker_leg: Side::Buy,
            maker_price: dec!(100),
            maker_venue: ExchangeId::new("a"),
            deadline_ts: 50,
            opp: mk_opp("a", "b", 100, 110, 1),
        });

        replay.resolve_resting(10); // before TTL, no trade-through → still resting
        assert_eq!(replay.resting.len(), 1);
        assert_eq!(replay.stats.maker_misses, 0);

        replay.resolve_resting(100); // past TTL → expires
        assert!(replay.resting.is_empty());
        assert_eq!(replay.stats.maker_misses, 1);
        assert_eq!(replay.stats.filled, 0);
    }
}
