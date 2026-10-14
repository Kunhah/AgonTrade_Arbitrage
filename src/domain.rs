use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use std::fmt;
use std::time::Instant;

#[derive(Debug, Clone, Eq, PartialEq, Ord, PartialOrd, Hash, Serialize, Deserialize)]
pub struct ExchangeId(pub String);

impl ExchangeId {
    pub fn new(value: impl Into<String>) -> Self {
        Self(value.into())
    }
}

impl fmt::Display for ExchangeId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

#[derive(Debug, Clone, Eq, PartialEq, Ord, PartialOrd, Hash, Serialize, Deserialize)]
pub struct Symbol(pub String);

impl Symbol {
    pub fn new(value: impl Into<String>) -> Self {
        Self(value.into())
    }
}

impl fmt::Display for Symbol {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

#[derive(Debug, Clone)]
pub struct Quote {
    pub exchange: ExchangeId,
    pub symbol: Symbol,
    pub best_bid: Decimal,
    pub best_ask: Decimal,
    pub bid_size: Decimal,
    pub ask_size: Decimal,
    pub observed_at: Instant,
}

/// One price level of an order book: the resting `quantity` (in base asset)
/// available at `price` (in quote currency). Used by the L2 fill simulator
/// to model realistic slippage - an order eats successively worse levels as
/// it consumes depth, instead of pretending the whole size fills at the
/// top-of-book price (which is the lie testnets tell).
#[derive(Debug, Clone)]
pub struct BookLevel {
    pub price: Decimal,
    pub quantity: Decimal,
}

/// A depth snapshot of a venue's order book for one symbol. `bids` are
/// sorted best-first (descending price); `asks` are sorted best-first
/// (ascending price). Populated by `Venue::order_book` (REST depth poll)
/// and consumed by the shadow / backtest fill simulator to walk the book.
#[derive(Debug, Clone)]
pub struct OrderBookSnapshot {
    pub exchange: ExchangeId,
    pub symbol: Symbol,
    pub bids: Vec<BookLevel>,
    pub asks: Vec<BookLevel>,
    pub observed_at: Instant,
}

impl OrderBookSnapshot {
    /// Best (highest) bid price, if the book has any bids.
    pub fn best_bid(&self) -> Option<Decimal> {
        self.bids.first().map(|level| level.price)
    }

    /// Best (lowest) ask price, if the book has any asks.
    pub fn best_ask(&self) -> Option<Decimal> {
        self.asks.first().map(|level| level.price)
    }
}

#[derive(Debug, Clone)]
pub struct TradingFees {
    pub taker_bps: Decimal,
    /// Maker fee in bps charged when an order rests on the book and is
    /// filled passively (post-only). Often far below `taker_bps` - and
    /// negative on venues that pay a maker rebate. The maker-then-hedge
    /// stablecoin path earns this rate on its resting leg instead of
    /// paying the taker rate, which is the whole reason stablecoin arb
    /// can clear fees at all. See [`ExecutionPlan::MakerThenHedge`].
    pub maker_bps: Decimal,
}

#[derive(Debug, Clone)]
pub struct MarketEvent {
    pub quote: Quote,
}

/// A funding-rate snapshot for one perpetual contract on one venue, as
/// observed by [`crate::venue::Venue::funding_rate`] and cached by
/// [`crate::funding::FundingCache`]. This is the foundation of the
/// cash-and-carry strategy: positive `rate` means longs pay shorts, so a
/// delta-neutral *long spot + short perp* position collects `rate` every
/// funding interval.
#[derive(Debug, Clone)]
pub struct FundingRate {
    pub exchange: ExchangeId,
    pub symbol: Symbol,
    /// Current (last realized / predicted) funding rate as a *fraction* per
    /// interval - e.g. `0.0001` = 1 bp paid each `interval_hours`. Positive:
    /// longs pay shorts. Negative: shorts pay longs.
    pub rate: Decimal,
    /// Funding interval in hours (Binance USDⓈ-M defaults to 8; some venues
    /// settle every 1 or 4). Needed to annualize the rate correctly.
    pub interval_hours: u32,
    /// Perp mark price and the underlying index (spot reference). Their gap
    /// is the *basis* the carry trade also captures/pays on entry & exit.
    pub mark_price: Decimal,
    pub index_price: Decimal,
    /// Epoch-ms of the next funding settlement (0 when the venue doesn't
    /// report it). Lets the scorer reason about time-to-next-payment.
    pub next_funding_time_ms: i64,
    pub observed_at: Instant,
}

impl FundingRate {
    /// Annualized funding as a fraction: `rate x intervals_per_day x 365`.
    /// Returns zero if `interval_hours` is zero (malformed venue data).
    pub fn apr(&self) -> Decimal {
        if self.interval_hours == 0 {
            return Decimal::ZERO;
        }
        let intervals_per_year = Decimal::from(24u32 * 365u32) / Decimal::from(self.interval_hours);
        self.rate * intervals_per_year
    }

    /// Annualized funding expressed in percent (e.g. `12.5` = 12.5% APR).
    pub fn apr_pct(&self) -> Decimal {
        self.apr() * Decimal::from(100u32)
    }

    /// Basis in bps: how far the perp mark sits above (+) or below (-) the
    /// spot index. `(mark - index) / index x 10_000`. Zero if index is zero.
    pub fn basis_bps(&self) -> Decimal {
        if self.index_price <= Decimal::ZERO {
            return Decimal::ZERO;
        }
        (self.mark_price - self.index_price) / self.index_price * Decimal::from(10_000u32)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Side {
    Buy,
    Sell,
}

#[derive(Debug, Clone)]
pub struct OrderRequest {
    pub symbol: Symbol,
    pub side: Side,
    pub quantity: Decimal,
    pub limit_price: Decimal,
}

#[derive(Debug, Clone)]
pub struct OrderAck {
    pub exchange: ExchangeId,
    pub symbol: Symbol,
    pub side: Side,
    pub quantity: Decimal,
    pub executed_price: Decimal,
}

/// Acknowledgement that a post-only (maker) order was accepted and is now
/// resting on the venue's book. Unlike [`OrderAck`] this carries no fill -
/// the maker path posts the order, returns immediately, and polls
/// [`Venue::poll_order`] until it fills, the book moves, or a TTL expires.
#[derive(Debug, Clone)]
pub struct RestingOrderAck {
    pub exchange: ExchangeId,
    pub order_id: String,
}

/// Terminal-ness of a resting order, as observed by a poll. `Open` means it
/// may still fill (possibly partially already); `Filled` means fully done;
/// `Closed` means the venue removed it (canceled/expired/rejected) and no
/// further fills are possible - `filled_quantity` then carries whatever
/// partial amount executed before it closed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OrderLifecycle {
    Open,
    Filled,
    Closed,
}

/// Snapshot of a resting order's state from [`Venue::poll_order`].
#[derive(Debug, Clone)]
pub struct OrderState {
    pub lifecycle: OrderLifecycle,
    /// Cumulative base-asset quantity filled so far.
    pub filled_quantity: Decimal,
    /// Average fill price across the filled quantity (0 when nothing filled).
    pub avg_price: Decimal,
}

/// How the executor should turn an opportunity into venue orders.
#[derive(Debug, Clone)]
pub enum ExecutionPlan {
    /// Classic cross-venue taker arb: fire an IOC buy then an IOC sell,
    /// both crossing the spread. The only style available before maker
    /// support and still the default for non-stablecoin profiles.
    Taker,
    /// Intentional single-leg volatile entry. The bounded held-position
    /// manager sells the acquired inventory later.
    BuyAndHold,
    /// Intentional stablecoin range entry: rest a post-only bid at a support
    /// wall and exit into the resistance above it. The bounded held-position
    /// manager owns the inventory until the target is reached (or a risk
    /// backstop fires).
    StablecoinRepeg {
        grid_levels: usize,
        wall_multiple: Decimal,
        min_wall_notional: Decimal,
        resting_ttl_secs: u64,
        /// How far under the entry reference a support may sit and still count
        /// as a grid level rather than a crash bid. There is no lower bound by
        /// design - see `select_live_grid_prices`.
        max_entry_discount_bps: Decimal,
        min_net_edge_bps: Decimal,
        /// How far this pair has actually travelled on this venue inside the
        /// aggregator's observation window, in bps.
        ///
        /// Carried so the executor can compare the move its exit *requires*
        /// against the move the market has been *making*. Those are different
        /// questions, and only the first is answered by the wall selector: a
        /// book can hold a support and a resistance 26 bps apart while the price
        /// moves 5 bps a day, and an entry against those walls is bought and
        /// never sold. Reported, never gated - the operator decides whether to
        /// trade a quiet pair.
        observed_range_bps: Decimal,
    },
    /// Stablecoin-style maker-then-hedge: rest a post-only order on one
    /// venue (earning the maker fee/rebate), and once it fills, hedge the
    /// filled quantity as a taker IOC on the opposite venue.
    MakerThenHedge {
        /// Which leg rests as the post-only maker:
        /// - `Buy`  -> rest a bid on `buy_exchange` at `maker_price`; on fill,
        ///   taker-sell-hedge on `sell_exchange`.
        /// - `Sell` -> rest an ask on `sell_exchange` at `maker_price`; on fill,
        ///   taker-buy-hedge on `buy_exchange`.
        maker_leg: Side,
        /// Resting limit price for the maker order.
        maker_price: Decimal,
    },
    /// Single-venue triangular cycle: three sequential taker IOCs on the same
    /// venue, each leg's filled output funding the next, returning to the
    /// starting (base) asset. Edge is the product of the three conversion
    /// rates minus the three taker fees. See [`TriangularLeg`].
    Triangular {
        /// The single venue all three legs trade on.
        venue: ExchangeId,
        /// The three legs in execution order (leg0 -> leg1 -> leg2), closing the
        /// cycle back to the base asset.
        legs: [TriangularLeg; 3],
    },
}

/// One leg of a triangular cycle. `limit_price` is the detection-time top-of-book
/// price the executor applies a slippage cushion to; `side` is whether this leg
/// buys or sells the pair to move the cycle forward.
#[derive(Debug, Clone)]
pub struct TriangularLeg {
    pub symbol: Symbol,
    pub side: Side,
    pub limit_price: Decimal,
    pub fee_bps: Decimal,
}

#[derive(Debug, Clone)]
pub struct Balance {
    pub asset: String,
    pub free: Decimal,
}

#[derive(Debug, Clone)]
pub struct ArbOpportunity {
    pub symbol: Symbol,
    pub buy_exchange: ExchangeId,
    pub sell_exchange: ExchangeId,
    pub buy_price: Decimal,
    pub sell_price: Decimal,
    pub quantity: Decimal,
    pub gross_spread_bps: Decimal,
    pub net_edge_bps: Decimal,
    /// Per-symbol slippage cushion the executor adds to the IOC limit price
    /// on each leg. Carried on the opportunity so executors don't need a
    /// reference back to `SymbolConfig`.
    pub slippage_tolerance_bps: Decimal,
    /// Per-leg taker fee in bps for the venues involved. Captured at
    /// opportunity-detection time from the fees map so the executor can
    /// stamp them onto the trade row without needing a second lookup -
    /// the dashboard uses these to compute "realized edge after fees"
    /// (the bps figure that actually tells you if the trade made money).
    pub buy_fee_bps: Decimal,
    pub sell_fee_bps: Decimal,
    /// Combined gas cost of both legs, in bps against this trade's notional.
    /// Zero for a pure-CEX pair; non-zero whenever either leg is an on-chain
    /// swap.
    ///
    /// Carried for the same reason as the fee fields, and for one more: gas is
    /// a **realized cost**, not just a gate input. The aggregator has always
    /// subtracted it when deciding whether to trade, but the executor computed
    /// `realized_edge_bps` from fees alone - so every completed DEX trade
    /// booked a profit that quietly ignored what the swap actually cost to
    /// land. On an L2 that overstates P&L by a fraction of a bp per fill; on
    /// mainnet it can invert the sign of the trade. The dashboard, the risk
    /// controller's daily-loss budget and the route scorer all read that
    /// number, so all three were being told the same flattering lie.
    pub gas_cost_bps: Decimal,
    /// Per-symbol freshness ceiling (carried from `SymbolConfig::max_quote_age`).
    /// The executor re-checks `detected_at.elapsed() <= max_quote_age` before
    /// placing the first leg, so opportunities that sat in the queue too
    /// long abort cleanly instead of being sent against stale prices.
    pub max_quote_age: std::time::Duration,
    /// Decimal places to round limit prices to before sending them to the
    /// venue. Matches Binance's PRICE_FILTER `tickSize` (10^-price_scale) and
    /// OKX's tick size. Without rounding, slippage multiplication produces
    /// fractional prices that exceed the venue filters (e.g. Binance error
    /// -1111: "Parameter 'price' has too much precision").
    pub price_scale: u32,
    pub detected_at: Instant,
    /// Server-assigned id from the `opportunities` table. Set by `app.rs`
    /// after the opportunity is persisted, so the downstream trade row can
    /// link back to it. None for ephemeral / demo runs.
    pub db_id: Option<i64>,
    /// How the executor should realize this opportunity. `Taker` for the
    /// classic cross-venue IOC pair; `MakerThenHedge` for the stablecoin
    /// maker path. The strategy decides at detection time based on the
    /// profile's execution style and which structure clears fees.
    pub plan: ExecutionPlan,
}

#[derive(Debug, Clone, Eq, PartialEq, Hash)]
pub struct PathKey {
    pub symbol: Symbol,
    pub buy_exchange: ExchangeId,
    pub sell_exchange: ExchangeId,
}

#[derive(Debug, Clone)]
pub struct ExecutionReport {
    pub opportunity: ArbOpportunity,
    pub buy: OrderAck,
    pub sell: OrderAck,
    pub realized_edge_bps: Decimal,
    pub status: ExecutionStatus,
    /// If a leg was rejected and replaced with a hedge fill (the
    /// `BuyOnlyHedged` / `SellOnlyHedged` path), this carries the original
    /// rejection message from the venue so the dashboard can show *why* the
    /// hedge was needed. `None` for clean `Success`.
    pub failure_reason: Option<String>,
}

#[derive(Debug, Clone, Copy)]
pub enum ExecutionStatus {
    Success,
    BuyOnlyHedged,
    SellOnlyHedged,
    /// Buy leg filled but the sell leg was rejected, and the operator
    /// configured the bot to *hold* the position rather than hedge it
    /// back at a worse price. The asset stays on the buy venue as
    /// inventory the next opportunity (in the opposite direction) can
    /// naturally consume.
    BuyOnlyHeld,
    /// IOC order was placed and accepted but didn't fill - typically
    /// because the book moved away in the 50-200ms between detection and
    /// arrival. Distinct from `Failed` because the bot did its job: no
    /// position was opened, no money was risked, the market just moved.
    Skipped,
    Failed,
}

/// Prefix marking a skip the market had no part in: the bot is wired such
/// that this trade is impossible, and every future attempt on this route
/// ends the same way no matter what prices do.
///
/// An ordinary skip is honest evidence about a route - "we asked, the market
/// didn't come to us". A misconfiguration is evidence about *us*, and
/// letting it flow into route scoring produces the worst kind of wrong
/// answer: the dashboard reports the route as losing, which reads as a
/// market verdict and hides the actual fault. Match with
/// [`is_blocking_misconfiguration`] rather than on the literal; the
/// dashboard branches on the same marker to show an error instead of the
/// routine no-fill explanation.
pub const MISCONFIGURED_SKIP_PREFIX: &str = "configuration error:";

/// True when `reason` describes a wiring fault rather than a market outcome.
pub fn is_blocking_misconfiguration(reason: &str) -> bool {
    reason.starts_with(MISCONFIGURED_SKIP_PREFIX)
}

/// Prefix marking an opportunity the bot refused before placing anything:
/// a risk limit, the kill switch, or the live-mode gate.
///
/// Like a misconfiguration, this is evidence about *us*, not the route. A
/// daily-loss halt rejects every opportunity on every route; scored as
/// failures, those rejections would bury the routes that were fine and keep
/// them buried after the halt lifts. Match with [`is_risk_gate_rejection`].
pub const RISK_GATE_PREFIX: &str = "risk gate:";

/// True when `reason` describes a pre-trade refusal rather than an attempt.
pub fn is_risk_gate_rejection(reason: &str) -> bool {
    reason.starts_with(RISK_GATE_PREFIX)
}

/// Whether a feedback row records an attempt that touched the market. False
/// for wiring faults and risk-gate refusals, which must not move route
/// statistics or attempt counters.
pub fn is_market_evidence(feedback: &ExecutionFeedback) -> bool {
    !feedback
        .trade
        .failure_reason
        .as_deref()
        .is_some_and(|reason| {
            is_blocking_misconfiguration(reason) || is_risk_gate_rejection(reason)
        })
}

#[derive(Debug, Clone)]
pub struct ExecutionFeedback {
    pub path: PathKey,
    pub status: ExecutionStatus,
    pub realized_edge_bps: Option<Decimal>,
    /// Full per-execution facts for persistence. Always populated; the
    /// executed_price fields are None when the corresponding leg failed.
    pub trade: TradeDetails,
}

#[derive(Debug, Clone)]
pub struct TradeDetails {
    pub opportunity_id: Option<i64>,
    pub buy_price: Decimal,
    pub sell_price: Decimal,
    pub buy_executed_price: Option<Decimal>,
    pub sell_executed_price: Option<Decimal>,
    pub quantity: Decimal,
    pub expected_edge_bps: Decimal,
    /// Per-leg taker fee in bps, captured at execution time from each
    /// venue's `taker_fee_bps`. Used by the dashboard to show "realized
    /// edge after fees" - the bps figure that actually tells the operator
    /// whether a trade made money (positive net) or lost money (negative).
    pub buy_fee_bps: Decimal,
    pub sell_fee_bps: Decimal,
    /// Exchange / venue error message when a leg was rejected. Populated for
    /// `Failed` and `BuyOnlyHedged` outcomes (in the BuyOnlyHedged case it
    /// describes why the sell leg was rejected, since the buy leg filled).
    /// `None` for successful trades and stale-skip aborts.
    pub failure_reason: Option<String>,
}
