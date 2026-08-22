use crate::domain::{
    Balance, ExchangeId, FundingRate, MarketEvent, OrderAck, OrderBookSnapshot, OrderRequest,
    OrderState, Quote, RestingOrderAck, Symbol, TradingFees,
};
use crate::venue_filters::SymbolFilters;
use anyhow::{Result, anyhow};
use async_trait::async_trait;
use tokio::sync::mpsc;

#[async_trait]
pub trait Venue: Send + Sync {
    fn id(&self) -> &ExchangeId;
    fn fees(&self) -> &TradingFees;
    fn symbols(&self) -> &[Symbol];

    async fn stream_quotes(&self, tx: mpsc::Sender<MarketEvent>) -> Result<()>;
    async fn place_order(&self, order: OrderRequest) -> Result<OrderAck>;
    async fn balances(&self) -> Result<Vec<Balance>>;

    /// True when this venue trades a **derivative** market (perpetual futures,
    /// dated futures) rather than spot. An instant cross-venue arb against a
    /// derivative leg is not an arb at all: the price gap vs spot is the
    /// *basis* (compensated by funding), a "buy" opens a position instead of
    /// acquiring the asset, and the gap is only realized at convergence -
    /// booking it as completed round-trip profit repeatedly mints fake P&L.
    /// The aggregator therefore excludes derivative venues from instant
    /// taker/maker pairing (basis capture is the carry strategy's job).
    /// Defaults to spot.
    fn is_derivative(&self) -> bool {
        false
    }

    /// True when this venue is an **AMM** - a liquidity pool priced by a curve
    /// rather than an order book.
    ///
    /// Two things follow, and both are load-bearing: a pool can never be the
    /// resting leg of a maker-then-hedge trade, and a pool's unchanged price is
    /// not evidence of a stale feed. See
    /// [`crate::exchanges::traits::ExchangeType::is_amm`] for why each matters.
    /// Defaults to false, so only the pool adapters have to say otherwise.
    fn is_amm(&self) -> bool {
        false
    }

    /// Return the most recently observed top-of-book quote for `symbol` on
    /// this venue, sourced from the in-memory cache populated by the WS /
    /// polling stream. Returns `None` if the stream hasn't produced a quote
    /// yet. Used by the executor's pre-trade quote re-check to abort an
    /// opportunity whose backing price has moved beyond the slippage
    /// cushion since detection.
    fn latest_quote(&self, _symbol: &Symbol) -> Option<Quote> {
        None
    }

    /// Fetch the top `depth` levels of this venue's live L2 order book for
    /// `symbol`. Returns `None` when the underlying adapter doesn't support
    /// depth or the venue rejected the request. Consumed by the shadow /
    /// backtest fill simulator to walk the book for realistic slippage and
    /// partial fills - the real trading path doesn't need it.
    async fn order_book(&self, _symbol: &Symbol, _depth: u32) -> Option<OrderBookSnapshot> {
        None
    }

    /// Whether this venue can serve [`Self::order_book`] at all, as opposed
    /// to being able to serve it *right now*. `order_book` answers `None`
    /// for both, which is fine for the fill simulator (it just falls back to
    /// top-of-book) but not for a strategy that cannot function without
    /// depth: there, "this adapter has no depth endpoint" is a wiring fault
    /// the operator must see, while "the request failed" is a retry.
    fn supports_order_book(&self) -> bool {
        false
    }

    /// Fetch live trading filters (`stepSize`, `tickSize`, `minNotional`,
    /// `minQty`) for `symbol` from the underlying venue. Returns `None`
    /// when the adapter doesn't support filter fetching or the venue
    /// rejected the request - callers must then fall back to the
    /// family-based defaults in [`crate::config`].
    async fn get_symbol_filters(&self, _symbol: &Symbol) -> Option<SymbolFilters> {
        None
    }

    /// Fetch the current funding rate / mark / index for `symbol` on this
    /// venue, if it's a perpetual venue that reports one. Spot venues return
    /// `None` (the default). Polled by [`crate::funding::spawn_funding_poller`]
    /// and consumed by the cash-and-carry scorer.
    async fn funding_rate(&self, _symbol: &Symbol) -> Option<FundingRate> {
        None
    }

    /// Set leverage for `symbol` on a derivatives venue before opening the
    /// short-perp leg of a carry. Spot venues no-op (the default). Best-effort:
    /// the carry executor logs but does not abort if this fails, since the
    /// position size is set by quantity, not leverage.
    async fn set_leverage(&self, _symbol: &Symbol, _leverage: u32) -> Result<()> {
        Ok(())
    }

    /// Post a resting **post-only (maker)** limit order and return as soon
    /// as the venue accepts it - without waiting for a fill. Used by the
    /// maker-then-hedge path; the caller then polls [`Self::poll_order`]
    /// until the order fills, the book moves away, or a TTL expires, and
    /// cancels via [`Self::cancel_resting_order`]. The default
    /// implementation errors so taker-only adapters (and the mock) don't
    /// silently accept maker orders they can't honour.
    async fn place_resting_order(&self, _order: OrderRequest) -> Result<RestingOrderAck> {
        Err(anyhow!(
            "venue {} does not support resting (maker) orders",
            self.id()
        ))
    }

    /// Poll the current state of a previously-placed resting order. See
    /// [`OrderState`]. Defaults to an error for adapters without maker
    /// support.
    async fn poll_order(&self, _symbol: &Symbol, _order_id: &str) -> Result<OrderState> {
        Err(anyhow!(
            "venue {} does not support polling resting orders",
            self.id()
        ))
    }

    /// Cancel a resting order by id. Idempotent from the caller's point of
    /// view - a "not found / already gone" response should resolve to
    /// `Ok(())`. Defaults to an error for adapters without maker support.
    async fn cancel_resting_order(&self, _symbol: &Symbol, _order_id: &str) -> Result<()> {
        Err(anyhow!(
            "venue {} does not support cancelling resting orders",
            self.id()
        ))
    }
}
