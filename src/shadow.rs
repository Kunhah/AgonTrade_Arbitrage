//! Shadow (paper) trading venue.
//!
//! Wraps a *real* [`Venue`] so the bot consumes genuine live mainnet market
//! data - real quotes, real order-book depth - but **never places a real
//! order**. Every `place_order` is intercepted and filled against the real
//! L2 book via [`crate::fill_sim`], producing a synthetic [`OrderAck`] whose
//! price reflects honest slippage and whose quantity reflects honest partial
//! fills. The rest of the pipeline (strategy, executor, P&L, persistence) runs
//! unchanged, so the recorded "realized edge" is the truest read on whether
//! the strategy actually makes money - short of risking real capital.
//!
//! This closes the gap testnets can't: testnet books are synthetic and shallow
//! and fill your whole size at the touch. Shadow mode fills you against the
//! same book everyone else is trading into right now.
//!
//! Balances are simulated (seeded generously) so shadow mode runs with no API
//! keys and no real funds. The maker path is approximated: a resting order is
//! considered filled once the real market trades through its limit price.

use crate::domain::{
    Balance, ExchangeId, FundingRate, MarketEvent, OrderAck, OrderBookSnapshot, OrderLifecycle,
    OrderRequest, OrderState, Quote, RestingOrderAck, Side, Symbol, TradingFees,
};
use crate::fill_sim::simulate_taker_fill;
use crate::venue::Venue;
use crate::venue_filters::SymbolFilters;
use anyhow::{Result, anyhow};
use async_trait::async_trait;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};
use tokio::sync::mpsc;
use tracing::info;

/// How many L2 levels to pull when simulating a fill. Deep enough that
/// realistic arb sizes walk several levels (so slippage shows up) without
/// fetching the whole book on every order.
const SHADOW_BOOK_DEPTH: u32 = 50;

/// Starting simulated free balance for every asset the venue trades. Large
/// enough that shadow runs are never gated by inventory - the point is to
/// measure edge, not to model capital constraints (yet).
const SHADOW_SEED_BALANCE: Decimal = dec!(1_000_000);

/// Minimum time a maker order must rest before it can fill. A real post-only
/// order lands at the *back* of the FIFO queue at its level; flow has to chew
/// through everything ahead of it before reaching us. Filling on the very first
/// poll (as the old model did - whole size, instantly, at the limit) is the
/// optimism that let a persistent cross-venue gap be "harvested" every few
/// seconds in full size. Requiring a dwell models that queue latency: combined
/// with the latency already applied at placement, an order can't fill until
/// it's plausibly reached the front. Sized well under the default
/// `maker_resting_ttl_ms` (3 s) so genuine fills still land inside the TTL.
const MAKER_FILL_DWELL: Duration = Duration::from_millis(500);

#[derive(Debug, Clone)]
struct RestingSim {
    symbol: Symbol,
    side: Side,
    price: Decimal,
    quantity: Decimal,
    /// When the order reached the book (post-latency). The dwell gate measures
    /// queue time from here - see [`MAKER_FILL_DWELL`].
    placed_at: Instant,
    /// The real touch (best bid / best ask) at the instant the order was
    /// placed. The "traded-through" fill test measures an adverse move *from
    /// here*, NOT from `price`. This matters when the order is posted inside
    /// the spread for queue priority (`maker_improve_ticks`): such an order
    /// rests *above* the bid (buy) / *below* the ask (sell), so comparing the
    /// live touch to `price` would read as "already traded through" the instant
    /// it's posted and fill it for free. Anchoring on the touch-at-placement
    /// keeps the fill honest - it only triggers on a genuine adverse move of
    /// the market from where it was when we joined. `None` when the book wasn't
    /// available at placement (falls back to `price`).
    bid_at_placement: Option<Decimal>,
    ask_at_placement: Option<Decimal>,
}

/// A [`Venue`] decorator that simulates fills against the wrapped venue's real
/// order book instead of sending orders to the exchange.
pub struct ShadowVenue {
    inner: Arc<dyn Venue>,
    balances: Mutex<HashMap<String, Decimal>>,
    resting: Mutex<HashMap<String, RestingSim>>,
    next_id: AtomicU64,
    /// Simulated round-trip latency applied before every fill, so the order
    /// fills against the book *after* it would have reached the exchange.
    latency: Duration,
}

impl ShadowVenue {
    /// Wrap `inner` in a shadow layer. Seeds simulated balances for every
    /// asset appearing in the venue's configured symbols. `latency` is the
    /// simulated round trip applied before each fill (see [`Self::latency`]).
    pub fn wrap(inner: Arc<dyn Venue>, latency: Duration) -> Arc<dyn Venue> {
        let mut balances = HashMap::new();
        for symbol in inner.symbols() {
            if let Some((base, quote)) = symbol.0.split_once('/') {
                balances.insert(base.to_uppercase(), SHADOW_SEED_BALANCE);
                balances.insert(quote.to_uppercase(), SHADOW_SEED_BALANCE);
            }
        }
        Arc::new(Self {
            inner,
            balances: Mutex::new(balances),
            resting: Mutex::new(HashMap::new()),
            next_id: AtomicU64::new(1),
            latency,
        })
    }

    /// Sleep for the configured simulated latency. No-op when zero so the
    /// fast path (and unit tests) don't pay scheduler overhead.
    async fn simulate_latency(&self) {
        if !self.latency.is_zero() {
            tokio::time::sleep(self.latency).await;
        }
    }

    /// Best-effort real order book for `symbol`. Prefers full L2 depth; falls
    /// back to a single-level book synthesized from the cached top-of-book
    /// quote when the venue can't serve depth (so shadow still runs, just with
    /// size capped at the touch and no multi-level slippage).
    async fn fetch_book(&self, symbol: &Symbol) -> Option<OrderBookSnapshot> {
        if let Some(book) = self.inner.order_book(symbol, SHADOW_BOOK_DEPTH).await {
            return Some(book);
        }
        let quote = self.inner.latest_quote(symbol)?;
        Some(OrderBookSnapshot {
            exchange: self.inner.id().clone(),
            symbol: symbol.clone(),
            bids: vec![crate::domain::BookLevel {
                price: quote.best_bid,
                quantity: quote.bid_size,
            }],
            asks: vec![crate::domain::BookLevel {
                price: quote.best_ask,
                quantity: quote.ask_size,
            }],
            observed_at: quote.observed_at,
        })
    }

    /// Current touch and displayed depth for the maker fill check, from the
    /// cached quote first, then the live book. Returns
    /// `(best_bid, best_ask, bid_size, ask_size)`; the sizes cap how much a
    /// resting order can fill at its level (see [`Self::poll_order`]).
    async fn touch(&self, symbol: &Symbol) -> Option<(Decimal, Decimal, Decimal, Decimal)> {
        if let Some(quote) = self.inner.latest_quote(symbol) {
            return Some((
                quote.best_bid,
                quote.best_ask,
                quote.bid_size,
                quote.ask_size,
            ));
        }
        let book = self.inner.order_book(symbol, 1).await?;
        let bid = book.bids.first()?;
        let ask = book.asks.first()?;
        Some((bid.price, ask.price, bid.quantity, ask.quantity))
    }
}

#[async_trait]
impl Venue for ShadowVenue {
    fn id(&self) -> &ExchangeId {
        self.inner.id()
    }

    fn fees(&self) -> &TradingFees {
        self.inner.fees()
    }

    fn symbols(&self) -> &[Symbol] {
        self.inner.symbols()
    }

    fn is_derivative(&self) -> bool {
        // Market kind is a property of the wrapped venue, not of the fill
        // simulation - pass through so paper mode gates perp legs exactly
        // like live mode.
        self.inner.is_derivative()
    }

    fn is_amm(&self) -> bool {
        // Same reasoning as `is_derivative`: what kind of venue this is is a
        // fact about the venue, not about who is simulating the fill. Passing
        // it through is what stops paper mode from reporting maker fills on a
        // pool that live mode would refuse to rest on - the paper run would
        // otherwise look profitable for a reason live trading could never
        // reproduce.
        self.inner.is_amm()
    }

    async fn stream_quotes(&self, tx: mpsc::Sender<MarketEvent>) -> Result<()> {
        // Real market data flows through untouched - that's the whole point.
        self.inner.stream_quotes(tx).await
    }

    fn latest_quote(&self, symbol: &Symbol) -> Option<Quote> {
        self.inner.latest_quote(symbol)
    }

    async fn order_book(&self, symbol: &Symbol, depth: u32) -> Option<OrderBookSnapshot> {
        self.inner.order_book(symbol, depth).await
    }

    fn supports_order_book(&self) -> bool {
        // Depth support is a property of the wrapped adapter. Paper mode must
        // not look more capable than live mode, or the operator proves a
        // strategy in simulation that cannot run once the money is real.
        self.inner.supports_order_book()
    }

    async fn get_symbol_filters(&self, symbol: &Symbol) -> Option<SymbolFilters> {
        self.inner.get_symbol_filters(symbol).await
    }

    async fn funding_rate(&self, symbol: &Symbol) -> Option<FundingRate> {
        // Funding rate is real market data - pass through to the wrapped
        // venue unchanged (shadow mode only simulates *fills*, not prices).
        self.inner.funding_rate(symbol).await
    }

    async fn set_leverage(&self, _symbol: &Symbol, _leverage: u32) -> Result<()> {
        // No real venue call in shadow mode - leverage only affects margin,
        // which the simulated book doesn't model. Treat as a successful no-op.
        Ok(())
    }

    async fn place_order(&self, order: OrderRequest) -> Result<OrderAck> {
        // Wait the configured round-trip latency first, then read the book, so the
        // snapshot we fill against reflects where the market is by the time the order
        // lands. Filling the pre-latency snapshot is the optimism that makes paper lie.
        let submitted_at = Instant::now();
        self.simulate_latency().await;
        let book = self.fetch_book(&order.symbol).await.ok_or_else(|| {
            anyhow!(
                "shadow: no market data for {} on {} - cannot simulate fill",
                order.symbol,
                self.inner.id()
            )
        })?;

        let fill = simulate_taker_fill(&book, order.side, order.quantity, order.limit_price);
        if fill.is_empty() {
            // Mirror a real IOC zero-fill so the executor classifies it as a Skip rather
            // than a hard failure. The status=Canceled sentinel is what is_iocs_zero_fill_miss
            // keys on, so keep it in the message verbatim. The reason also carries where the
            // book landed after the latency, turning "didn't cross" into an actionable
            // "the edge evaporated in N ms".
            //
            // Report the *measured* submit->snapshot gap, not the configured latency:
            // the real detect-to-fill window is that latency plus the depth fetch's own
            // round trip, and quoting only the former makes an ordinary few-hundred-ms
            // REST hop read as a violent move inside 50 ms.
            let touch = match order.side {
                Side::Buy => book.best_ask(),
                Side::Sell => book.best_bid(),
            };
            let movement = match touch {
                Some(px) if order.limit_price > Decimal::ZERO => {
                    let gap_bps = ((px - order.limit_price) / order.limit_price
                        * Decimal::from(10_000))
                    .round_dp(2);
                    format!(
                        " {:?} touch had moved to {} ({} bps past our limit) over the {}ms detect-to-fill window ({}ms simulated latency + depth fetch);",
                        order.side,
                        px,
                        gap_bps,
                        submitted_at.elapsed().as_millis(),
                        self.latency.as_millis(),
                    )
                }
                _ => String::new(),
            };
            return Err(anyhow!(
                "shadow {}: IOC did not cross the book - limit {} didn't reach {:?} depth;{} (status=Canceled, id=SHADOW)",
                self.inner.id(),
                order.limit_price,
                order.side,
                movement,
            ));
        }

        info!(
            venue = %self.inner.id(),
            symbol = %order.symbol,
            side = ?order.side,
            requested = %order.quantity,
            filled = %fill.filled_quantity,
            avg_price = %fill.avg_price,
            limit = %order.limit_price,
            "shadow fill simulated against real L2 book"
        );

        Ok(OrderAck {
            exchange: self.inner.id().clone(),
            symbol: order.symbol,
            side: order.side,
            quantity: fill.filled_quantity,
            executed_price: fill.avg_price,
        })
    }

    async fn balances(&self) -> Result<Vec<Balance>> {
        let guard = self
            .balances
            .lock()
            .map_err(|_| anyhow!("shadow balances mutex poisoned"))?;
        Ok(guard
            .iter()
            .map(|(asset, free)| Balance {
                asset: asset.clone(),
                free: *free,
            })
            .collect())
    }

    async fn place_resting_order(&self, order: OrderRequest) -> Result<RestingOrderAck> {
        // Same round-trip delay as taker orders: the maker order isn't actually
        // resting on the book until it reaches the exchange.
        self.simulate_latency().await;
        // Snapshot the touch as the order joins the book so the fill test can
        // measure an adverse move *from here* rather than from our (possibly
        // inside-the-spread) limit price. See `RestingSim::bid_at_placement`.
        let (bid_at_placement, ask_at_placement) = match self.touch(&order.symbol).await {
            Some((bid, ask, _, _)) => (Some(bid), Some(ask)),
            None => (None, None),
        };
        let id = format!("SHADOW-{}", self.next_id.fetch_add(1, Ordering::Relaxed));
        self.resting
            .lock()
            .map_err(|_| anyhow!("shadow resting mutex poisoned"))?
            .insert(
                id.clone(),
                RestingSim {
                    symbol: order.symbol.clone(),
                    side: order.side,
                    price: order.limit_price,
                    quantity: order.quantity,
                    placed_at: Instant::now(),
                    bid_at_placement,
                    ask_at_placement,
                },
            );
        Ok(RestingOrderAck {
            exchange: self.inner.id().clone(),
            order_id: id,
        })
    }

    async fn poll_order(&self, _symbol: &Symbol, order_id: &str) -> Result<OrderState> {
        let resting = {
            let guard = self
                .resting
                .lock()
                .map_err(|_| anyhow!("shadow resting mutex poisoned"))?;
            guard.get(order_id).cloned()
        };
        let Some(resting) = resting else {
            // Unknown id -> treat as gone (canceled/expired) with no fill.
            return Ok(OrderState {
                lifecycle: OrderLifecycle::Closed,
                filled_quantity: Decimal::ZERO,
                avg_price: Decimal::ZERO,
            });
        };

        let unfilled = || {
            Ok(OrderState {
                lifecycle: OrderLifecycle::Open,
                filled_quantity: Decimal::ZERO,
                avg_price: Decimal::ZERO,
            })
        };

        // Queue latency: a post-only order lands at the back of the FIFO queue, so it
        // can't fill until it reaches the front. Until the dwell elapses it stays
        // open-but-unfilled, which stops a persistent gap being harvested in full size
        // on the first poll.
        if resting.placed_at.elapsed() < MAKER_FILL_DWELL {
            return unfilled();
        }

        // A resting maker order fills once the market trades through its level, modelled
        // two ways: a hard cross, or the price trading through the level we joined (for a
        // BUY, the best bid falling below where it was at placement means the bid we
        // rested behind was consumed).
        //
        // The trade-through is measured against the touch AT PLACEMENT, not our limit.
        // They're equal for an at-touch order, but an order posted inside the spread for
        // queue priority would read as already-traded-through the instant it's posted,
        // filling for free every dwell.
        //
        // This deliberately fills on the adverse move, the honest model of maker adverse
        // selection. A flat book never makes that move, so a stablecoin maker legitimately
        // keeps expiring unfilled.
        let Some((best_bid, best_ask, bid_size, ask_size)) = self.touch(&resting.symbol).await
        else {
            return unfilled();
        };
        // Fall back to the limit price when the placement touch is unknown - that
        // reproduces the original at-touch behaviour.
        let bid_ref = resting.bid_at_placement.unwrap_or(resting.price);
        let ask_ref = resting.ask_at_placement.unwrap_or(resting.price);
        let filled = match resting.side {
            Side::Buy => best_ask <= resting.price || best_bid < bid_ref,
            Side::Sell => best_bid >= resting.price || best_ask > ask_ref,
        };
        if !filled {
            return unfilled();
        }

        // Cap the fill at the liquidity displayed on our side of the touch rather than
        // filling the whole size regardless of depth. Oversized orders come back as
        // partials, and this only ever reduces the fill versus the old whole-size model.
        let available = match resting.side {
            Side::Buy => bid_size,
            Side::Sell => ask_size,
        };
        let fill_qty = resting.quantity.min(available.max(Decimal::ZERO));
        if fill_qty <= Decimal::ZERO {
            // The crossing level shows no depth to transact against yet.
            return unfilled();
        }
        let lifecycle = if fill_qty >= resting.quantity {
            OrderLifecycle::Filled
        } else {
            OrderLifecycle::Open
        };
        Ok(OrderState {
            lifecycle,
            filled_quantity: fill_qty,
            avg_price: resting.price,
        })
    }

    async fn cancel_resting_order(&self, _symbol: &Symbol, order_id: &str) -> Result<()> {
        self.resting
            .lock()
            .map_err(|_| anyhow!("shadow resting mutex poisoned"))?
            .remove(order_id);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::domain::BookLevel;
    use std::time::Instant;

    /// Minimal stub venue that serves a fixed L2 book - enough to exercise
    /// the shadow decorator's fill simulation and error sentinels.
    struct StubVenue {
        id: ExchangeId,
        fees: TradingFees,
        symbols: Vec<Symbol>,
        book: OrderBookSnapshot,
    }

    #[async_trait]
    impl Venue for StubVenue {
        fn id(&self) -> &ExchangeId {
            &self.id
        }
        fn fees(&self) -> &TradingFees {
            &self.fees
        }
        fn symbols(&self) -> &[Symbol] {
            &self.symbols
        }
        async fn stream_quotes(&self, _tx: mpsc::Sender<MarketEvent>) -> Result<()> {
            Ok(())
        }
        async fn place_order(&self, _order: OrderRequest) -> Result<OrderAck> {
            Err(anyhow!(
                "stub: real place_order must never be called in shadow mode"
            ))
        }
        async fn balances(&self) -> Result<Vec<Balance>> {
            Ok(vec![])
        }
        fn supports_order_book(&self) -> bool {
            true
        }
        async fn order_book(&self, _symbol: &Symbol, _depth: u32) -> Option<OrderBookSnapshot> {
            Some(self.book.clone())
        }
    }

    fn stub(symbol: &str) -> Arc<dyn Venue> {
        let sym = Symbol::new(symbol);
        Arc::new(StubVenue {
            id: ExchangeId::new("stub"),
            fees: TradingFees {
                taker_bps: dec!(10),
                maker_bps: dec!(2),
            },
            symbols: vec![sym.clone()],
            book: OrderBookSnapshot {
                exchange: ExchangeId::new("stub"),
                symbol: sym,
                bids: vec![
                    BookLevel {
                        price: dec!(99),
                        quantity: dec!(4),
                    },
                    BookLevel {
                        price: dec!(98),
                        quantity: dec!(6),
                    },
                ],
                asks: vec![
                    BookLevel {
                        price: dec!(100),
                        quantity: dec!(4),
                    },
                    BookLevel {
                        price: dec!(101),
                        quantity: dec!(6),
                    },
                ],
                observed_at: Instant::now(),
            },
        })
    }

    #[tokio::test]
    async fn buy_simulates_vwap_against_real_book() {
        let shadow = ShadowVenue::wrap(stub("BTC/USDT"), Duration::ZERO);
        let ack = shadow
            .place_order(OrderRequest {
                symbol: Symbol::new("BTC/USDT"),
                side: Side::Buy,
                quantity: dec!(10),
                limit_price: dec!(101),
            })
            .await
            .expect("fill");
        assert_eq!(ack.quantity, dec!(10));
        assert_eq!(ack.executed_price, dec!(100.6)); // (4*100 + 6*101)/10
    }

    #[tokio::test]
    async fn zero_fill_reports_canceled_sentinel_for_skip_classification() {
        let shadow = ShadowVenue::wrap(stub("BTC/USDT"), Duration::ZERO);
        let err = shadow
            .place_order(OrderRequest {
                symbol: Symbol::new("BTC/USDT"),
                side: Side::Buy,
                quantity: dec!(1),
                limit_price: dec!(99), // below best ask -> no cross
            })
            .await
            .expect_err("should miss");
        // The executor reclassifies these as Skipped, not Failed.
        assert!(err.to_string().contains("status=Canceled"), "got: {err}");
    }

    #[tokio::test]
    async fn seeds_simulated_balances_for_both_assets() {
        let shadow = ShadowVenue::wrap(stub("ETH/USDT"), Duration::ZERO);
        let balances = shadow.balances().await.expect("balances");
        let assets: Vec<_> = balances.iter().map(|b| b.asset.as_str()).collect();
        assert!(assets.contains(&"ETH"));
        assert!(assets.contains(&"USDT"));
        assert!(balances.iter().all(|b| b.free > dec!(0)));
    }

    /// Just past the dwell gate, with a little slack for scheduler jitter.
    async fn wait_out_dwell() {
        tokio::time::sleep(super::MAKER_FILL_DWELL + Duration::from_millis(50)).await;
    }

    #[tokio::test]
    async fn resting_buy_does_not_fill_before_the_dwell_elapses() {
        let shadow = ShadowVenue::wrap(stub("BTC/USDT"), Duration::ZERO);
        // Buy at 100 with the ask at 100 - crossable immediately - but the
        // order has only just landed, so the dwell gate keeps it open.
        let ack = shadow
            .place_resting_order(OrderRequest {
                symbol: Symbol::new("BTC/USDT"),
                side: Side::Buy,
                quantity: dec!(2),
                limit_price: dec!(100),
            })
            .await
            .expect("rest");
        let immediate = shadow
            .poll_order(&Symbol::new("BTC/USDT"), &ack.order_id)
            .await
            .expect("poll");
        assert_eq!(
            immediate.lifecycle,
            OrderLifecycle::Open,
            "a fresh maker order must not fill on the first poll (queue latency)"
        );
        assert_eq!(immediate.filled_quantity, dec!(0));

        // After the dwell, the same crossable order fills.
        wait_out_dwell().await;
        let later = shadow
            .poll_order(&Symbol::new("BTC/USDT"), &ack.order_id)
            .await
            .expect("poll later");
        assert_eq!(later.lifecycle, OrderLifecycle::Filled);
        assert_eq!(later.filled_quantity, dec!(2));
    }

    #[tokio::test]
    async fn resting_buy_fills_only_when_market_trades_through() {
        let shadow = ShadowVenue::wrap(stub("BTC/USDT"), Duration::ZERO);
        // Rest a buy at 100; best ask is 100 -> market is at our price -> fills
        // (once the dwell elapses).
        let ack = shadow
            .place_resting_order(OrderRequest {
                symbol: Symbol::new("BTC/USDT"),
                side: Side::Buy,
                quantity: dec!(2),
                limit_price: dec!(100),
            })
            .await
            .expect("rest");
        wait_out_dwell().await;
        let state = shadow
            .poll_order(&Symbol::new("BTC/USDT"), &ack.order_id)
            .await
            .expect("poll");
        assert_eq!(state.lifecycle, OrderLifecycle::Filled);
        assert_eq!(state.filled_quantity, dec!(2));

        // Rest a buy far below the market -> should stay open even after dwell.
        let ack2 = shadow
            .place_resting_order(OrderRequest {
                symbol: Symbol::new("BTC/USDT"),
                side: Side::Buy,
                quantity: dec!(2),
                limit_price: dec!(90),
            })
            .await
            .expect("rest2");
        wait_out_dwell().await;
        let state2 = shadow
            .poll_order(&Symbol::new("BTC/USDT"), &ack2.order_id)
            .await
            .expect("poll2");
        assert_eq!(state2.lifecycle, OrderLifecycle::Open);
        assert_eq!(state2.filled_quantity, dec!(0));
    }

    #[tokio::test]
    async fn oversized_resting_order_fills_only_to_displayed_depth() {
        let shadow = ShadowVenue::wrap(stub("BTC/USDT"), Duration::ZERO);
        // Ask to buy 10 at 100, but only 4 are displayed at the bid level. The
        // fill is capped to that depth and stays Open (a partial), instead of
        // magically filling the whole 10 at the limit.
        let ack = shadow
            .place_resting_order(OrderRequest {
                symbol: Symbol::new("BTC/USDT"),
                side: Side::Buy,
                quantity: dec!(10),
                limit_price: dec!(100),
            })
            .await
            .expect("rest");
        wait_out_dwell().await;
        let state = shadow
            .poll_order(&Symbol::new("BTC/USDT"), &ack.order_id)
            .await
            .expect("poll");
        assert_eq!(state.filled_quantity, dec!(4), "capped to displayed depth");
        assert_eq!(
            state.lifecycle,
            OrderLifecycle::Open,
            "an under-filled order stays open so the executor can hedge the partial at TTL"
        );
    }

    /// Stub whose touch can be moved between polls, to exercise the
    /// trade-through-on-adverse-move fill path that a static book can't.
    struct MovableStub {
        id: ExchangeId,
        fees: TradingFees,
        symbols: Vec<Symbol>,
        book: Mutex<OrderBookSnapshot>,
    }

    impl MovableStub {
        fn set(&self, bid: Decimal, bid_q: Decimal, ask: Decimal, ask_q: Decimal) {
            let mut b = self.book.lock().unwrap();
            b.bids = vec![BookLevel {
                price: bid,
                quantity: bid_q,
            }];
            b.asks = vec![BookLevel {
                price: ask,
                quantity: ask_q,
            }];
        }
    }

    #[async_trait]
    impl Venue for MovableStub {
        fn id(&self) -> &ExchangeId {
            &self.id
        }
        fn fees(&self) -> &TradingFees {
            &self.fees
        }
        fn symbols(&self) -> &[Symbol] {
            &self.symbols
        }
        async fn stream_quotes(&self, _tx: mpsc::Sender<MarketEvent>) -> Result<()> {
            Ok(())
        }
        async fn place_order(&self, _order: OrderRequest) -> Result<OrderAck> {
            Err(anyhow!(
                "stub: real place_order must never be called in shadow mode"
            ))
        }
        async fn balances(&self) -> Result<Vec<Balance>> {
            Ok(vec![])
        }
        fn supports_order_book(&self) -> bool {
            true
        }
        async fn order_book(&self, _symbol: &Symbol, _depth: u32) -> Option<OrderBookSnapshot> {
            Some(self.book.lock().unwrap().clone())
        }
    }

    fn movable(symbol: &str) -> Arc<MovableStub> {
        let sym = Symbol::new(symbol);
        Arc::new(MovableStub {
            id: ExchangeId::new("stub"),
            fees: TradingFees {
                taker_bps: dec!(10),
                maker_bps: dec!(0),
            },
            symbols: vec![sym.clone()],
            book: Mutex::new(OrderBookSnapshot {
                exchange: ExchangeId::new("stub"),
                symbol: sym,
                bids: vec![BookLevel {
                    price: dec!(99),
                    quantity: dec!(4),
                }],
                asks: vec![BookLevel {
                    price: dec!(100),
                    quantity: dec!(4),
                }],
                observed_at: Instant::now(),
            }),
        })
    }

    #[tokio::test]
    async fn inside_spread_buy_does_not_free_fill() {
        // A buy at 99.5 inside the 99/100 spread. Before the placement-anchored fix this
        // read as traded-through and filled free every dwell. It must stay Open: an order
        // inside the spread is at the front of the queue, not a fill.
        let shadow = ShadowVenue::wrap(stub("BTC/USDT"), Duration::ZERO);
        let ack = shadow
            .place_resting_order(OrderRequest {
                symbol: Symbol::new("BTC/USDT"),
                side: Side::Buy,
                quantity: dec!(2),
                limit_price: dec!(99.5),
            })
            .await
            .expect("rest");
        wait_out_dwell().await;
        let state = shadow
            .poll_order(&Symbol::new("BTC/USDT"), &ack.order_id)
            .await
            .expect("poll");
        assert_eq!(
            state.lifecycle,
            OrderLifecycle::Open,
            "an inside-spread order must not fill without a genuine adverse move"
        );
        assert_eq!(state.filled_quantity, dec!(0));
    }

    #[tokio::test]
    async fn inside_spread_buy_fills_after_a_real_adverse_move() {
        // Same inside-spread buy at 99.5, but the market genuinely trades down after we
        // joined, a real adverse move past where we rested, so the trade-through path
        // fills at our limit. Confirms the fix only killed the free fills.
        let inner = movable("BTC/USDT");
        let shadow = ShadowVenue::wrap(inner.clone(), Duration::ZERO);
        let ack = shadow
            .place_resting_order(OrderRequest {
                symbol: Symbol::new("BTC/USDT"),
                side: Side::Buy,
                quantity: dec!(2),
                limit_price: dec!(99.5),
            })
            .await
            .expect("rest");
        wait_out_dwell().await;
        // No move yet -> still open (this is the regression case).
        let before = shadow
            .poll_order(&Symbol::new("BTC/USDT"), &ack.order_id)
            .await
            .expect("poll before");
        assert_eq!(before.lifecycle, OrderLifecycle::Open);
        // Market trades down through where we joined; ask stays above our limit
        // so this exercises the trade-through path, not a hard cross.
        inner.set(dec!(98), dec!(4), dec!(100), dec!(4));
        let after = shadow
            .poll_order(&Symbol::new("BTC/USDT"), &ack.order_id)
            .await
            .expect("poll after");
        assert_eq!(after.lifecycle, OrderLifecycle::Filled);
        assert_eq!(after.filled_quantity, dec!(2));
        assert_eq!(after.avg_price, dec!(99.5));
    }
}
