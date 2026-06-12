//! Shadow (paper) trading venue.
//!
//! Wraps a *real* [`Venue`] so the bot consumes genuine live mainnet market
//! data — real quotes, real order-book depth — but **never places a real
//! order**. Every `place_order` is intercepted and filled against the real
//! L2 book via [`crate::fill_sim`], producing a synthetic [`OrderAck`] whose
//! price reflects honest slippage and whose quantity reflects honest partial
//! fills. The rest of the pipeline (strategy, executor, P&L, persistence) runs
//! unchanged, so the recorded "realized edge" is the truest read on whether
//! the strategy actually makes money — short of risking real capital.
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
use std::time::Duration;
use tokio::sync::mpsc;
use tracing::info;

/// How many L2 levels to pull when simulating a fill. Deep enough that
/// realistic arb sizes walk several levels (so slippage shows up) without
/// fetching the whole book on every order.
const SHADOW_BOOK_DEPTH: u32 = 50;

/// Starting simulated free balance for every asset the venue trades. Large
/// enough that shadow runs are never gated by inventory — the point is to
/// measure edge, not to model capital constraints (yet).
const SHADOW_SEED_BALANCE: Decimal = dec!(1_000_000);

#[derive(Debug, Clone)]
struct RestingSim {
    symbol: Symbol,
    side: Side,
    price: Decimal,
    quantity: Decimal,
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

    /// Current touch (best_bid, best_ask) for the maker fill check, from the
    /// cached quote first, then the live book.
    async fn touch(&self, symbol: &Symbol) -> Option<(Decimal, Decimal)> {
        if let Some(quote) = self.inner.latest_quote(symbol) {
            return Some((quote.best_bid, quote.best_ask));
        }
        let book = self.inner.order_book(symbol, 1).await?;
        Some((book.best_bid()?, book.best_ask()?))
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

    async fn stream_quotes(&self, tx: mpsc::Sender<MarketEvent>) -> Result<()> {
        // Real market data flows through untouched — that's the whole point.
        self.inner.stream_quotes(tx).await
    }

    fn latest_quote(&self, symbol: &Symbol) -> Option<Quote> {
        self.inner.latest_quote(symbol)
    }

    async fn order_book(&self, symbol: &Symbol, depth: u32) -> Option<OrderBookSnapshot> {
        self.inner.order_book(symbol, depth).await
    }

    async fn get_symbol_filters(&self, symbol: &Symbol) -> Option<SymbolFilters> {
        self.inner.get_symbol_filters(symbol).await
    }

    async fn funding_rate(&self, symbol: &Symbol) -> Option<FundingRate> {
        // Funding rate is real market data — pass through to the wrapped
        // venue unchanged (shadow mode only simulates *fills*, not prices).
        self.inner.funding_rate(symbol).await
    }

    async fn set_leverage(&self, _symbol: &Symbol, _leverage: u32) -> Result<()> {
        // No real venue call in shadow mode — leverage only affects margin,
        // which the simulated book doesn't model. Treat as a successful no-op.
        Ok(())
    }

    async fn place_order(&self, order: OrderRequest) -> Result<OrderAck> {
        // Simulate the order travelling to the exchange: wait the configured
        // round-trip latency *first*, then read the book. The live stream keeps
        // updating during the sleep, so the snapshot we fill against reflects
        // where the market actually is by the time the order lands — the edge
        // that already evaporated shows up as worse slippage or an IOC miss,
        // exactly as it would live. Filling the instant pre-latency snapshot is
        // the optimism that makes paper results lie.
        self.simulate_latency().await;
        let book = self.fetch_book(&order.symbol).await.ok_or_else(|| {
            anyhow!(
                "shadow: no market data for {} on {} — cannot simulate fill",
                order.symbol,
                self.inner.id()
            )
        })?;

        let fill = simulate_taker_fill(&book, order.side, order.quantity, order.limit_price);
        if fill.is_empty() {
            // Mirror a real IOC zero-fill so the executor classifies it as a
            // Skip (market moved / limit didn't cross), not a hard failure.
            // The `status=Canceled` sentinel is what `is_iocs_zero_fill_miss`
            // keys on in execution.rs — keep it in the message verbatim.
            //
            // Enrich the reason with *where the book actually was* after the
            // simulated latency: a BUY misses because the ask climbed past our
            // limit, a SELL because the bid dropped below it. Surfacing the new
            // touch, the gap in bps, and the latency that caused it turns an
            // opaque "didn't cross" into an actionable "the edge evaporated in
            // N ms; the price moved X bps past your limit" on the dashboard.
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
                        " {:?} touch had moved to {} ({} bps past our limit) during the {}ms simulated latency;",
                        order.side,
                        px,
                        gap_bps,
                        self.latency.as_millis(),
                    )
                }
                _ => String::new(),
            };
            return Err(anyhow!(
                "shadow {}: IOC did not cross the book — limit {} didn't reach {:?} depth;{} (status=Canceled, id=SHADOW)",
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
            // Unknown id → treat as gone (canceled/expired) with no fill.
            return Ok(OrderState {
                lifecycle: OrderLifecycle::Closed,
                filled_quantity: Decimal::ZERO,
                avg_price: Decimal::ZERO,
            });
        };

        // A resting maker order fills once the real market trades *through* its
        // limit. The order rests at the touch (a BUY at the best bid, a SELL at
        // the best ask), so we model a fill two ways:
        //   - a hard cross (best_ask ≤ our bid / best_bid ≥ our ask), or
        //   - the price trading *through* our level: for a BUY, the best bid
        //     falling below our price means our bid level was consumed (a
        //     seller hit it) — i.e. we got filled on the way down. Symmetric
        //     for a SELL on the way up.
        // The second case is what actually fills resting orders on a normal
        // book; without it an at-touch maker order can essentially never fill
        // (the ask is always above the bid), which is why every maker order
        // used to expire. This deliberately fills on the *adverse* move (buys
        // fill when price drops, sells when it rises), which is the honest
        // model of maker adverse selection. Whole size at the limit, ignoring
        // queue position — still far more honest than a testnet's instant fill.
        let Some((best_bid, best_ask)) = self.touch(&resting.symbol).await else {
            return Ok(OrderState {
                lifecycle: OrderLifecycle::Open,
                filled_quantity: Decimal::ZERO,
                avg_price: Decimal::ZERO,
            });
        };
        let filled = match resting.side {
            Side::Buy => best_ask <= resting.price || best_bid < resting.price,
            Side::Sell => best_bid >= resting.price || best_ask > resting.price,
        };
        if filled {
            Ok(OrderState {
                lifecycle: OrderLifecycle::Filled,
                filled_quantity: resting.quantity,
                avg_price: resting.price,
            })
        } else {
            Ok(OrderState {
                lifecycle: OrderLifecycle::Open,
                filled_quantity: Decimal::ZERO,
                avg_price: Decimal::ZERO,
            })
        }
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

    /// Minimal stub venue that serves a fixed L2 book — enough to exercise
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
            Err(anyhow!("stub: real place_order must never be called in shadow mode"))
        }
        async fn balances(&self) -> Result<Vec<Balance>> {
            Ok(vec![])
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
                    BookLevel { price: dec!(99), quantity: dec!(4) },
                    BookLevel { price: dec!(98), quantity: dec!(6) },
                ],
                asks: vec![
                    BookLevel { price: dec!(100), quantity: dec!(4) },
                    BookLevel { price: dec!(101), quantity: dec!(6) },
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
                limit_price: dec!(99), // below best ask → no cross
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

    #[tokio::test]
    async fn resting_buy_fills_only_when_market_trades_through() {
        let shadow = ShadowVenue::wrap(stub("BTC/USDT"), Duration::ZERO);
        // Rest a buy at 100; best ask is 100 → market is at our price → fills.
        let ack = shadow
            .place_resting_order(OrderRequest {
                symbol: Symbol::new("BTC/USDT"),
                side: Side::Buy,
                quantity: dec!(2),
                limit_price: dec!(100),
            })
            .await
            .expect("rest");
        let state = shadow
            .poll_order(&Symbol::new("BTC/USDT"), &ack.order_id)
            .await
            .expect("poll");
        assert_eq!(state.lifecycle, OrderLifecycle::Filled);
        assert_eq!(state.filled_quantity, dec!(2));

        // Rest a buy far below the market → should stay open.
        let ack2 = shadow
            .place_resting_order(OrderRequest {
                symbol: Symbol::new("BTC/USDT"),
                side: Side::Buy,
                quantity: dec!(2),
                limit_price: dec!(90),
            })
            .await
            .expect("rest2");
        let state2 = shadow
            .poll_order(&Symbol::new("BTC/USDT"), &ack2.order_id)
            .await
            .expect("poll2");
        assert_eq!(state2.lifecycle, OrderLifecycle::Open);
        assert_eq!(state2.filled_quantity, dec!(0));
    }
}
