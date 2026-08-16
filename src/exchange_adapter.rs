use crate::config::ExchangeVenueConfig;
use crate::domain::{
    Balance, BookLevel, ExchangeId, FundingRate, MarketEvent, OrderAck, OrderBookSnapshot,
    OrderLifecycle, OrderRequest, OrderState, Quote, RestingOrderAck, Side, Symbol, TradingFees,
};
use crate::exchanges::ExchangeFactory;
use crate::exchanges::traits::{
    AccountBalance, Exchange, OrderRequest as ExchangeOrderRequest, OrderSide, OrderStatus,
    OrderType, QuoteSignal, TimeInForce,
};
use crate::venue::Venue;
use crate::venue_filters::SymbolFilters;
use anyhow::{Result, anyhow};
use async_trait::async_trait;
use rust_decimal::Decimal;
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};
use tokio::sync::{broadcast, mpsc};
use tokio::time::{MissedTickBehavior, interval, timeout};
use tracing::{info, warn};

/// How long we wait for a websocket to deliver its first quote before falling
/// back to REST polling. The WS task itself stays alive and may resume later,
/// but we can't let the bot starve on quotes while it sits idle.
const WS_FIRST_QUOTE_TIMEOUT: Duration = Duration::from_secs(10);

/// Once a websocket *has* started flowing, this is how long we tolerate
/// silence before declaring the stream stale and re-driving from polling.
const WS_STALE_QUOTE_TIMEOUT: Duration = Duration::from_secs(30);

/// Per-symbol freshness window: while the websocket has delivered a quote for a
/// symbol within this window, the REST polling loop stands that symbol down (no
/// REST request weight spent on it). On a healthy WS stream REST goes
/// essentially silent — the fix that stops a healthy stream from re-triggering
/// Binance's `-1003` IP ban. A symbol whose WS goes quiet (or never starts)
/// falls past the window and REST picks it back up.
const WS_FRESH_WINDOW: Duration = Duration::from_secs(10);

/// Per-symbol consecutive-fail count that retires a symbol from polling —
/// but only while the venue as a whole is answering (see
/// `stream_quotes_polling`). 10 consecutive fails on a venue that's serving
/// other symbols is the signature of a pair the venue doesn't list
/// (Kraken "ticker missing entry", CoinEx "Missing ticker", Binance Futures
/// "Invalid symbol") rather than a transient blip.
const SYMBOL_RETIRE_THRESHOLD: u32 = 10;

/// During a full-venue outage (every tracked symbol failing on the same
/// tick) we collapse the N per-symbol warnings into a single summary line,
/// emitted on the first failing tick and then every Nth tick thereafter so
/// the logs note the venue is still down without flooding.
const OUTAGE_LOG_EVERY_N_TICKS: u32 = 20;

/// Per-symbol REST polling health. Drives both per-symbol retirement and the
/// edge-triggered (healthy→failing / recovery / retirement) logging that
/// replaces the previous WARN-every-tick flood. Process-lifetime only —
/// retirement resets on restart, which is intended.
#[derive(Default)]
struct SymbolHealth {
    consecutive_fails: u32,
    /// True once we've logged the healthy→failing edge for the current streak,
    /// so we don't repeat the warning every tick while it stays broken.
    failing_logged: bool,
    /// Permanently dropped from polling this process (unlisted pair).
    retired: bool,
}

pub struct ExchangeVenueAdapter {
    id: ExchangeId,
    fees: TradingFees,
    symbols: Vec<Symbol>,
    symbol_map: HashMap<Symbol, String>,
    reverse_symbol_map: HashMap<String, Symbol>,
    exchange: Arc<dyn Exchange>,
    poll_every: std::time::Duration,
    /// Latest top-of-book quote per symbol, updated whenever the WS or
    /// polling stream emits a new quote. Read by the executor's pre-trade
    /// quote re-check (`latest_quote`) so it can abort an opportunity
    /// whose price has moved beyond the slippage cushion since detection.
    /// `std::sync::RwLock` (not tokio's) — held only for microsecond
    /// reads/writes around a HashMap.
    latest_quotes: Arc<std::sync::RwLock<HashMap<Symbol, Quote>>>,
    /// When the *websocket* (not REST) last delivered a quote per symbol. The
    /// REST polling loop reads this to stand a symbol down while its WS quote is
    /// fresh (see `WS_FRESH_WINDOW`). Separate from `latest_quotes` because that
    /// is written by both WS and REST, so it can't tell whether WS is healthy.
    ws_last_quote: Arc<std::sync::RwLock<HashMap<Symbol, Instant>>>,
}

impl ExchangeVenueAdapter {
    pub fn from_config(config: &ExchangeVenueConfig) -> Result<Arc<dyn Venue>> {
        let exchange = ExchangeFactory::create_exchange(config.exchange.clone())
            .map_err(|error| anyhow!("failed to create exchange {}: {error}", config.id))?;

        let symbols: Vec<Symbol> = config
            .symbols
            .iter()
            .map(|binding| binding.canonical.clone())
            .collect();
        // Always derive the exchange-specific symbol from the canonical pair —
        // operators enter `BTC/USDT` once and we map per venue. The stored
        // `binding.exchange_symbol` is intentionally ignored: it was a frequent
        // foot-gun (KuCoin received `BTCUSDT`, etc.) and silently produced
        // empty quotes.
        let symbol_map: HashMap<Symbol, String> = config
            .symbols
            .iter()
            .map(|binding| {
                let derived = ExchangeFactory::canonical_exchange_symbol(
                    &config.exchange.exchange_type,
                    &binding.canonical.0,
                );
                (binding.canonical.clone(), derived)
            })
            .collect();
        let reverse_symbol_map: HashMap<String, Symbol> = symbol_map
            .iter()
            .map(|(canonical, exchange_sym)| (exchange_sym.clone(), canonical.clone()))
            .collect();

        Ok(Arc::new(Self {
            id: config.id.clone(),
            fees: config.fees(),
            symbols,
            symbol_map,
            reverse_symbol_map,
            exchange,
            poll_every: config.poll_every,
            latest_quotes: Arc::new(std::sync::RwLock::new(HashMap::new())),
            ws_last_quote: Arc::new(std::sync::RwLock::new(HashMap::new())),
        }))
    }

    /// Cache the latest quote per symbol so `latest_quote()` (called by the
    /// executor's pre-trade re-check) returns whatever the stream most
    /// recently observed without going through a REST round-trip.
    fn cache_quote(&self, quote: &Quote) {
        if let Ok(mut guard) = self.latest_quotes.write() {
            guard.insert(quote.symbol.clone(), quote.clone());
        }
    }

    /// True when the websocket delivered a quote for this symbol within
    /// `WS_FRESH_WINDOW` — the REST polling loop then skips it entirely.
    fn ws_is_fresh(&self, symbol: &Symbol) -> bool {
        self.ws_last_quote
            .read()
            .ok()
            .and_then(|guard| guard.get(symbol).map(|t| t.elapsed() < WS_FRESH_WINDOW))
            .unwrap_or(false)
    }

    fn exchange_symbol(&self, symbol: &Symbol) -> Result<&str> {
        self.symbol_map
            .get(symbol)
            .map(String::as_str)
            .ok_or_else(|| {
                anyhow!(
                    "missing exchange symbol mapping for {} on {}",
                    symbol,
                    self.id
                )
            })
    }

    async fn stream_quotes_websocket(
        &self,
        tx: mpsc::Sender<MarketEvent>,
        stalled: &AtomicBool,
    ) -> Result<()> {
        let (quote_tx, mut quote_rx) = broadcast::channel::<QuoteSignal>(2048);

        // Prefer a single COMBINED stream for the whole universe (Binance) over
        // one connection per symbol — a flat connection-rate footprint and no
        // N-way reconnect handshake storm. Venues that don't implement the batch
        // entry point return `false` and we fall back to per-symbol below.
        let exchange_symbols: Vec<String> = self
            .symbols
            .iter()
            .map(|symbol| self.exchange_symbol(symbol).map(String::from))
            .collect::<Result<_>>()?;
        let handled_batch = self
            .exchange
            .start_quote_websocket_batch(&exchange_symbols, quote_tx.clone())
            .await
            .unwrap_or(false);

        if !handled_batch {
            let mut started = 0usize;
            for symbol in &self.symbols {
                let exchange_symbol = self.exchange_symbol(symbol)?;
                if self
                    .exchange
                    .start_quote_websocket(exchange_symbol, quote_tx.clone())
                    .await
                    .is_ok()
                {
                    started += 1;
                }
            }

            if started != self.symbols.len() {
                return Err(anyhow!(
                    "quote websocket unavailable for one or more symbols"
                ));
            }
        }

        // Watchdog: a successful start_quote_websocket only means the spawn
        // succeeded — the inner task may still silently fail to connect or
        // subscribe. Bail out on prolonged silence so the caller can fall
        // back to REST polling instead of starving forever.
        let mut watchdog = WS_FIRST_QUOTE_TIMEOUT;
        loop {
            match timeout(watchdog, quote_rx.recv()).await {
                Ok(Ok(signal)) => {
                    let Some(symbol) = self.reverse_symbol_map.get(&signal.symbol).cloned() else {
                        continue;
                    };

                    let quote = Quote {
                        exchange: self.id.clone(),
                        symbol,
                        best_bid: signal.bid_price,
                        best_ask: signal.ask_price,
                        bid_size: positive_or_default(signal.bid_size),
                        ask_size: positive_or_default(signal.ask_size),
                        observed_at: Instant::now(),
                    };

                    self.cache_quote(&quote);
                    // Mark this symbol WS-fresh so the REST polling loop stands
                    // it down (no request weight) until the WS goes quiet.
                    if let Ok(mut guard) = self.ws_last_quote.write() {
                        guard.insert(quote.symbol.clone(), Instant::now());
                    }
                    // Edge-triggered: announce recovery exactly once when WS
                    // resumes after a prior stall. No-op on the steady-state path.
                    if stalled.swap(false, Ordering::Relaxed) {
                        info!(
                            exchange = %self.id,
                            "quote websocket recovered; resuming WS-driven quotes"
                        );
                    }
                    match tx.try_send(MarketEvent { quote }) {
                        Ok(()) => {}
                        Err(tokio::sync::mpsc::error::TrySendError::Full(_)) => {}
                        Err(tokio::sync::mpsc::error::TrySendError::Closed(_)) => return Ok(()),
                    }
                    watchdog = WS_STALE_QUOTE_TIMEOUT;
                }
                Ok(Err(broadcast::error::RecvError::Lagged(_))) => continue,
                Ok(Err(broadcast::error::RecvError::Closed)) => return Ok(()),
                Err(_elapsed) => {
                    // Edge-triggered WARN on healthy→stalled transition.
                    // We deliberately keep waiting rather than returning:
                    // the per-symbol WS tasks reconnect themselves, and
                    // the polling loop (running concurrently via the
                    // outer tokio::select!) carries the quote load in
                    // the meantime. Returning Err here would let the
                    // parent re-spawn the entire WS batch, leaking the
                    // previously-spawned per-symbol tasks (FD exhaustion).
                    if !stalled.swap(true, Ordering::Relaxed) {
                        warn!(
                            exchange = %self.id,
                            "quote websocket stalled; REST polling carries the load until it recovers"
                        );
                    }
                    watchdog = WS_STALE_QUOTE_TIMEOUT;
                }
            }
        }
    }

    async fn stream_quotes_polling(&self, tx: mpsc::Sender<MarketEvent>) -> Result<()> {
        let mut ticker = interval(self.poll_every);
        ticker.set_missed_tick_behavior(MissedTickBehavior::Skip);

        // Exponential backoff for sustained REST failures. A networking blip
        // (rate limit, DNS hiccup, exchange 5xx) on its own is fine — the
        // next tick retries. But if every symbol fails for many consecutive
        // ticks (e.g. exchange down, FD exhaustion, network partition), we
        // pace ourselves so we don't burn the whole connection pool on a
        // host that isn't going to answer. Reset to zero on first success.
        let mut consecutive_failed_ticks: u32 = 0;
        const FAILED_TICK_BACKOFF_THRESHOLD: u32 = 3;
        const MAX_FAILED_TICK_BACKOFF: Duration = Duration::from_secs(30);

        // Per-symbol health (consecutive fails, edge-log state, retirement).
        let mut health: HashMap<Symbol, SymbolHealth> = HashMap::new();
        // Batch-capable venues (Binance spot / USD-M futures) fetch the whole
        // bookTicker array in ONE request per tick instead of one REST call
        // per symbol — the root-cause fix for the Binance Futures `-1003`
        // ban under a wide universe.
        let batch_mode = self.exchange.supports_batch_quotes();

        loop {
            ticker.tick().await;

            // Symbols that still need REST this tick: not retired, and not
            // currently covered by a fresh websocket quote. On a healthy WS
            // stream this is empty and REST stands down entirely (zero request
            // weight) — the fix that stops a healthy stream from re-triggering
            // Binance's `-1003` IP ban. Per-symbol granularity matters: a symbol
            // the venue's public stream silently skips still falls through to
            // REST. Applies to both the batch and per-symbol paths.
            let pending: Vec<Symbol> = self
                .symbols
                .iter()
                .filter(|symbol| !health.get(*symbol).map(|h| h.retired).unwrap_or(false))
                .filter(|symbol| !self.ws_is_fresh(symbol))
                .cloned()
                .collect();

            if pending.is_empty() {
                // Everything is retired or WS-fresh — no REST request needed.
                consecutive_failed_ticks = 0;
                continue;
            }

            // For batch venues, one request returns the whole book; we issue it
            // only because at least one symbol needs REST. An empty/failed parse
            // (error envelope) leaves every pending symbol failing → handled as
            // a full-venue outage.
            let batch: Option<HashMap<String, crate::exchanges::traits::MarketData>> = if batch_mode
            {
                match self.exchange.get_market_data_batch(&[]).await {
                    Ok(map) => Some(map),
                    Err(_) => Some(HashMap::new()),
                }
            } else {
                None
            };

            // First pass: resolve each pending symbol to Ok(market)/Err so we
            // can tell a full-venue outage (every symbol failing) from a
            // per-symbol failure (some succeeded) before deciding to retire or
            // how to log.
            let mut outcomes: Vec<(Symbol, Result<crate::exchanges::traits::MarketData, ()>)> =
                Vec::with_capacity(pending.len());
            for symbol in &pending {
                let exchange_symbol = self.exchange_symbol(symbol)?;
                let result = if let Some(batch) = &batch {
                    batch.get(exchange_symbol).cloned().ok_or(())
                } else {
                    self.exchange
                        .get_market_data(exchange_symbol)
                        .await
                        .map_err(|_| ())
                };
                outcomes.push((symbol.clone(), result));
            }

            let polled = outcomes.len();
            let any_success = outcomes.iter().any(|(_, r)| r.is_ok());
            let venue_outage = polled > 0 && !any_success;
            let mut tick_had_success = false;

            for (symbol, result) in outcomes {
                let market = match result {
                    Ok(market) => market,
                    Err(()) => {
                        let entry = health.entry(symbol.clone()).or_default();
                        entry.consecutive_fails = entry.consecutive_fails.saturating_add(1);

                        if !venue_outage {
                            // The venue answered for other symbols, so this is a
                            // per-symbol problem (likely an unlisted pair).
                            // Edge-log once on the healthy→failing transition.
                            if !entry.failing_logged {
                                entry.failing_logged = true;
                                warn!(
                                    exchange = %self.id,
                                    symbol = %symbol,
                                    fails = entry.consecutive_fails,
                                    "REST quote poll failing for this symbol while the venue is answering others"
                                );
                            }
                            // Retire only while the venue as a whole is healthy —
                            // never during a full-venue outage (a transient
                            // partition must not permanently blind a live venue).
                            if entry.consecutive_fails >= SYMBOL_RETIRE_THRESHOLD && !entry.retired
                            {
                                entry.retired = true;
                                warn!(
                                    exchange = %self.id,
                                    symbol = %symbol,
                                    fails = entry.consecutive_fails,
                                    "retiring symbol from REST polling: failed {SYMBOL_RETIRE_THRESHOLD} consecutive ticks while the venue served others (likely an unlisted pair)"
                                );
                            }
                        }
                        continue;
                    }
                };

                // Recovery: announce once on the failing→healthy edge.
                {
                    let entry = health.entry(symbol.clone()).or_default();
                    if entry.failing_logged {
                        info!(
                            exchange = %self.id,
                            symbol = %symbol,
                            "REST quote poll recovered for this symbol"
                        );
                    }
                    entry.consecutive_fails = 0;
                    entry.failing_logged = false;
                }

                tick_had_success = true;

                let quote = Quote {
                    exchange: self.id.clone(),
                    symbol: symbol.clone(),
                    best_bid: market.bid_price,
                    best_ask: market.ask_price,
                    bid_size: positive_or_default(market.volume),
                    ask_size: positive_or_default(market.volume),
                    observed_at: Instant::now(),
                };

                self.cache_quote(&quote);
                match tx.try_send(MarketEvent { quote }) {
                    Ok(()) => {}
                    Err(tokio::sync::mpsc::error::TrySendError::Full(_)) => {}
                    Err(tokio::sync::mpsc::error::TrySendError::Closed(_)) => return Ok(()),
                }
            }

            if tick_had_success {
                consecutive_failed_ticks = 0;
            } else {
                // Full-venue outage: collapse the N per-symbol warnings into a
                // single throttled summary (first failing tick, then every
                // OUTAGE_LOG_EVERY_N_TICKS) so an unreachable venue can't flood
                // the logs.
                if polled > 0
                    && (consecutive_failed_ticks == 0
                        || consecutive_failed_ticks % OUTAGE_LOG_EVERY_N_TICKS == 0)
                {
                    warn!(
                        exchange = %self.id,
                        symbols = polled,
                        consecutive_failed_ticks = consecutive_failed_ticks + 1,
                        "REST quote poll: full-venue outage (all symbols failing); backing off"
                    );
                }
                consecutive_failed_ticks = consecutive_failed_ticks.saturating_add(1);
                if consecutive_failed_ticks >= FAILED_TICK_BACKOFF_THRESHOLD {
                    // 2^(n - threshold) × poll_every, capped. With a 250 ms
                    // poll the curve is roughly 250ms → 500ms → 1s → 2s …
                    // → 30s. That gives the exchange room to recover and
                    // prevents one dead host from monopolizing the pool.
                    let steps = consecutive_failed_ticks - FAILED_TICK_BACKOFF_THRESHOLD;
                    let multiplier: u32 = 1u32.checked_shl(steps.min(10)).unwrap_or(u32::MAX);
                    let backoff = self
                        .poll_every
                        .saturating_mul(multiplier)
                        .min(MAX_FAILED_TICK_BACKOFF);
                    tokio::time::sleep(backoff).await;
                }
            }
        }
    }
}

#[async_trait]
impl Venue for ExchangeVenueAdapter {
    fn id(&self) -> &ExchangeId {
        &self.id
    }

    fn fees(&self) -> &TradingFees {
        &self.fees
    }

    fn symbols(&self) -> &[Symbol] {
        &self.symbols
    }

    fn is_derivative(&self) -> bool {
        self.exchange.get_type().is_derivative()
    }

    fn latest_quote(&self, symbol: &Symbol) -> Option<Quote> {
        self.latest_quotes.read().ok()?.get(symbol).cloned()
    }

    async fn stream_quotes(&self, tx: mpsc::Sender<MarketEvent>) -> Result<()> {
        // Run REST polling as a baseline so quotes always flow, and try the
        // websocket as a faster overlay. Previously this was "WS first, then
        // fall back to polling" — but a successfully spawned WS task that
        // silently stalls on connect/subscribe (common in test mode and on
        // exchanges where the bot's symbol isn't on the public stream) would
        // block the fallback forever.
        let ws_tx = tx.clone();
        // Edge-triggered: WARN on healthy→stalled transition only. Subsequent
        // failed retries stay silent until the WS recovers (which logs INFO
        // once from inside stream_quotes_websocket).
        let stalled = Arc::new(AtomicBool::new(false));
        // Call stream_quotes_websocket ONCE. The per-symbol WS tasks spawned
        // by start_quote_websocket already reconnect themselves on
        // disconnect, so we don't need to re-invoke the parent. The old
        // shape (loop { stream_quotes_websocket } on stall) re-spawned a
        // fresh batch of per-symbol tasks every cycle while the previous
        // batch — still inside its inner read loop holding a live WS — was
        // unable to observe the dropped receiver. Under sustained stalls
        // (typical in test/demo venues whose public stream skips arbitrary
        // symbols) the leaked WS connections stacked up until the process
        // FD table was exhausted ("Too many open files"). Polling runs
        // concurrently below as the always-on baseline.
        let polling_loop = self.stream_quotes_polling(tx);

        tokio::select! {
            result = self.stream_quotes_websocket(ws_tx, stalled.as_ref()) => result,
            result = polling_loop => result,
        }
    }

    async fn place_order(&self, order: OrderRequest) -> Result<OrderAck> {
        let exchange_symbol = self.exchange_symbol(&order.symbol)?.to_string();
        let mut response = self
            .exchange
            .place_order_fast(ExchangeOrderRequest {
                symbol: exchange_symbol.clone(),
                side: match order.side {
                    Side::Buy => OrderSide::Buy,
                    Side::Sell => OrderSide::Sell,
                },
                order_type: OrderType::Limit,
                quantity: order.quantity,
                price: Some(order.limit_price),
                stop_price: None,
                time_in_force: Some(TimeInForce::IOC),
                leverage: None,
                contract_type: Default::default(),
                margin_mode: None,
                collateral: None,
            })
            .await
            .map_err(map_exchange_err)?;

        // Some exchange APIs do not include fill state in the place_order
        // response (OKX, CoinW, sometimes Bybit) and return filled_quantity = 0
        // even after a successful IOC fill. Confirm with get_order before
        // reporting an ack so we never tell the strategy a zero-fill is a
        // real fill.
        //
        // Poll for a definitive status: an IOC order's initial status is
        // `New` until the matching engine runs. In prod this is microseconds
        // and the polling rarely fires. On Binance Spot Testnet the
        // matching engine can sit on an IOC for over a second before
        // transitioning to FILLED/EXPIRED, so we need a long enough budget
        // to catch the real outcome rather than timing out and falsely
        // reporting a zero-fill. 1.5s total (15 × 100ms) covers testnet's
        // long tail; prod orders break out of the loop on the first poll.
        if response.filled_quantity <= Decimal::ZERO && !response.id.is_empty() {
            for _ in 0..15 {
                match self
                    .exchange
                    .get_order(&exchange_symbol, &response.id)
                    .await
                {
                    Ok(refreshed) => {
                        let still_pending = matches!(refreshed.status, OrderStatus::New);
                        response = refreshed;
                        if !still_pending {
                            break;
                        }
                    }
                    Err(_) => break,
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        }

        // If status is still `New` after the poll budget, the order is
        // genuinely resting on the book — an IOC that didn't trigger
        // cancellation, or a venue quirk. Cancel it explicitly so we don't
        // leak an open order whose eventual fill the bot won't see and
        // can't hedge against.
        if matches!(response.status, OrderStatus::New)
            && response.filled_quantity <= Decimal::ZERO
            && !response.id.is_empty()
        {
            if let Err(error) = self
                .exchange
                .cancel_order(&exchange_symbol, &response.id)
                .await
            {
                warn!(
                    exchange = %self.id,
                    order_id = %response.id,
                    ?error,
                    "failed to cancel stuck-NEW order; possible leak on venue"
                );
            }
        }

        if response.filled_quantity <= Decimal::ZERO {
            // Sentinel prefix `STUCK_NEW:` tells the executor this isn't a
            // real bot decision — the order was placed, accepted, and
            // never matched (testnet matching engines sometimes treat IOC
            // as GTC). We already cancelled to prevent leaks; the
            // executor will reclassify this as Stale so it doesn't
            // pollute success-rate metrics or the activity log.
            let (prefix, explanation) = match response.status {
                OrderStatus::New => (
                    "STUCK_NEW: ",
                    "venue accepted the IOC order but never resolved it (matching engine stuck) — we cancelled it",
                ),
                OrderStatus::Canceled => (
                    "",
                    "IOC order was accepted but cancelled with 0 fill — our limit price didn't cross the current book (book moved or top-of-book moved away in the ~50–200ms between detection and arrival)",
                ),
                OrderStatus::Expired => (
                    "",
                    "IOC order was accepted but expired with 0 fill — same root cause as cancelled: limit price didn't cross before the IOC self-cancelled",
                ),
                OrderStatus::Rejected => (
                    "",
                    "venue rejected the order (filter/balance/permission issue — see venue error code above if present)",
                ),
                _ => ("", "order completed with 0 fill — unexpected status"),
            };
            return Err(anyhow!(
                "{prefix}{venue} did not fill {symbol} on {exchange_sym} ({explanation}; status={status:?}, id={id})",
                venue = self.id,
                symbol = order.symbol,
                exchange_sym = exchange_symbol,
                status = response.status,
                id = response.id,
            ));
        }

        Ok(OrderAck {
            exchange: self.id.clone(),
            symbol: order.symbol,
            side: order.side,
            quantity: response.filled_quantity,
            executed_price: if response.price > Decimal::ZERO {
                response.price
            } else {
                order.limit_price
            },
        })
    }

    async fn balances(&self) -> Result<Vec<Balance>> {
        let balances = self
            .exchange
            .get_balances()
            .await
            .map_err(map_exchange_err)?;
        Ok(balances.into_iter().map(map_balance).collect())
    }

    async fn order_book(&self, symbol: &Symbol, depth: u32) -> Option<OrderBookSnapshot> {
        let exchange_symbol = self.exchange_symbol(symbol).ok()?;
        match self.exchange.get_order_book(exchange_symbol, depth).await {
            Ok(book) => Some(OrderBookSnapshot {
                exchange: self.id.clone(),
                symbol: symbol.clone(),
                bids: book
                    .bids
                    .into_iter()
                    .map(|(price, quantity)| BookLevel { price, quantity })
                    .collect(),
                asks: book
                    .asks
                    .into_iter()
                    .map(|(price, quantity)| BookLevel { price, quantity })
                    .collect(),
                observed_at: Instant::now(),
            }),
            Err(error) => {
                warn!(
                    exchange = %self.id,
                    symbol = %symbol,
                    ?error,
                    "order-book depth fetch failed; shadow fill will fall back to top-of-book"
                );
                None
            }
        }
    }

    async fn set_leverage(&self, symbol: &Symbol, leverage: u32) -> Result<()> {
        let exchange_symbol = self.exchange_symbol(symbol)?.to_string();
        self.exchange
            .set_leverage(&exchange_symbol, leverage)
            .await
            .map_err(map_exchange_err)
    }

    async fn funding_rate(&self, symbol: &Symbol) -> Option<FundingRate> {
        let exchange_symbol = self.exchange_symbol(symbol).ok()?;
        match self.exchange.get_funding_rate(exchange_symbol).await {
            Ok(info) => Some(FundingRate {
                exchange: self.id.clone(),
                symbol: symbol.clone(),
                rate: info.rate,
                interval_hours: info.interval_hours,
                mark_price: info.mark_price,
                index_price: info.index_price,
                next_funding_time_ms: info.next_funding_time_ms,
                observed_at: Instant::now(),
            }),
            // Spot venues hit the trait default (Err) and collapse to None
            // silently — only log when a *futures* venue actually failed.
            Err(_error) => None,
        }
    }

    async fn get_symbol_filters(&self, symbol: &Symbol) -> Option<SymbolFilters> {
        // Translate the canonical pair to the venue-specific symbol once
        // (e.g. "USDC/USDT" → "USDCUSDT" on Binance, "USDC-USDT" on OKX),
        // then delegate. A missing mapping or a venue rejection both
        // collapse to `None` so the caller falls back to family defaults.
        let exchange_symbol = self.exchange_symbol(symbol).ok()?;
        match self.exchange.get_symbol_filters(exchange_symbol).await {
            Ok(filters) => Some(filters),
            Err(error) => {
                warn!(
                    exchange = %self.id,
                    symbol = %symbol,
                    ?error,
                    "venue filter fetch failed; falling back to hardcoded family defaults"
                );
                None
            }
        }
    }

    async fn place_resting_order(&self, order: OrderRequest) -> Result<RestingOrderAck> {
        let exchange_symbol = self.exchange_symbol(&order.symbol)?.to_string();
        // PostOnly is mapped per-venue by each adapter (Binance LIMIT_MAKER,
        // Bybit/OKX/KuCoin postOnly flag, etc.). A post-only order that would
        // immediately cross the spread is rejected by the venue — that's not
        // a failure, it just means our resting price is no longer passive, so
        // we surface it as a normal error the executor reclassifies as a skip.
        let response = self
            .exchange
            .place_order_fast(ExchangeOrderRequest {
                symbol: exchange_symbol.clone(),
                side: match order.side {
                    Side::Buy => OrderSide::Buy,
                    Side::Sell => OrderSide::Sell,
                },
                order_type: OrderType::Limit,
                quantity: order.quantity,
                price: Some(order.limit_price),
                stop_price: None,
                time_in_force: Some(TimeInForce::PostOnly),
                leverage: None,
                contract_type: Default::default(),
                margin_mode: None,
                collateral: None,
            })
            .await
            .map_err(map_exchange_err)?;

        if matches!(response.status, OrderStatus::Rejected) || response.id.is_empty() {
            return Err(anyhow!(
                "{} rejected post-only {} on {} (would cross the book or filter failure; status={:?}, id={})",
                self.id,
                order.symbol,
                exchange_symbol,
                response.status,
                response.id,
            ));
        }

        Ok(RestingOrderAck {
            exchange: self.id.clone(),
            order_id: response.id,
        })
    }

    async fn poll_order(&self, symbol: &Symbol, order_id: &str) -> Result<OrderState> {
        let exchange_symbol = self.exchange_symbol(symbol)?.to_string();
        let response = self
            .exchange
            .get_order(&exchange_symbol, order_id)
            .await
            .map_err(map_exchange_err)?;
        let lifecycle = match response.status {
            // PartiallyFilled is still `Open`: more may fill, and the caller
            // decides whether the partial is already enough to hedge.
            OrderStatus::New | OrderStatus::PartiallyFilled => OrderLifecycle::Open,
            OrderStatus::Filled => OrderLifecycle::Filled,
            OrderStatus::Canceled | OrderStatus::Expired | OrderStatus::Rejected => {
                OrderLifecycle::Closed
            }
        };
        Ok(OrderState {
            lifecycle,
            filled_quantity: response.filled_quantity,
            avg_price: response.price,
        })
    }

    async fn cancel_resting_order(&self, symbol: &Symbol, order_id: &str) -> Result<()> {
        let exchange_symbol = self.exchange_symbol(symbol)?.to_string();
        match self.exchange.cancel_order(&exchange_symbol, order_id).await {
            Ok(()) => Ok(()),
            Err(error) => {
                // A cancel that races a fill or a prior cancel often returns
                // "order does not exist" / "unknown order". The order is
                // already gone, which is exactly the state cancel wants, so
                // treat those as success rather than leaking an error up.
                let msg = error.to_string().to_lowercase();
                if msg.contains("not exist")
                    || msg.contains("unknown order")
                    || msg.contains("not found")
                    || msg.contains("already")
                {
                    return Ok(());
                }
                Err(map_exchange_err(error))
            }
        }
    }
}

fn positive_or_default(volume: Decimal) -> Decimal {
    if volume > Decimal::ZERO {
        volume
    } else {
        Decimal::ONE
    }
}

fn map_balance(balance: AccountBalance) -> Balance {
    Balance {
        asset: balance.asset,
        free: balance.free,
    }
}

fn map_exchange_err(error: Box<dyn std::error::Error + Send + Sync>) -> anyhow::Error {
    anyhow!(error.to_string())
}
