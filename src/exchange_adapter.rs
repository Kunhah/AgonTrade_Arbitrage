use crate::config::ExchangeVenueConfig;
use crate::domain::{
    Balance, BookLevel, ExchangeId, FundingRate, MarketEvent, OrderAck, OrderBookSnapshot,
    OrderLifecycle, OrderRequest, OrderState, Quote, RestingOrderAck, Side, Symbol, TradingFees,
};
use crate::exchanges::ExchangeFactory;
use crate::exchanges::traits::{
    AccountBalance, Exchange, MarketData, OrderRequest as ExchangeOrderRequest, OrderSide,
    OrderStatus, OrderType, QuoteSignal, TimeInForce,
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

/// How recently the websocket must have delivered a quote for a given symbol
/// before REST polling will *skip* that symbol on a tick. While the WS overlay
/// is actively pushing fresh top-of-book, hitting REST as well is pure
/// redundant request weight - and on Binance that redundancy is what keeps the
/// `-1003` IP ban self-renewing. We gate this per-symbol (not as a global
/// switch) so any symbol whose WS silently stalls still falls back to REST
/// within this window; the coarser `WS_STALE_QUOTE_TIMEOUT` watchdog remains
/// the backstop for a whole-stream stall.
const WS_QUOTE_FRESH: Duration = Duration::from_secs(10);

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
    /// `std::sync::RwLock` (not tokio's) - held only for microsecond
    /// reads/writes around a HashMap.
    latest_quotes: Arc<std::sync::RwLock<HashMap<Symbol, Quote>>>,
    /// When the WS overlay last delivered a quote for each symbol. Written by
    /// the websocket loop, read by the polling loop so it can skip symbols the
    /// WS is actively covering (see `WS_QUOTE_FRESH`) instead of doubling up on
    /// REST request weight.
    ws_last_quote_at: Arc<std::sync::RwLock<HashMap<Symbol, Instant>>>,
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
        // Derive the venue symbol from the canonical pair; the stored
        // binding.exchange_symbol is ignored, it silently produced empty quotes.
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
            ws_last_quote_at: Arc::new(std::sync::RwLock::new(HashMap::new())),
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

    /// Record that the websocket overlay just delivered a quote for `symbol`,
    /// so the polling loop can skip it while the WS stream stays fresh.
    fn mark_ws_quote(&self, symbol: &Symbol) {
        if let Ok(mut guard) = self.ws_last_quote_at.write() {
            guard.insert(symbol.clone(), Instant::now());
        }
    }

    /// True when the WS overlay delivered a quote for `symbol` within
    /// `WS_QUOTE_FRESH`. The polling loop uses this to stand down per-symbol
    /// rather than doubling REST request weight on top of a healthy stream.
    fn ws_quote_is_fresh(&self, symbol: &Symbol) -> bool {
        self.ws_last_quote_at
            .read()
            .ok()
            .and_then(|guard| guard.get(symbol).copied())
            .is_some_and(|seen| seen.elapsed() < WS_QUOTE_FRESH)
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

        // Venue-native symbols for the whole universe, resolved once.
        let exchange_symbols: Vec<String> = self
            .symbols
            .iter()
            .map(|symbol| self.exchange_symbol(symbol).map(str::to_string))
            .collect::<Result<_>>()?;

        // Prefer one combined stream for the whole universe where the venue
        // supports it (Binance); fall back to one socket per symbol.
        let mut started = 0usize;
        match self
            .exchange
            .start_quote_websocket_batch(&exchange_symbols, quote_tx.clone())
            .await
        {
            Ok(true) => {
                started = self.symbols.len();
            }
            _ => {
                for exchange_symbol in &exchange_symbols {
                    if self
                        .exchange
                        .start_quote_websocket(exchange_symbol, quote_tx.clone())
                        .await
                        .is_ok()
                    {
                        started += 1;
                    }
                }
            }
        }

        if started != self.symbols.len() {
            return Err(anyhow!(
                "quote websocket unavailable for one or more symbols"
            ));
        }

        // A successful spawn doesn't mean the inner task connected. Bail out on
        // prolonged silence so the caller can fall back to REST polling.
        let mut watchdog = WS_FIRST_QUOTE_TIMEOUT;
        loop {
            match timeout(watchdog, quote_rx.recv()).await {
                Ok(Ok(signal)) => {
                    let Some(symbol) = self.reverse_symbol_map.get(&signal.symbol).cloned() else {
                        continue;
                    };

                    // Mark this symbol WS-fresh so the polling loop skips it.
                    self.mark_ws_quote(&symbol);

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
                    // Keep waiting rather than returning: the per-symbol tasks reconnect
                    // themselves and polling carries the load. Returning Err would re-spawn
                    // the whole batch and leak the previous tasks.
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

        // Binance can fetch the whole universe in one array-form bookTicker;
        // everyone else needs a call per symbol. Static per venue, so decide once.
        let use_batch = self.exchange.supports_batch_quotes();

        // Back off when every symbol fails for many consecutive ticks (exchange
        // down, network partition) instead of burning the pool. Reset on success.
        let mut consecutive_failed_ticks: u32 = 0;
        const FAILED_TICK_BACKOFF_THRESHOLD: u32 = 3;
        const MAX_FAILED_TICK_BACKOFF: Duration = Duration::from_secs(30);

        // Log failures on the healthy->failing edge only, and retire a symbol that
        // keeps failing while the venue as a whole answers: the signature of a pair
        // the venue doesn't list. Never retire during a full-venue outage.
        let mut health: HashMap<Symbol, SymbolHealth> = HashMap::new();
        // Retire a symbol after this many consecutive fails on an otherwise
        // healthy venue. Long enough to rule out a blip, short enough to
        // silence an unlisted pair quickly.
        const RETIRE_AFTER_FAILS: u32 = 10;

        let is_retired = |health: &HashMap<Symbol, SymbolHealth>, symbol: &Symbol| {
            health.get(symbol).map(|h| h.retired).unwrap_or(false)
        };

        loop {
            ticker.tick().await;

            // Gather this tick's per-symbol outcome, skipping retired symbols.
            // Batch venues issue one request; the rest issue one per symbol.
            let mut outcomes: Vec<(Symbol, std::result::Result<MarketData, String>)> = Vec::new();

            if use_batch {
                // Skip the REST batch entirely when every symbol already has a fresh WS
                // quote. Keeps Binance request weight near zero on the healthy path.
                let need_rest = self
                    .symbols
                    .iter()
                    .any(|symbol| !is_retired(&health, symbol) && !self.ws_quote_is_fresh(symbol));
                if !need_rest {
                    continue;
                }
                match self.exchange.get_market_data_batch(&[]).await {
                    Ok(map) => {
                        for symbol in &self.symbols {
                            if is_retired(&health, symbol) {
                                continue;
                            }
                            // WS already covers this one; don't republish from REST.
                            if self.ws_quote_is_fresh(symbol) {
                                continue;
                            }
                            let outcome = match self.exchange_symbol(symbol) {
                                Ok(ex) => match map.get(ex) {
                                    Some(market) => Ok(market.clone()),
                                    None => Err(format!(
                                        "symbol {ex} absent from batch bookTicker (not listed?)"
                                    )),
                                },
                                Err(error) => Err(error.to_string()),
                            };
                            outcomes.push((symbol.clone(), outcome));
                        }
                    }
                    Err(error) => {
                        // Whole batch failed - mark every non-retired symbol as
                        // failed so the outage path below handles it uniformly.
                        let error = error.to_string();
                        for symbol in &self.symbols {
                            if is_retired(&health, symbol) {
                                continue;
                            }
                            // A symbol the WS is still covering isn't failing
                            // just because the REST batch did - don't fold it
                            // into the outage/backoff bookkeeping.
                            if self.ws_quote_is_fresh(symbol) {
                                continue;
                            }
                            outcomes.push((symbol.clone(), Err(error.clone())));
                        }
                    }
                }
            } else {
                for symbol in &self.symbols {
                    if is_retired(&health, symbol) {
                        continue;
                    }
                    // WS overlay is actively covering this symbol - skip the
                    // per-symbol REST call and let the stream carry it.
                    if self.ws_quote_is_fresh(symbol) {
                        continue;
                    }
                    let outcome = match self.exchange_symbol(symbol) {
                        Ok(ex) => self
                            .exchange
                            .get_market_data(ex)
                            .await
                            .map_err(|error| error.to_string()),
                        Err(error) => Err(error.to_string()),
                    };
                    outcomes.push((symbol.clone(), outcome));
                }
            }

            // Nothing left to poll (every symbol retired). Idle on the tick.
            if outcomes.is_empty() {
                continue;
            }

            // Publish successes and fold failures into per-symbol health. We
            // defer all failure *logging* until after the loop, when we know
            // whether the venue was healthy this tick.
            let mut tick_had_success = false;
            for (symbol, outcome) in &outcomes {
                match outcome {
                    Ok(market) => {
                        tick_had_success = true;
                        let entry = health.entry(symbol.clone()).or_default();
                        if entry.warned {
                            info!(exchange = %self.id, symbol = %symbol, "REST quote poll recovered");
                        }
                        entry.fail_streak = 0;
                        entry.warned = false;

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
                    Err(error) => {
                        let entry = health.entry(symbol.clone()).or_default();
                        entry.fail_streak = entry.fail_streak.saturating_add(1);
                        entry.last_error = error.clone();
                    }
                }
            }

            if tick_had_success {
                consecutive_failed_ticks = 0;
                // Venue is healthy. Any still-failing symbol is suspect: log it
                // once (edge-triggered) and retire it once it's clearly not
                // listed here.
                for (symbol, outcome) in &outcomes {
                    if outcome.is_ok() {
                        continue;
                    }
                    let entry = health.entry(symbol.clone()).or_default();
                    if !entry.warned {
                        warn!(
                            exchange = %self.id,
                            symbol = %symbol,
                            error = %entry.last_error,
                            "REST quote poll failing for symbol; venue otherwise healthy"
                        );
                        entry.warned = true;
                    }
                    if !entry.retired && entry.fail_streak >= RETIRE_AFTER_FAILS {
                        entry.retired = true;
                        warn!(
                            exchange = %self.id,
                            symbol = %symbol,
                            fails = entry.fail_streak,
                            error = %entry.last_error,
                            "retiring symbol from REST polling: persistently failing on a healthy venue (likely not listed)"
                        );
                    }
                }
            } else {
                // Whole-venue outage. Don't retire (transient path). Collapse
                // the N per-symbol failures into one throttled summary instead
                // of flooding the log every tick.
                consecutive_failed_ticks = consecutive_failed_ticks.saturating_add(1);
                if consecutive_failed_ticks == 1 || consecutive_failed_ticks % 20 == 0 {
                    let sample = outcomes
                        .iter()
                        .find_map(|(_, o)| o.as_ref().err().cloned())
                        .unwrap_or_default();
                    warn!(
                        exchange = %self.id,
                        symbols = outcomes.len(),
                        consecutive_failed_ticks,
                        error = %sample,
                        "REST polling failing for all symbols; backing off"
                    );
                }
                if consecutive_failed_ticks >= FAILED_TICK_BACKOFF_THRESHOLD {
                    // 2^(n - threshold) x poll_every, capped: 250ms -> 500ms -> 1s -> ... -> 30s.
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

/// Per-symbol REST polling health, tracked inside `stream_quotes_polling`.
#[derive(Default)]
struct SymbolHealth {
    /// Consecutive failed ticks for this symbol (reset on any success).
    fail_streak: u32,
    /// Whether the edge-triggered "failing" WARN has already fired for the
    /// current streak - keeps a persistently-failing symbol from logging
    /// every tick.
    warned: bool,
    /// Once true, the symbol is dropped from polling for the rest of the
    /// process: it kept failing while the venue was healthy, so it's almost
    /// certainly not listed here.
    retired: bool,
    /// Last error seen, surfaced in the WARN / retirement log line.
    last_error: String,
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

    fn is_amm(&self) -> bool {
        self.exchange.get_type().is_amm()
    }

    fn latest_quote(&self, symbol: &Symbol) -> Option<Quote> {
        self.latest_quotes.read().ok()?.get(symbol).cloned()
    }

    async fn stream_quotes(&self, tx: mpsc::Sender<MarketEvent>) -> Result<()> {
        // Polling and the websocket overlay run concurrently. Polling stands down
        // per-symbol while the WS delivers fresh quotes and resumes when it goes
        // quiet, so a WS that stalls on connect can't block the fallback.
        let ws_tx = tx.clone();
        // Edge-triggered: WARN on healthy->stalled transition only. Subsequent
        // failed retries stay silent until the WS recovers (which logs INFO
        // once from inside stream_quotes_websocket).
        let stalled = Arc::new(AtomicBool::new(false));
        // Call this once; the per-symbol tasks reconnect themselves. Re-invoking on
        // stall re-spawned a fresh batch each cycle while the previous one still held
        // live sockets, exhausting the FD table.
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

        // OKX, CoinW and sometimes Bybit report filled_quantity = 0 even after a
        // successful IOC fill, so confirm with get_order before acking. An IOC sits
        // at New until the matching engine runs: microseconds in prod, but over a
        // second on Binance testnet, hence the 1.5s budget.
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

        // Still New after the poll budget means the order is genuinely resting.
        // Cancel it so we don't leak an open order the bot can't hedge against.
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
            // STUCK_NEW: tells the executor the order was placed and accepted but never
            // matched (some testnet engines treat IOC as GTC), so it's reclassified as
            // Stale rather than counted against success rate.
            let (prefix, explanation) = match response.status {
                OrderStatus::New => (
                    "STUCK_NEW: ",
                    "venue accepted the IOC order but never resolved it (matching engine stuck) - we cancelled it",
                ),
                OrderStatus::Canceled => (
                    "",
                    "IOC order was accepted but cancelled with 0 fill - our limit price didn't cross the current book (book moved or top-of-book moved away in the ~50–200ms between detection and arrival)",
                ),
                OrderStatus::Expired => (
                    "",
                    "IOC order was accepted but expired with 0 fill - same root cause as cancelled: limit price didn't cross before the IOC self-cancelled",
                ),
                OrderStatus::Rejected => (
                    "",
                    "venue rejected the order (filter/balance/permission issue - see venue error code above if present)",
                ),
                _ => ("", "order completed with 0 fill - unexpected status"),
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

    fn supports_order_book(&self) -> bool {
        self.exchange.supports_order_book()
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
            // silently - only log when a *futures* venue actually failed.
            Err(_error) => None,
        }
    }

    async fn get_symbol_filters(&self, symbol: &Symbol) -> Option<SymbolFilters> {
        // Canonical pair -> venue symbol (USDC/USDT -> USDCUSDT on Binance,
        // USDC-USDT on OKX). Missing mapping and venue rejection both give None.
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
        // A post-only order that would cross the spread is rejected by the venue.
        // That's not a failure, the executor reclassifies it as a skip.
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
                // A cancel racing a fill returns "order does not exist". The order is gone,
                // which is what cancel wanted, so treat it as success.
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
