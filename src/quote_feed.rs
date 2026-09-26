//! Process-wide registry of shared market-data streams.
//!
//! Every profile used to build its own [`crate::exchange_adapter`], and every
//! adapter opened its own sockets. Two profiles both trading BTC/USDT on
//! Binance therefore held two identical top-of-book streams, three profiles
//! three, and a scanner running alongside them added another - all carrying
//! byte-for-byte the same payload. That multiplication, not the per-stream
//! volume, is what turns a handful of markets into tens of GB of inbound
//! transfer in a few hours.
//!
//! This module makes a stream a shared resource keyed by
//! `(venue, symbol, feed kind)`. The first subscriber opens the upstream
//! connection; every later subscriber for the same key attaches to the running
//! stream and the connection count stays flat as profiles are added.
//!
//! # Lifetime
//!
//! Sharing must not turn into leaking: a feed nobody wants has to actually
//! close, or the fix trades duplicate connections for immortal ones. The
//! ownership here is arranged so teardown is automatic rather than
//! bookkeeping anyone has to remember:
//!
//! * subscribers hold an `Arc<broadcast::Sender<_>>`, and the registry holds
//!   only a `Weak`, so the registry never keeps a feed alive by itself;
//! * the bridge task that pumps the upstream socket into the shared channel
//!   also holds only `Weak` handles. When the last subscriber drops, every
//!   upgrade fails, the bridge returns, and dropping its upstream receiver
//!   takes the venue's own socket task with it - each of those loops already
//!   exits once `receiver_count()` reaches zero.
//!
//! The bridge re-checks liveness on a timer as well as after each message, so
//! a feed whose venue has gone completely silent is still torn down promptly
//! instead of pinning a dead socket until the next quote that never arrives.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;

use anyhow::{Result, anyhow};
use once_cell::sync::Lazy;
use tokio::sync::broadcast;
use tracing::{info, warn};

use crate::exchanges::traits::{Exchange, ExchangeType, QuoteSignal};
use crate::telemetry;

/// Per-feed fan-out buffer. Matches the buffer the adapter used when it owned
/// the channel itself, so a slow consumer lags exactly as it did before.
const FEED_CAPACITY: usize = 2048;

/// How long a bridge waits on a silent upstream before re-checking whether
/// anyone still wants the feed. Bounds how long a dead socket can linger after
/// its last subscriber goes away.
const LIVENESS_CHECK: Duration = Duration::from_secs(30);

/// Which stream on a venue/symbol is being shared. Only top-of-book is shared
/// today; the key carries the kind so adding depth or trade streams later
/// cannot accidentally collide with quotes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum FeedKind {
    TopOfBook,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct FeedKey {
    venue: ExchangeType,
    symbol: String,
    kind: FeedKind,
}

type SharedSender = Arc<broadcast::Sender<QuoteSignal>>;

static REGISTRY: Lazy<Mutex<HashMap<FeedKey, Weak<broadcast::Sender<QuoteSignal>>>>> =
    Lazy::new(|| Mutex::new(HashMap::new()));

fn registry()
-> std::sync::MutexGuard<'static, HashMap<FeedKey, Weak<broadcast::Sender<QuoteSignal>>>> {
    REGISTRY.lock().unwrap_or_else(|error| {
        // A panic while holding this lock would leave the map intact; refusing
        // to serve feeds afterwards would be strictly worse than continuing.
        REGISTRY.clear_poison();
        error.into_inner()
    })
}

/// A handle on one shared `(venue, symbol, feed)` stream.
///
/// Holding it keeps the underlying connection open; dropping the last one for
/// a key closes it.
pub struct FeedSubscription {
    symbol: String,
    receiver: broadcast::Receiver<QuoteSignal>,
    /// Keeps the shared feed alive for as long as this subscription exists.
    _keepalive: SharedSender,
}

impl FeedSubscription {
    pub fn symbol(&self) -> &str {
        &self.symbol
    }

    pub async fn recv(&mut self) -> std::result::Result<QuoteSignal, broadcast::error::RecvError> {
        self.receiver.recv().await
    }
}

/// Number of shared feeds currently running.
pub fn active_feeds() -> usize {
    let mut registry = registry();
    registry.retain(|_, weak| weak.strong_count() > 0);
    registry.len()
}

/// Attach to the top-of-book stream for each of `symbols` on `exchange`,
/// opening upstream connections only for the keys that are not already served.
///
/// Returns one subscription per requested symbol, in request order. Fails if
/// any symbol could not be served, mirroring the adapter's existing contract:
/// a partially covered universe must fall back to REST rather than trade on a
/// silently incomplete picture. Feeds opened during a failed call are released
/// on the way out, so a failure costs no lingering sockets.
pub async fn subscribe_top_of_book(
    exchange: &Arc<dyn Exchange>,
    symbols: &[String],
) -> Result<Vec<FeedSubscription>> {
    let venue = exchange.get_type();

    // Claim keys under the lock so two profiles starting concurrently cannot
    // both decide they are the first subscriber and open two sockets.
    let mut existing: HashMap<String, SharedSender> = HashMap::new();
    let mut claimed: Vec<(String, SharedSender)> = Vec::new();
    {
        let mut registry = registry();
        registry.retain(|_, weak| weak.strong_count() > 0);

        for symbol in symbols {
            let key = FeedKey {
                venue: venue.clone(),
                symbol: symbol.clone(),
                kind: FeedKind::TopOfBook,
            };
            if let Some(sender) = registry.get(&key).and_then(Weak::upgrade) {
                telemetry::record_feed_reused();
                existing.insert(symbol.clone(), sender);
                continue;
            }
            // Duplicate symbols inside one request resolve here: the first
            // occurrence inserts, the rest find it above.
            let (sender, _) = broadcast::channel(FEED_CAPACITY);
            let sender = Arc::new(sender);
            registry.insert(key, Arc::downgrade(&sender));
            claimed.push((symbol.clone(), sender));
        }
    }

    if !claimed.is_empty()
        && let Err(error) = start_upstreams(exchange, &venue, &claimed).await
    {
        release(&venue, claimed.iter().map(|(symbol, _)| symbol.as_str()));
        return Err(error);
    }

    if !existing.is_empty() {
        info!(
            venue = ?venue,
            shared = existing.len(),
            opened = claimed.len(),
            "attached to shared market-data feeds"
        );
    }

    let mut senders = existing;
    senders.extend(claimed);

    symbols
        .iter()
        .map(|symbol| {
            let sender = senders
                .get(symbol)
                .ok_or_else(|| anyhow!("no shared feed for {symbol} on {venue:?}"))?;
            Ok(FeedSubscription {
                symbol: symbol.clone(),
                receiver: sender.subscribe(),
                _keepalive: Arc::clone(sender),
            })
        })
        .collect()
}

/// Open upstream connections for the newly-claimed keys, preferring one
/// combined socket for the whole set where the venue supports it.
async fn start_upstreams(
    exchange: &Arc<dyn Exchange>,
    venue: &ExchangeType,
    claimed: &[(String, SharedSender)],
) -> Result<()> {
    let wanted: Vec<String> = claimed.iter().map(|(symbol, _)| symbol.clone()).collect();
    let venue_label = format!("{venue:?}");

    let (upstream_tx, upstream_rx) = broadcast::channel(FEED_CAPACITY);
    if let Ok(true) = exchange
        .start_quote_websocket_batch(&wanted, upstream_tx)
        .await
    {
        telemetry::record_connection_opened(&venue_label);
        spawn_bridge(upstream_rx, claimed);
        return Ok(());
    }

    // Venue has no combined stream (or it refused): one socket per symbol.
    for (symbol, sender) in claimed {
        let (tx, rx) = broadcast::channel(FEED_CAPACITY);
        if let Err(error) = exchange.start_quote_websocket(symbol, tx).await {
            warn!(
                venue = ?venue,
                %symbol,
                %error,
                "quote websocket unavailable; REST polling will carry this venue"
            );
            return Err(anyhow!(
                "quote websocket unavailable for {symbol} on {venue:?}: {error}"
            ));
        }
        telemetry::record_connection_opened(&venue_label);
        spawn_bridge(rx, &[(symbol.clone(), Arc::clone(sender))]);
    }

    Ok(())
}

/// Pump one upstream socket into the shared per-symbol channels.
fn spawn_bridge(
    mut upstream: broadcast::Receiver<QuoteSignal>,
    outputs: &[(String, SharedSender)],
) {
    // Weak, never Arc: this task must not be what keeps a feed alive.
    let mut exact: HashMap<String, Weak<broadcast::Sender<QuoteSignal>>> = HashMap::new();
    let mut normalized: HashMap<String, Weak<broadcast::Sender<QuoteSignal>>> = HashMap::new();
    for (symbol, sender) in outputs {
        let weak = Arc::downgrade(sender);
        normalized.insert(normalize_symbol(symbol), weak.clone());
        exact.insert(symbol.clone(), weak);
    }

    tokio::spawn(async move {
        loop {
            match tokio::time::timeout(LIVENESS_CHECK, upstream.recv()).await {
                Ok(Ok(signal)) => {
                    // Venues are inconsistent about case and separators, so fall
                    // back to a normalized match rather than dropping the quote.
                    let route = exact
                        .get(&signal.symbol)
                        .or_else(|| normalized.get(&normalize_symbol(&signal.symbol)));
                    if let Some(sender) = route.and_then(Weak::upgrade) {
                        // A send with no receivers is not an error here: a
                        // subscriber between drops is normal.
                        let _ = sender.send(signal);
                    }
                    if all_dropped(&exact) {
                        break;
                    }
                }
                // Fan-out overflow: the shared channel is already the buffer,
                // so skip ahead rather than tearing the socket down.
                Ok(Err(broadcast::error::RecvError::Lagged(_))) => continue,
                Ok(Err(broadcast::error::RecvError::Closed)) => break,
                Err(_elapsed) => {
                    if all_dropped(&exact) {
                        break;
                    }
                }
            }
        }
        telemetry::record_feed_stopped();
    });
}

fn all_dropped(routes: &HashMap<String, Weak<broadcast::Sender<QuoteSignal>>>) -> bool {
    routes.values().all(|weak| weak.strong_count() == 0)
}

/// Drop registry entries for keys whose upstream never came up, so a later
/// attempt re-opens rather than attaching to a stream that will never speak.
fn release<'a>(venue: &ExchangeType, symbols: impl Iterator<Item = &'a str>) {
    let mut registry = registry();
    for symbol in symbols {
        registry.remove(&FeedKey {
            venue: venue.clone(),
            symbol: symbol.to_string(),
            kind: FeedKind::TopOfBook,
        });
    }
}

/// Upper-case alphanumerics only: `BTC-USDT`, `btc_usdt` and `BTCUSDT` all
/// collapse to the same routing key.
fn normalize_symbol(symbol: &str) -> String {
    symbol
        .chars()
        .filter(|character| character.is_alphanumeric())
        .flat_map(char::to_uppercase)
        .collect()
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use async_trait::async_trait;
    use chrono::Utc;
    use rust_decimal_macros::dec;
    use uuid::Uuid;

    use super::*;
    use crate::exchanges::traits::{
        AccountBalance, Kline, MarketData, OrderRequest, OrderResponse, Position, WebSocketSignal,
    };

    type ExResult<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;

    /// Counts sockets rather than trading: every assertion below is about how
    /// many upstream connections were opened for a given set of subscribers.
    struct CountingExchange {
        venue: ExchangeType,
        supports_batch: bool,
        batch_calls: Arc<AtomicUsize>,
        per_symbol_calls: Arc<AtomicUsize>,
        /// Senders handed to us by the registry, kept alive so the "socket"
        /// stays open and we can push quotes through it from a test.
        upstream: Arc<Mutex<Vec<broadcast::Sender<QuoteSignal>>>>,
    }

    impl CountingExchange {
        fn new(venue: ExchangeType, supports_batch: bool) -> Arc<Self> {
            Arc::new(Self {
                venue,
                supports_batch,
                batch_calls: Arc::new(AtomicUsize::new(0)),
                per_symbol_calls: Arc::new(AtomicUsize::new(0)),
                upstream: Arc::new(Mutex::new(Vec::new())),
            })
        }

        fn connections_opened(&self) -> usize {
            self.batch_calls.load(Ordering::Relaxed) + self.per_symbol_calls.load(Ordering::Relaxed)
        }

        /// Push a quote down every upstream "socket" this exchange handed out.
        fn emit(&self, symbol: &str) {
            for sender in self.upstream.lock().expect("upstream lock").iter() {
                let _ = sender.send(QuoteSignal {
                    symbol: symbol.to_string(),
                    bid_price: dec!(1),
                    ask_price: dec!(2),
                    bid_size: dec!(1),
                    ask_size: dec!(1),
                    timestamp: Utc::now(),
                    exchange_type: self.venue.clone(),
                });
            }
        }
    }

    #[async_trait]
    impl Exchange for CountingExchange {
        fn get_type(&self) -> ExchangeType {
            self.venue.clone()
        }

        async fn start_quote_websocket_batch(
            &self,
            _symbols: &[String],
            signal_sender: broadcast::Sender<QuoteSignal>,
        ) -> ExResult<bool> {
            if !self.supports_batch {
                return Ok(false);
            }
            self.batch_calls.fetch_add(1, Ordering::Relaxed);
            self.upstream
                .lock()
                .expect("upstream lock")
                .push(signal_sender);
            Ok(true)
        }

        async fn start_quote_websocket(
            &self,
            _symbol: &str,
            signal_sender: broadcast::Sender<QuoteSignal>,
        ) -> ExResult<()> {
            self.per_symbol_calls.fetch_add(1, Ordering::Relaxed);
            self.upstream
                .lock()
                .expect("upstream lock")
                .push(signal_sender);
            Ok(())
        }

        // Nothing below participates in feed sharing.
        async fn get_symbols(&self) -> ExResult<Vec<String>> {
            Ok(Vec::new())
        }
        async fn get_market_data(&self, _symbol: &str) -> ExResult<MarketData> {
            Err("unused".into())
        }
        async fn place_order(&self, _order: OrderRequest) -> ExResult<OrderResponse> {
            Err("unused".into())
        }
        async fn cancel_order(&self, _symbol: &str, _order_id: &str) -> ExResult<()> {
            Err("unused".into())
        }
        async fn get_order(&self, _symbol: &str, _order_id: &str) -> ExResult<OrderResponse> {
            Err("unused".into())
        }
        async fn get_balances(&self) -> ExResult<Vec<AccountBalance>> {
            Ok(Vec::new())
        }
        async fn get_positions(&self) -> ExResult<Vec<Position>> {
            Ok(Vec::new())
        }
        async fn set_leverage(&self, _symbol: &str, _leverage: u32) -> ExResult<()> {
            Ok(())
        }
        async fn get_klines(
            &self,
            _symbol: &str,
            _interval: &str,
            _limit: Option<u32>,
        ) -> ExResult<Vec<Kline>> {
            Ok(Vec::new())
        }
        async fn start_kline_websocket(
            &self,
            _symbol: &str,
            _timeframe: &str,
            _bot_id: Uuid,
            _signal_sender: broadcast::Sender<WebSocketSignal>,
        ) -> ExResult<()> {
            Ok(())
        }
        async fn stop_kline_websocket(&self, _bot_id: Uuid) -> ExResult<()> {
            Ok(())
        }
    }

    /// Registry keys include the venue, and the map is process-wide, so tests
    /// must not share a venue or they will see each other's feeds.
    fn unique_venue(seed: usize) -> ExchangeType {
        // Distinct fieldless variants, one per test that needs isolation.
        match seed {
            0 => ExchangeType::CoinW,
            1 => ExchangeType::SushiSwap,
            2 => ExchangeType::PancakeSwap,
            3 => ExchangeType::GmxV2,
            _ => ExchangeType::OnChain,
        }
    }

    /// The whole point: a second profile wanting the same venue/symbol must
    /// attach to the running stream, not open a second identical socket.
    #[tokio::test]
    async fn a_second_subscriber_reuses_the_running_feed() {
        let exchange = CountingExchange::new(unique_venue(0), false);
        let venue: Arc<dyn Exchange> = exchange.clone();
        let symbols = vec!["BTCUSDT".to_string(), "ETHUSDT".to_string()];

        let first = subscribe_top_of_book(&venue, &symbols)
            .await
            .expect("first profile subscribes");
        assert_eq!(exchange.connections_opened(), 2, "one socket per symbol");

        let second = subscribe_top_of_book(&venue, &symbols)
            .await
            .expect("second profile subscribes");
        assert_eq!(
            exchange.connections_opened(),
            2,
            "second profile must not open duplicate sockets"
        );

        // Both subscribers see the same upstream quote.
        let mut first = first;
        let mut second = second;
        exchange.emit("BTCUSDT");
        assert_eq!(
            first[0].recv().await.expect("first sees quote").symbol,
            "BTCUSDT"
        );
        assert_eq!(
            second[0].recv().await.expect("second sees quote").symbol,
            "BTCUSDT"
        );
    }

    /// A partially overlapping universe should only pay for the new symbols.
    #[tokio::test]
    async fn overlapping_universes_open_only_the_missing_symbols() {
        let exchange = CountingExchange::new(unique_venue(1), false);
        let venue: Arc<dyn Exchange> = exchange.clone();

        let _a = subscribe_top_of_book(&venue, &["BTCUSDT".to_string(), "ETHUSDT".to_string()])
            .await
            .expect("first subscribes");
        assert_eq!(exchange.connections_opened(), 2);

        let _b = subscribe_top_of_book(&venue, &["ETHUSDT".to_string(), "SOLUSDT".to_string()])
            .await
            .expect("second subscribes");
        assert_eq!(
            exchange.connections_opened(),
            3,
            "only SOLUSDT was missing, so exactly one new socket"
        );
    }

    /// Venues with a combined stream must still get exactly one connection for
    /// the whole newly-claimed set.
    #[tokio::test]
    async fn a_batch_venue_opens_one_connection_for_the_set() {
        let exchange = CountingExchange::new(unique_venue(2), true);
        let venue: Arc<dyn Exchange> = exchange.clone();

        let _first = subscribe_top_of_book(
            &venue,
            &[
                "BTCUSDT".to_string(),
                "ETHUSDT".to_string(),
                "SOLUSDT".to_string(),
            ],
        )
        .await
        .expect("subscribes");

        assert_eq!(exchange.batch_calls.load(Ordering::Relaxed), 1);
        assert_eq!(exchange.per_symbol_calls.load(Ordering::Relaxed), 0);

        let _second = subscribe_top_of_book(&venue, &["BTCUSDT".to_string()])
            .await
            .expect("subscribes");
        assert_eq!(
            exchange.batch_calls.load(Ordering::Relaxed),
            1,
            "already covered by the combined stream"
        );
    }

    /// Sharing must not become leaking: once the last subscriber is gone the
    /// key has to leave the registry so the socket can close and a later
    /// subscriber gets a genuinely fresh stream.
    #[tokio::test]
    async fn dropping_the_last_subscriber_releases_the_feed() {
        let exchange = CountingExchange::new(unique_venue(3), false);
        let venue: Arc<dyn Exchange> = exchange.clone();
        let symbols = vec!["BTCUSDT".to_string()];

        let first = subscribe_top_of_book(&venue, &symbols)
            .await
            .expect("subscribes");
        assert_eq!(exchange.connections_opened(), 1);
        drop(first);

        let _second = subscribe_top_of_book(&venue, &symbols)
            .await
            .expect("subscribes again");
        assert_eq!(
            exchange.connections_opened(),
            2,
            "a released key must re-open rather than attach to a dead feed"
        );
    }

    /// The teardown mechanism itself. The bridge holds the only receiver on the
    /// venue's upstream channel, and every venue socket loop exits once its
    /// `receiver_count()` reaches zero. So "the socket closes" *is* the
    /// upstream receiver count going to zero after the last subscriber drops -
    /// and it must happen on the liveness timer even though this feed never
    /// receives another quote to trigger the post-message check.
    #[tokio::test(start_paused = true)]
    async fn a_silent_feed_still_tears_down_after_its_last_subscriber() {
        let exchange = CountingExchange::new(unique_venue(4), false);
        let venue: Arc<dyn Exchange> = exchange.clone();

        let subscription = subscribe_top_of_book(&venue, &["BTCUSDT".to_string()])
            .await
            .expect("subscribes");

        let upstream = exchange
            .upstream
            .lock()
            .expect("upstream lock")
            .first()
            .cloned()
            .expect("socket opened");
        // Let the bridge task reach its first await, so its liveness deadline is
        // registered against the current (paused) clock rather than a later one.
        tokio::task::yield_now().await;
        assert_eq!(upstream.receiver_count(), 1, "bridge is listening");

        drop(subscription);
        // No quote arrives - only the liveness timer can notice.
        tokio::time::advance(LIVENESS_CHECK * 2).await;
        for _ in 0..8 {
            tokio::task::yield_now().await;
        }

        assert_eq!(
            upstream.receiver_count(),
            0,
            "bridge must release the upstream socket once nobody wants the feed"
        );
    }

    #[test]
    fn symbol_normalization_collapses_venue_spelling() {
        assert_eq!(normalize_symbol("BTC-USDT"), "BTCUSDT");
        assert_eq!(normalize_symbol("btc_usdt"), "BTCUSDT");
        assert_eq!(normalize_symbol("BTCUSDT"), "BTCUSDT");
    }
}
