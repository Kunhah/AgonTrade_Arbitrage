//! Background L2 depth cache.
//!
//! Sizing wants to know how much depth stands behind the touch; the taker path
//! cannot afford to find out synchronously. A REST depth poll is a network
//! round-trip, and paying two of them (one per leg) before firing an IOC would
//! buy bigger fills at the cost of the fill itself - the quotes go stale while
//! we ask.
//!
//! So depth is polled off the hot path and read from cache. This is sound
//! because the two quantities decay at different rates: the touch moves tick by
//! tick, but the *shape* of the book a few levels down is far more persistent.
//! A snapshot that is a second old is a poor guide to the best price and a
//! serviceable guide to whether $500 or $50 rests behind it.
//!
//! The cache is advisory, never authoritative. Every entry carries an
//! observation time and is refused once stale, and a miss simply returns the
//! caller to top-of-book sizing - the behaviour that shipped before this
//! module existed.

use crate::domain::{ExchangeId, OrderBookSnapshot, Symbol};
use crate::shared_poll::SharedTtlCache;
use crate::venue::Venue;
use std::collections::HashMap;
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant};
use tracing::info;

/// Levels requested per poll. Deep enough to size a multi-hundred-dollar trade
/// on a thin alt, shallow enough that venues serve it from their cheapest
/// weight tier.
pub const DEPTH_LEVELS: u32 = 50;

/// How long a snapshot may be used for sizing. Past this the book's shape is no
/// longer evidence and the caller falls back to the touch.
pub const DEFAULT_MAX_AGE: Duration = Duration::from_millis(1_500);

/// Gap between refresh sweeps.
pub const DEFAULT_REFRESH_INTERVAL: Duration = Duration::from_millis(750);

/// Snapshots keyed by `(venue, symbol)`, written by the refresher task and read
/// by the sizing path.
#[derive(Debug)]
pub struct DepthCache {
    entries: RwLock<HashMap<(ExchangeId, Symbol), OrderBookSnapshot>>,
    max_age: Duration,
}

impl DepthCache {
    pub fn new(max_age: Duration) -> Self {
        Self {
            entries: RwLock::new(HashMap::new()),
            max_age,
        }
    }

    pub fn max_age(&self) -> Duration {
        self.max_age
    }

    /// Latest snapshot for `(exchange, symbol)`, or `None` when absent or too
    /// old to size from.
    pub fn get_fresh(&self, exchange: &ExchangeId, symbol: &Symbol) -> Option<OrderBookSnapshot> {
        let entries = self.entries.read().ok()?;
        let snapshot = entries.get(&(exchange.clone(), symbol.clone()))?;
        if snapshot.observed_at.elapsed() > self.max_age {
            return None;
        }
        Some(snapshot.clone())
    }

    pub fn insert(&self, snapshot: OrderBookSnapshot) {
        if let Ok(mut entries) = self.entries.write() {
            entries.insert(
                (snapshot.exchange.clone(), snapshot.symbol.clone()),
                snapshot,
            );
        }
    }

    /// Number of live (non-stale) entries. Diagnostics only.
    pub fn fresh_len(&self) -> usize {
        let Ok(entries) = self.entries.read() else {
            return 0;
        };
        entries
            .values()
            .filter(|snapshot| snapshot.observed_at.elapsed() <= self.max_age)
            .count()
    }
}

/// Order-book snapshots shared across every profile's depth refresher, so this
/// per-profile worker costs one set of requests process-wide rather than one
/// set per profile. See [`crate::shared_poll`].
static SHARED: std::sync::LazyLock<
    SharedTtlCache<(ExchangeId, Symbol), Option<OrderBookSnapshot>>,
> = std::sync::LazyLock::new(SharedTtlCache::new);

/// Spawn the refresher. Polls every `(venue, symbol)` pair the venue actually
/// lists, once per `interval`, forever.
///
/// Venues without a depth endpoint are dropped at startup rather than retried:
/// polling them can only ever fail, and a caller that keeps missing the cache
/// degrades to top-of-book sizing quietly, which looks identical to "this pair
/// is thin" from the outside. Say it once, at boot, instead.
pub fn spawn_refresher(
    cache: Arc<DepthCache>,
    exchanges: Vec<Arc<dyn Venue>>,
    symbols: Vec<Symbol>,
    interval: Duration,
) {
    let capable: Vec<Arc<dyn Venue>> = exchanges
        .into_iter()
        .filter(|venue| venue.supports_order_book())
        .collect();
    if capable.is_empty() {
        info!(
            "L2 depth sizing is enabled but no configured venue exposes an order-book endpoint; \
             sizing stays on top-of-book"
        );
        return;
    }
    info!(
        venues = capable.len(),
        symbols = symbols.len(),
        interval_ms = interval.as_millis() as u64,
        "L2 depth cache refresher started"
    );

    tokio::spawn(async move {
        loop {
            let started = Instant::now();
            for venue in &capable {
                // Only the pairs this venue lists; asking for the rest is a
                // guaranteed error response and burns rate-limit weight.
                let listed: Vec<Symbol> = venue
                    .symbols()
                    .iter()
                    .filter(|symbol| symbols.contains(symbol))
                    .cloned()
                    .collect();
                for symbol in listed {
                    // Shared across profiles: an order book is a global fact
                    // about a market, so N profiles polling the same venue and
                    // symbol cost one request per interval, not N. TTL sits just
                    // under the refresh interval so sharing suppresses only a
                    // redundant fetch, never delays a scheduled refresh.
                    let key = (venue.id().clone(), symbol.clone());
                    let snapshot = SHARED
                        .get_or_fetch(
                            key,
                            interval.mul_f32(0.9),
                            venue.order_book(&symbol, DEPTH_LEVELS),
                        )
                        .await;
                    if let Some(snapshot) = snapshot {
                        cache.insert(snapshot);
                    }
                }
            }
            // Fixed cadence rather than fixed sleep: a slow sweep should not
            // compound into an ever-widening refresh gap.
            let elapsed = started.elapsed();
            if elapsed < interval {
                tokio::time::sleep(interval - elapsed).await;
            }
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::domain::BookLevel;
    use rust_decimal_macros::dec;

    fn snapshot(exchange: &str, symbol: &str, observed_at: Instant) -> OrderBookSnapshot {
        OrderBookSnapshot {
            exchange: ExchangeId::new(exchange),
            symbol: Symbol::new(symbol),
            bids: vec![BookLevel {
                price: dec!(100),
                quantity: dec!(1),
            }],
            asks: vec![BookLevel {
                price: dec!(101),
                quantity: dec!(1),
            }],
            observed_at,
        }
    }

    #[test]
    fn returns_a_fresh_snapshot() {
        let cache = DepthCache::new(Duration::from_secs(5));
        cache.insert(snapshot("binance", "BTC/USDT", Instant::now()));
        assert!(
            cache
                .get_fresh(&ExchangeId::new("binance"), &Symbol::new("BTC/USDT"))
                .is_some()
        );
        assert_eq!(cache.fresh_len(), 1);
    }

    #[test]
    fn refuses_a_stale_snapshot() {
        let cache = DepthCache::new(Duration::from_millis(1));
        let old = Instant::now() - Duration::from_secs(10);
        cache.insert(snapshot("binance", "BTC/USDT", old));
        assert!(
            cache
                .get_fresh(&ExchangeId::new("binance"), &Symbol::new("BTC/USDT"))
                .is_none()
        );
        assert_eq!(cache.fresh_len(), 0);
    }

    #[test]
    fn misses_on_an_unknown_pair() {
        let cache = DepthCache::new(Duration::from_secs(5));
        cache.insert(snapshot("binance", "BTC/USDT", Instant::now()));
        assert!(
            cache
                .get_fresh(&ExchangeId::new("okx"), &Symbol::new("BTC/USDT"))
                .is_none()
        );
    }
}
