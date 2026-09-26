//! Funding-rate data layer for the cash-and-carry strategy.
//!
//! A background poller asks every venue for its current funding rate / mark /
//! index (spot venues answer `None`, perp venues answer real data) and stores
//! the latest reading per `(venue, symbol)` in a shared [`FundingCache`]. The
//! carry scorer (stage 3) reads the cache to decide whether a delta-neutral
//! *long spot + short perp* position collects enough funding - annualized and
//! net of fees and basis - to be worth opening.
//!
//! This is intentionally the *first* thing built: it lets us observe the real
//! funding APR on live markets before any capital-touching machinery exists,
//! exactly the "validate the edge before building the engine" discipline the
//! cross-venue arb experience taught.

use crate::domain::{ExchangeId, FundingRate, Symbol};
use crate::venue::Venue;
use crate::shared_poll::SharedTtlCache;
use std::collections::HashMap;
use std::sync::{Arc, RwLock};
use std::time::Duration;
use tokio::time::{MissedTickBehavior, interval};
use tracing::{debug, info};

/// Default cadence for refreshing funding rates. Funding settles every 1-8h
/// and the *rate* drifts slowly, so a minute is ample - far below any
/// settlement interval, cheap on rate limits.
pub const DEFAULT_FUNDING_POLL: Duration = Duration::from_secs(60);

/// Thread-safe latest-reading cache keyed by `(venue, symbol)`. Cloning shares
/// the same underlying map (it's an `Arc`), so the poller and any reader hold
/// the same view.
#[derive(Clone, Default)]
pub struct FundingCache {
    inner: Arc<RwLock<HashMap<(ExchangeId, Symbol), FundingRate>>>,
}

impl FundingCache {
    pub fn new() -> Self {
        Self::default()
    }

    /// Store (or overwrite) the latest funding reading for its venue+symbol.
    pub fn insert(&self, rate: FundingRate) {
        if let Ok(mut guard) = self.inner.write() {
            guard.insert((rate.exchange.clone(), rate.symbol.clone()), rate);
        }
    }

    /// Latest reading for one venue+symbol, if any has been polled.
    pub fn get(&self, exchange: &ExchangeId, symbol: &Symbol) -> Option<FundingRate> {
        self.inner
            .read()
            .ok()?
            .get(&(exchange.clone(), symbol.clone()))
            .cloned()
    }

    /// Every reading currently cached (for the report / dashboard / scorer).
    pub fn snapshot(&self) -> Vec<FundingRate> {
        self.inner
            .read()
            .map(|guard| guard.values().cloned().collect())
            .unwrap_or_default()
    }
}

/// Funding readings shared across every profile's poller. See
/// [`crate::shared_poll`].
///
/// The poller runs once per profile and each one walks its whole
/// `(venue, symbol)` grid, but a funding rate is public, venue-wide data:
/// fifteen profiles that all trade BTC perps were making fifteen identical
/// requests a minute for one number, so request weight grew with tenant count
/// while the information did not.
///
/// Keyed on `(exchange, symbol)` rather than on the venue *instance*, which is
/// what lets the answer be shared at all: separate profiles hold separate
/// adapter objects — their own API keys — while asking the same venue the same
/// public question. A venue with no funding to report has its `None` cached
/// too, so profiles stop re-asking a spot venue that has nothing to say.
static SHARED: std::sync::LazyLock<SharedTtlCache<(ExchangeId, Symbol), Option<FundingRate>>> =
    std::sync::LazyLock::new(SharedTtlCache::new);

/// Read `venue`'s funding rate for `symbol`, serving a reading younger than
/// `ttl` from the shared cache instead of asking the venue again.
///
/// `ttl` is set by the caller below to a fraction of its own poll interval,
/// which bounds how stale a served reading can be. That bound is what makes
/// this safe: funding settles every one to eight hours and the rate drifts
/// slowly between settlements, so tens of seconds of extra age cannot change a
/// carry decision that a fresh sixty-second reading would have made
/// differently.
async fn memoized_funding_rate(
    venue: &Arc<dyn Venue>,
    symbol: &Symbol,
    ttl: Duration,
) -> Option<FundingRate> {
    SHARED
        .get_or_fetch(
            (venue.id().clone(), symbol.clone()),
            ttl,
            venue.funding_rate(symbol),
        )
        .await
}

/// Spawn the background funding poller. Walks every `(venue, symbol)` each
/// tick; venues without funding (spot) answer `None` instantly with no HTTP,
/// so it's safe to hand it the full venue list. Returns the task handle.
pub fn spawn_funding_poller(
    venues: Vec<Arc<dyn Venue>>,
    cache: FundingCache,
    poll_every: Duration,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let mut ticker = interval(poll_every);
        ticker.set_missed_tick_behavior(MissedTickBehavior::Skip);
        let mut announced = false;
        loop {
            ticker.tick().await;
            let mut polled = 0usize;
            // Three quarters of the interval: long enough that profiles whose
            // tickers are offset from each other still share one fetch, short
            // enough that a reading is never served older than roughly one and
            // three quarter poll intervals.
            let memo_ttl = poll_every.mul_f32(0.75);
            for venue in &venues {
                for symbol in venue.symbols() {
                    if let Some(rate) = memoized_funding_rate(venue, symbol, memo_ttl).await {
                        debug!(
                            exchange = %rate.exchange,
                            symbol = %rate.symbol,
                            rate = %rate.rate,
                            apr_pct = %rate.apr_pct().round_dp(2),
                            basis_bps = %rate.basis_bps().round_dp(2),
                            "funding rate polled"
                        );
                        cache.insert(rate);
                        polled += 1;
                    }
                }
            }
            // Announce once, after the first tick, so the operator can confirm
            // funding data is flowing (or that no perp venue is configured).
            if !announced {
                announced = true;
                if polled == 0 {
                    info!(
                        "funding poller: no perpetual venues report funding (configure a futures venue to enable carry)"
                    );
                } else {
                    info!(
                        venues_with_funding = polled,
                        "funding poller: live funding data flowing"
                    );
                }
            }
        }
    })
}

#[cfg(test)]
mod shared_memo_tests {
    use super::*;
    use crate::domain::{Balance, MarketEvent, OrderAck, OrderRequest, TradingFees};
    use anyhow::Result;
    use std::time::Instant;
    use async_trait::async_trait;
    use rust_decimal_macros::dec;
    use std::sync::atomic::{AtomicUsize, Ordering};

    /// A venue that answers funding instantly and counts how many times it was
    /// actually asked.
    struct CountingVenue {
        id: ExchangeId,
        fees: TradingFees,
        symbols: Vec<Symbol>,
        calls: Arc<AtomicUsize>,
    }

    impl CountingVenue {
        fn new(id: &str, symbol: &str, calls: Arc<AtomicUsize>) -> Arc<dyn Venue> {
            Arc::new(Self {
                id: ExchangeId(id.to_string()),
                fees: TradingFees {
                    taker_bps: dec!(10),
                    maker_bps: dec!(0),
                },
                symbols: vec![Symbol(symbol.to_string())],
                calls,
            })
        }
    }

    #[async_trait]
    impl Venue for CountingVenue {
        fn id(&self) -> &ExchangeId {
            &self.id
        }
        fn fees(&self) -> &TradingFees {
            &self.fees
        }
        fn symbols(&self) -> &[Symbol] {
            &self.symbols
        }
        async fn stream_quotes(&self, _tx: tokio::sync::mpsc::Sender<MarketEvent>) -> Result<()> {
            Ok(())
        }
        async fn place_order(&self, _order: OrderRequest) -> Result<OrderAck> {
            unreachable!("the memo test never places an order")
        }
        async fn balances(&self) -> Result<Vec<Balance>> {
            Ok(Vec::new())
        }
        async fn funding_rate(&self, symbol: &Symbol) -> Option<FundingRate> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            Some(FundingRate {
                exchange: self.id.clone(),
                symbol: symbol.clone(),
                rate: dec!(0.0001),
                interval_hours: 8,
                mark_price: dec!(100),
                index_price: dec!(100),
                next_funding_time_ms: 0,
                observed_at: Instant::now(),
            })
        }
    }

    /// The case this memo exists for: several profiles hold their OWN adapter
    /// for the same venue and ask the same public question. Only one request
    /// should reach the venue.
    #[tokio::test]
    async fn separate_profiles_asking_the_same_venue_share_one_request() {
        let calls = Arc::new(AtomicUsize::new(0));
        let symbol = Symbol("SHAREDPERP".to_string());
        // Distinct adapter objects, as separate profiles would hold.
        let profile_a = CountingVenue::new("memo-venue-a", "SHAREDPERP", calls.clone());
        let profile_b = CountingVenue::new("memo-venue-a", "SHAREDPERP", calls.clone());

        let first = memoized_funding_rate(&profile_a, &symbol, Duration::from_secs(60)).await;
        let second = memoized_funding_rate(&profile_b, &symbol, Duration::from_secs(60)).await;

        assert!(first.is_some() && second.is_some());
        assert_eq!(
            calls.load(Ordering::SeqCst),
            1,
            "the second profile must be served from the memo, not a second request"
        );
    }

    /// A zero TTL means every reading is already stale, so the memo must not
    /// hold anything back — the poller keeps its original behavior when the
    /// interval is short.
    #[tokio::test]
    async fn an_expired_entry_is_refetched() {
        let calls = Arc::new(AtomicUsize::new(0));
        let symbol = Symbol("EXPIREDPERP".to_string());
        let venue = CountingVenue::new("memo-venue-b", "EXPIREDPERP", calls.clone());

        memoized_funding_rate(&venue, &symbol, Duration::ZERO).await;
        memoized_funding_rate(&venue, &symbol, Duration::ZERO).await;

        assert_eq!(calls.load(Ordering::SeqCst), 2);
    }
}
