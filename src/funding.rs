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
            for venue in &venues {
                for symbol in venue.symbols() {
                    if let Some(rate) = venue.funding_rate(symbol).await {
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
