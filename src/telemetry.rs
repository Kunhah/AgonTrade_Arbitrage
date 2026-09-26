//! Cheap process-wide counters for the network-heavy paths.
//!
//! The arbitrage service's cost is almost entirely outbound connections and
//! inbound market data, and that cost was previously invisible: a deployment
//! could pull tens of GB in hours with nothing in the logs or API to say which
//! venue, which subsystem, or how much of it was redundant. These counters
//! exist so the next capacity question is answered by reading
//! `GET /api/v1/observability` instead of by packet-counting on the host.
//!
//! Everything here is deliberately coarse. Counters are only touched on events
//! that already involve a syscall or an allocation - opening a feed, issuing a
//! REST request, consulting a cache - never per websocket message, so the
//! bookkeeping can never become the thing that costs CPU.

use std::collections::BTreeMap;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};

use once_cell::sync::Lazy;
use serde::Serialize;

static VENUES: Lazy<Mutex<BTreeMap<String, VenueCounters>>> =
    Lazy::new(|| Mutex::new(BTreeMap::new()));

/// Feed sharing. `reused` is the whole point of the registry: it counts the
/// duplicate connections that were *not* opened because another profile or
/// scanner already had that `(venue, symbol, feed)` stream running.
static FEEDS_STARTED: AtomicU64 = AtomicU64::new(0);
static FEEDS_REUSED: AtomicU64 = AtomicU64::new(0);
static FEEDS_STOPPED: AtomicU64 = AtomicU64::new(0);

static CACHE_HITS: AtomicU64 = AtomicU64::new(0);
static CACHE_MISSES: AtomicU64 = AtomicU64::new(0);

static SCANNER_RUNS: Lazy<Mutex<BTreeMap<String, u64>>> = Lazy::new(|| Mutex::new(BTreeMap::new()));

#[derive(Debug, Default, Clone, Serialize)]
pub struct VenueCounters {
    /// REST/RPC requests issued to this venue.
    pub requests: u64,
    /// Upstream market-data connections opened for this venue.
    pub connections_opened: u64,
    /// Response bytes read from this venue, where the read path had a length to
    /// report. Websocket frames are not counted - see the module note.
    pub bytes_in: u64,
}

/// One REST/RPC request was issued to `venue`.
pub fn record_request(venue: &str) {
    with_venue(venue, |counters| counters.requests += 1);
}

/// `bytes` of response body were read from `venue`.
pub fn record_bytes_in(venue: &str, bytes: u64) {
    with_venue(venue, |counters| counters.bytes_in += bytes);
}

/// A new upstream market-data connection was opened to `venue`.
pub fn record_connection_opened(venue: &str) {
    FEEDS_STARTED.fetch_add(1, Ordering::Relaxed);
    with_venue(venue, |counters| counters.connections_opened += 1);
}

/// A subscriber attached to a `(venue, symbol, feed)` stream that was already
/// running, so no new connection was opened.
pub fn record_feed_reused() {
    FEEDS_REUSED.fetch_add(1, Ordering::Relaxed);
}

/// The last subscriber of a shared feed went away and the stream was torn down.
pub fn record_feed_stopped() {
    FEEDS_STOPPED.fetch_add(1, Ordering::Relaxed);
}

pub fn record_cache_hit() {
    CACHE_HITS.fetch_add(1, Ordering::Relaxed);
}

pub fn record_cache_miss() {
    CACHE_MISSES.fetch_add(1, Ordering::Relaxed);
}

/// One full cycle of a named scanner completed.
pub fn record_scanner_run(scanner: &str) {
    let mut runs = SCANNER_RUNS.lock().unwrap_or_else(|error| {
        SCANNER_RUNS.clear_poison();
        error.into_inner()
    });
    *runs.entry(scanner.to_string()).or_insert(0) += 1;
}

fn with_venue(venue: &str, update: impl FnOnce(&mut VenueCounters)) {
    let mut venues = VENUES.lock().unwrap_or_else(|error| {
        VENUES.clear_poison();
        error.into_inner()
    });
    update(venues.entry(venue.to_string()).or_default());
}

#[derive(Debug, Clone, Serialize)]
pub struct FeedCounters {
    /// Shared feeds currently running (live upstream connections).
    pub active: usize,
    pub started: u64,
    pub reused: u64,
    pub stopped: u64,
}

#[derive(Debug, Clone, Serialize)]
pub struct CacheCounters {
    pub hits: u64,
    pub misses: u64,
    /// `None` until the first lookup, so an untouched cache is not reported as
    /// a 0% hit rate.
    pub hit_rate: Option<f64>,
}

#[derive(Debug, Clone, Serialize)]
pub struct Snapshot {
    pub feeds: FeedCounters,
    pub caches: CacheCounters,
    pub venues: BTreeMap<String, VenueCounters>,
    pub scanner_runs: BTreeMap<String, u64>,
}

/// Read every counter. `active_feeds` is passed in rather than tracked here so
/// the live number comes from the registry that actually owns the streams.
pub fn snapshot(active_feeds: usize) -> Snapshot {
    let hits = CACHE_HITS.load(Ordering::Relaxed);
    let misses = CACHE_MISSES.load(Ordering::Relaxed);
    let lookups = hits + misses;

    Snapshot {
        feeds: FeedCounters {
            active: active_feeds,
            started: FEEDS_STARTED.load(Ordering::Relaxed),
            reused: FEEDS_REUSED.load(Ordering::Relaxed),
            stopped: FEEDS_STOPPED.load(Ordering::Relaxed),
        },
        caches: CacheCounters {
            hits,
            misses,
            hit_rate: (lookups > 0).then(|| hits as f64 / lookups as f64),
        },
        venues: VENUES
            .lock()
            .unwrap_or_else(|error| {
                VENUES.clear_poison();
                error.into_inner()
            })
            .clone(),
        scanner_runs: SCANNER_RUNS
            .lock()
            .unwrap_or_else(|error| {
                SCANNER_RUNS.clear_poison();
                error.into_inner()
            })
            .clone(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// An untouched cache must not read as "0% hit rate" - that would look like
    /// a broken cache in the dashboard rather than an unused one.
    #[test]
    fn hit_rate_is_absent_until_the_cache_is_used() {
        let hits = CACHE_HITS.load(Ordering::Relaxed);
        let misses = CACHE_MISSES.load(Ordering::Relaxed);
        let snapshot = snapshot(0);
        if hits + misses == 0 {
            assert!(snapshot.caches.hit_rate.is_none());
        } else {
            assert!(snapshot.caches.hit_rate.is_some());
        }
    }

    #[test]
    fn venue_counters_accumulate_per_venue() {
        record_request("telemetry-test-venue");
        record_bytes_in("telemetry-test-venue", 1_024);
        record_connection_opened("telemetry-test-venue");

        let snapshot = snapshot(1);
        let counters = snapshot
            .venues
            .get("telemetry-test-venue")
            .expect("venue recorded");
        assert!(counters.requests >= 1);
        assert!(counters.bytes_in >= 1_024);
        assert!(counters.connections_opened >= 1);
        assert_eq!(snapshot.feeds.active, 1);
    }
}
