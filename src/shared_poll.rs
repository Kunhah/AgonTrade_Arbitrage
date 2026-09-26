//! Deduplicates identical polls across profiles.
//!
//! Several background refreshers are spawned once *per active profile*: the
//! funding poller, the L2 depth refresher, the grid-range refresher. Each walks
//! the full `(venue, symbol)` list on its own timer. Two profiles trading the
//! same market therefore issued two byte-identical requests every cycle, three
//! profiles three - the same per-profile multiplication that
//! [`crate::quote_feed`] removed for websocket streams, on the REST side.
//!
//! What makes this safe to collapse is that none of these readings depend on
//! *who* is asking. A funding rate, an order book and a daily range are global
//! facts about a market. The first profile to fetch one publishes it here and
//! the rest read it, so N profiles cost one request per key per interval.
//!
//! Entries expire, so a hit can only ever suppress a *redundant* fetch. Callers
//! pass a TTL slightly below their own poll interval, which means a reading is
//! never served staler than that caller would have tolerated anyway - sharing
//! reduces request count without reducing freshness.

use std::collections::HashMap;
use std::hash::Hash;
use std::sync::RwLock;
use std::time::{Duration, Instant};

use crate::telemetry;

/// A process-wide `key -> (fetched_at, value)` map with per-call TTLs.
///
/// Held in a `LazyLock` static at each use site.
pub struct SharedTtlCache<K, V> {
    inner: RwLock<HashMap<K, (Instant, V)>>,
}

impl<K, V> Default for SharedTtlCache<K, V>
where
    K: Eq + Hash + Clone,
    V: Clone,
{
    fn default() -> Self {
        Self::new()
    }
}

impl<K, V> SharedTtlCache<K, V>
where
    K: Eq + Hash + Clone,
    V: Clone,
{
    pub fn new() -> Self {
        Self {
            inner: RwLock::new(HashMap::new()),
        }
    }

    /// Return a cached value newer than `ttl`, or run `fetch` and publish it.
    ///
    /// Two callers racing on a cold key may both fetch. That is deliberate:
    /// holding a lock across an await to prevent it would serialize every
    /// profile behind the slowest venue, which costs far more than the
    /// occasional duplicate request it would save.
    pub async fn get_or_fetch<F>(&self, key: K, ttl: Duration, fetch: F) -> V
    where
        F: Future<Output = V>,
    {
        if let Ok(guard) = self.inner.read()
            && let Some((fetched_at, value)) = guard.get(&key)
            && fetched_at.elapsed() < ttl
        {
            telemetry::record_cache_hit();
            return value.clone();
        }
        telemetry::record_cache_miss();

        let value = fetch.await;

        if let Ok(mut guard) = self.inner.write() {
            guard.insert(key, (Instant::now(), value.clone()));
            // Bound the map so venues or symbols that are reconfigured away do
            // not accumulate forever in a long-running process.
            guard.retain(|_, (fetched_at, _)| {
                fetched_at.elapsed() < ttl.saturating_mul(10).max(Duration::from_secs(600))
            });
        }

        value
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    /// The reason this module exists: repeated callers within the TTL must
    /// collapse onto a single underlying fetch.
    #[tokio::test]
    async fn concurrent_profiles_collapse_onto_one_fetch() {
        let cache: SharedTtlCache<&str, u32> = SharedTtlCache::new();
        let calls = Arc::new(AtomicUsize::new(0));

        for _ in 0..5 {
            let calls = Arc::clone(&calls);
            let value = cache
                .get_or_fetch("k", Duration::from_secs(60), async move {
                    calls.fetch_add(1, Ordering::Relaxed);
                    7u32
                })
                .await;
            assert_eq!(value, 7);
        }

        assert_eq!(calls.load(Ordering::Relaxed), 1);
    }

    /// Sharing must not extend staleness: past the TTL the next caller pays.
    #[tokio::test]
    async fn an_expired_entry_is_refetched() {
        let cache: SharedTtlCache<&str, u32> = SharedTtlCache::new();
        let calls = Arc::new(AtomicUsize::new(0));

        for _ in 0..3 {
            let calls = Arc::clone(&calls);
            cache
                .get_or_fetch("k", Duration::ZERO, async move {
                    calls.fetch_add(1, Ordering::Relaxed);
                    1u32
                })
                .await;
        }

        assert_eq!(
            calls.load(Ordering::Relaxed),
            3,
            "a zero TTL must never serve a cached value"
        );
    }

    #[tokio::test]
    async fn distinct_keys_do_not_share_values() {
        let cache: SharedTtlCache<&str, u32> = SharedTtlCache::new();
        let ttl = Duration::from_secs(60);

        assert_eq!(cache.get_or_fetch("a", ttl, async { 1u32 }).await, 1);
        assert_eq!(cache.get_or_fetch("b", ttl, async { 2u32 }).await, 2);
        // Both still served from their own entries.
        assert_eq!(cache.get_or_fetch("a", ttl, async { 99u32 }).await, 1);
        assert_eq!(cache.get_or_fetch("b", ttl, async { 99u32 }).await, 2);
    }
}
