//! Daily-bar seed for the stablecoin grid's range measurement.
//!
//! The grid will only bid a support if the market has shown it can travel back
//! up to the resistance it intends to sell into. The runtime measures that from
//! its own tape, which is honest but has a hole in it: the tape starts empty.
//! For the first window after a restart the bot cannot distinguish "this pair
//! does not move" from "I have not been watching long enough to see it move",
//! and it resolves that ambiguity by refusing to trade - so every deploy costs a
//! day of entries on exactly the slow-oscillating markets the strategy is for.
//!
//! Venues publish the answer. A thin stablecoin that prints twice a day leaves
//! nothing useful in a live tape sampled for ten minutes and a perfectly clear
//! record in its daily candles: Bybit's TUSD/USDT shows a 60 bps low-to-later-
//! high swing over any recent fortnight you care to measure. This module keeps
//! that figure per `(venue, symbol)`, refreshed slowly in the background, and
//! the aggregator takes whichever of the live and historical measures is larger.
//!
//! Three properties keep this from becoming a licence to trade dead markets.
//! The lookback is short - a fortnight, not the year the screener audits - so a
//! pair that stopped oscillating stops qualifying within days. The statistic is
//! a *forward* swing, which scores a one-way slide at approximately nothing
//! however dramatic it was, so a coin that depegged and stayed down never reads
//! as a wide range. And it is the *typical* swing rather than the largest one
//! (see [`crate::stablecoin_grid::typical_forward_swing_bps`]): over ninety days
//! Binance's USDC/USDT, the least tradeable stablecoin market there is, shows a
//! 213 bps maximum swing from a single anomalous session and a typical one of
//! 5.9 bps. Only the second of those numbers is about the market.
//!
//! Like the depth cache, this is advisory: a miss simply leaves the live
//! measurement in charge, which is the behaviour that shipped before it existed.

use crate::domain::{ExchangeId, Symbol};
use crate::exchanges::factory::ExchangeFactory;
use crate::exchanges::traits::ExchangeType;
use rust_decimal::Decimal;
use std::collections::HashMap;
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant};
use tracing::{debug, info, warn};

/// Trailing days the swing is measured over. Long enough to contain several
/// oscillations of a pair that moves a couple of times a week, short enough
/// that a market going quiet is reflected within days rather than months.
pub const DEFAULT_LOOKBACK_DAYS: usize = 14;

/// Days the swing may look forward for its exit, matching the strategy's own
/// hold horizon (`stablecoin_max_hold_secs`, three days).
pub const DEFAULT_HORIZON_DAYS: usize = 3;

/// Gap between refresh sweeps. Daily bars change once a day; this is frequent
/// enough to pick up a new one promptly and rare enough to be invisible to
/// every venue's rate limiter.
pub const DEFAULT_REFRESH_INTERVAL: Duration = Duration::from_secs(1_800);

/// How long a measurement may be used for. Generous, because the quantity it
/// describes moves on a scale of days - but not unbounded, so a venue whose
/// history endpoint starts failing stops vouching for its pairs instead of
/// vouching for them forever.
pub const DEFAULT_MAX_AGE: Duration = Duration::from_secs(6 * 3_600);

#[derive(Debug, Clone, Copy)]
struct Entry {
    forward_swing_bps: Decimal,
    observed_at: Instant,
}

/// Historical forward-swing measurements keyed by `(venue, symbol)`, written by
/// the refresher task and read by the entry path.
#[derive(Debug)]
pub struct GridRangeCache {
    entries: RwLock<HashMap<(ExchangeId, Symbol), Entry>>,
    max_age: Duration,
}

impl GridRangeCache {
    pub fn new(max_age: Duration) -> Self {
        Self {
            entries: RwLock::new(HashMap::new()),
            max_age,
        }
    }

    /// Latest measurement for `(exchange, symbol)`, or `None` when absent or
    /// too old to vouch for the pair.
    pub fn forward_swing_bps(&self, exchange: &ExchangeId, symbol: &Symbol) -> Option<Decimal> {
        let entries = self.entries.read().ok()?;
        let entry = entries.get(&(exchange.clone(), symbol.clone()))?;
        if entry.observed_at.elapsed() > self.max_age {
            return None;
        }
        Some(entry.forward_swing_bps)
    }

    pub fn insert(&self, exchange: ExchangeId, symbol: Symbol, forward_swing_bps: Decimal) {
        if let Ok(mut entries) = self.entries.write() {
            entries.insert(
                (exchange, symbol),
                Entry {
                    forward_swing_bps,
                    observed_at: Instant::now(),
                },
            );
        }
    }

    /// Number of live (non-stale) measurements. Diagnostics only.
    pub fn fresh_len(&self) -> usize {
        self.entries
            .read()
            .map(|entries| {
                entries
                    .values()
                    .filter(|entry| entry.observed_at.elapsed() <= self.max_age)
                    .count()
            })
            .unwrap_or(0)
    }
}

/// The name [`crate::stablecoin_screener::fetch_daily_bars`] knows this venue
/// by. `None` for venues with no daily-history implementation - they simply
/// stay on the live measurement rather than being skipped from trading.
fn history_venue_key(exchange_type: &ExchangeType) -> Option<&'static str> {
    Some(match exchange_type {
        ExchangeType::BinanceSpot => "binance",
        ExchangeType::Bybit => "bybit",
        ExchangeType::MEXC => "mexc",
        ExchangeType::KuCoin => "kucoin",
        ExchangeType::OKX => "okx",
        ExchangeType::Kraken => "kraken",
        ExchangeType::CoinEx => "coinex",
        _ => return None,
    })
}

/// The forward swing contained in the trailing `lookback_days` of `bars`.
///
/// Split out from the fetch so the arithmetic is testable without a network:
/// the bars are sorted here rather than trusted, because venues disagree on
/// candle ordering and a reversed series would silently invert "later".
pub fn recent_forward_swing_bps(
    bars: &[crate::stablecoin_grid::DailyBar],
    lookback_days: usize,
) -> Decimal {
    let mut usable: Vec<&crate::stablecoin_grid::DailyBar> = bars
        .iter()
        .filter(|bar| bar.high > Decimal::ZERO && bar.low > Decimal::ZERO && bar.high >= bar.low)
        .collect();
    usable.sort_by_key(|bar| bar.timestamp_ms);
    usable.dedup_by_key(|bar| bar.timestamp_ms);
    let start = usable.len().saturating_sub(lookback_days.max(1));
    let series: Vec<(Decimal, Decimal)> = usable[start..]
        .iter()
        .map(|bar| (bar.high, bar.low))
        .collect();
    crate::stablecoin_grid::typical_forward_swing_bps(&series, DEFAULT_HORIZON_DAYS).round_dp(2)
}

/// Poll daily bars for every `(venue, symbol)` the grid might trade and keep
/// their recent forward swing in `cache`.
///
/// `markets` pairs each venue's id with the exchange type that names it to the
/// history endpoints and the canonical symbols configured on it.
pub fn spawn_refresher(
    cache: Arc<GridRangeCache>,
    markets: Vec<(ExchangeId, ExchangeType, Vec<Symbol>)>,
    lookback_days: usize,
    interval: Duration,
) {
    let capable: Vec<(ExchangeId, &'static str, ExchangeType, Vec<Symbol>)> = markets
        .into_iter()
        .filter_map(|(id, exchange_type, symbols)| {
            let key = history_venue_key(&exchange_type)?;
            let symbols: Vec<Symbol> = symbols
                .into_iter()
                .filter(|symbol| crate::config::is_stable_pair(&symbol.0))
                .collect();
            (!symbols.is_empty()).then_some((id, key, exchange_type, symbols))
        })
        .collect();
    if capable.is_empty() {
        info!(
            "stablecoin grid is enabled but no configured venue publishes daily history for its \
             pairs; the range measurement stays on the live tape and needs a full window to warm up"
        );
        return;
    }
    let client = match reqwest::Client::builder()
        .timeout(Duration::from_secs(15))
        .build()
    {
        Ok(client) => client,
        Err(error) => {
            warn!(%error, "grid range cache could not build an HTTP client; staying on the live tape");
            return;
        }
    };
    info!(
        venues = capable.len(),
        lookback_days,
        interval_secs = interval.as_secs(),
        "stablecoin grid range history refresher started"
    );

    tokio::spawn(async move {
        loop {
            let started = Instant::now();
            for (venue_id, venue_key, exchange_type, symbols) in &capable {
                for symbol in symbols {
                    let native =
                        ExchangeFactory::canonical_exchange_symbol(exchange_type, &symbol.0);
                    match crate::stablecoin_screener::fetch_daily_bars(&client, venue_key, &native)
                        .await
                    {
                        Ok(bars) if !bars.is_empty() => {
                            let swing = recent_forward_swing_bps(&bars, lookback_days);
                            debug!(
                                venue = %venue_id,
                                symbol = %symbol,
                                swing_bps = %swing,
                                bars = bars.len(),
                                "grid range history refreshed"
                            );
                            cache.insert(venue_id.clone(), symbol.clone(), swing);
                        }
                        Ok(_) => debug!(
                            venue = %venue_id,
                            symbol = %symbol,
                            "no daily bars returned; leaving the live measurement in charge"
                        ),
                        Err(error) => debug!(
                            venue = %venue_id,
                            symbol = %symbol,
                            %error,
                            "daily history unavailable; leaving the live measurement in charge"
                        ),
                    }
                }
            }
            // Fixed cadence rather than fixed sleep, so a slow sweep does not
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
    use crate::stablecoin_grid::DailyBar;
    use rust_decimal_macros::dec;

    const DAY_MS: i64 = 86_400_000;

    fn bar(day: i64, high: Decimal, low: Decimal) -> DailyBar {
        DailyBar {
            timestamp_ms: day * DAY_MS,
            high,
            low,
            close: low,
        }
    }

    /// Bybit's TUSD/USDT, the market that prompted this: it prints a handful of
    /// times a day and sits perfectly still in between, so a live tape sampled
    /// for minutes sees nothing while its daily bars show a swing worth trading.
    /// Bars taken from the venue's own candles for 2026-08-16 onwards.
    #[test]
    fn a_rarely_printing_pair_still_reports_its_daily_swing() {
        let bars = vec![
            bar(1, dec!(0.9968), dec!(0.9960)),
            bar(2, dec!(1.0004), dec!(0.9960)),
            bar(3, dec!(1.0020), dec!(0.9974)),
            bar(4, dec!(1.0003), dec!(0.9962)),
            bar(5, dec!(1.0001), dec!(0.9972)),
        ];
        let swing = recent_forward_swing_bps(&bars, 14);
        assert!(
            swing > dec!(25),
            "buying a typical day's low here reaches ~40 bps within the hold              horizon, comfortably past a 25 bps round trip, got {swing}"
        );
    }

    /// The other half: a coin that repriced downwards once and never came back
    /// has a fat high-minus-low and nothing a grid can sell into.
    #[test]
    fn a_one_way_slide_is_not_a_range() {
        let bars = vec![
            bar(1, dec!(1.0000), dec!(0.9998)),
            bar(2, dec!(0.9980), dec!(0.9978)),
            bar(3, dec!(0.9950), dec!(0.9948)),
            bar(4, dec!(0.9910), dec!(0.9908)),
            bar(5, dec!(0.9900), dec!(0.9898)),
        ];
        assert!(
            recent_forward_swing_bps(&bars, 14) < dec!(5),
            "a slide has no round trip in it"
        );
    }

    /// Only the trailing window counts, so a pair that oscillated last month and
    /// has been flat since stops vouching for itself.
    #[test]
    fn an_old_swing_falls_out_of_the_lookback() {
        // Three weeks of oscillation, then eleven flat days. Over the last
        // fortnight the typical day is flat; over thirty, most days are still
        // inside the swing.
        let mut bars: Vec<DailyBar> = (1..21)
            .map(|day| bar(day, dec!(1.0050), dec!(0.9950)))
            .collect();
        for day in 21..32 {
            bars.push(bar(day, dec!(1.0001), dec!(1.0000)));
        }
        assert!(
            recent_forward_swing_bps(&bars, 14) < dec!(5),
            "the 100 bps swing is older than the lookback and must not count"
        );
        assert!(
            recent_forward_swing_bps(&bars, 30) > dec!(90),
            "over a window where the typical day is still inside the swing, it counts"
        );
    }

    /// Venues disagree on candle ordering, and a reversed series would invert
    /// the meaning of "later" - turning every slide into a swing.
    #[test]
    fn newest_first_bars_are_sorted_before_the_swing_is_measured() {
        let slide = vec![
            bar(1, dec!(1.0000), dec!(0.9998)),
            bar(2, dec!(0.9950), dec!(0.9948)),
            bar(3, dec!(0.9900), dec!(0.9898)),
        ];
        let reversed: Vec<DailyBar> = slide.iter().rev().cloned().collect();
        assert_eq!(
            recent_forward_swing_bps(&slide, 14),
            recent_forward_swing_bps(&reversed, 14)
        );
    }

    #[test]
    fn a_stale_measurement_stops_vouching_for_its_pair() {
        let cache = GridRangeCache::new(Duration::from_millis(0));
        let venue = ExchangeId::new("bybit");
        let symbol = Symbol::new("TUSD/USDT");
        cache.insert(venue.clone(), symbol.clone(), dec!(60));
        std::thread::sleep(Duration::from_millis(2));
        assert_eq!(cache.forward_swing_bps(&venue, &symbol), None);
        assert_eq!(cache.fresh_len(), 0);
    }

    #[test]
    fn venues_without_daily_history_are_simply_not_covered() {
        assert_eq!(history_venue_key(&ExchangeType::Bybit), Some("bybit"));
        assert_eq!(history_venue_key(&ExchangeType::CoinW), None);
    }
}
