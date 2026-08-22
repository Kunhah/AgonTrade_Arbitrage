//! Per-(route, pair) survival-rate and net-edge report.
//!
//! "Survival rate" = of the opportunities the strategy *attempted* on a given
//! route (`buy_venue -> sell_venue`, one symbol), what fraction actually filled
//! versus skipped because the book moved during latency. Paired with the
//! average realized net edge (after fees) on the fills that *did* land, this is
//! the honest read on **where cross-venue edge survives** - the exact question
//! behind widening the paper universe to second-tier venues and alts. A route
//! that attempts often but fills ~never (or fills at negative net edge) is not
//! a real opportunity, however wide its quoted spread looked.
//!
//! Aggregation is in-memory and updated from the execution-feedback stream, so
//! it works identically in paper and live mode with no DB dependency.

use crate::domain::{ExecutionFeedback, ExecutionStatus, PathKey};
use rust_decimal::Decimal;
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::time::{MissedTickBehavior, interval};
use tracing::info;

/// Running tally for one route+pair.
#[derive(Debug, Default, Clone)]
struct RouteStats {
    attempts: u64,
    /// Clean cross-venue fills (both legs executed as intended).
    fills: u64,
    /// One leg filled and was hedged back at a worse price (half-fill cost).
    hedged: u64,
    /// Bought, sell leg missed, position held as inventory.
    held: u64,
    /// IOC accepted but never crossed - the book moved during latency.
    skipped: u64,
    /// Hard failures (rejects, errors).
    failed: u64,
    /// Sum of realized net edge (bps) over outcomes that produced a fill,
    /// and the count of those - so we can report the mean.
    net_edge_bps_sum: Decimal,
    net_edge_bps_n: u64,
}

impl RouteStats {
    /// Fraction of attempts that produced a clean fill (0.0-1.0).
    fn clear_rate(&self) -> f64 {
        if self.attempts == 0 {
            0.0
        } else {
            self.fills as f64 / self.attempts as f64
        }
    }

    /// Mean realized net edge (bps) across fills, or `None` if nothing filled.
    fn avg_net_edge_bps(&self) -> Option<Decimal> {
        if self.net_edge_bps_n == 0 {
            None
        } else {
            Some(self.net_edge_bps_sum / Decimal::from(self.net_edge_bps_n))
        }
    }

    /// Expected realized net edge (bps) per *attempt*, not per fill. Skipped /
    /// failed attempts contribute zero realized edge, so a route that quotes a
    /// fat spread but rarely fills is correctly diluted toward zero. This is
    /// the honest "is this route worth running" number - a high avg-per-fill
    /// edge means little if it only lands one attempt in fifty.
    fn ev_per_attempt_bps(&self) -> Decimal {
        if self.attempts == 0 {
            Decimal::ZERO
        } else {
            self.net_edge_bps_sum / Decimal::from(self.attempts)
        }
    }

    /// Classify this route against the decision bar. The verdict is what turns
    /// a wall of numbers into a go/no-go per route.
    fn verdict(&self, bar: &SurvivalBar) -> RouteVerdict {
        if self.attempts < bar.min_attempts || self.net_edge_bps_n == 0 {
            return RouteVerdict::ThinData;
        }
        // Fills too rarely -> the quoted edge was mostly phantom (a laggy /
        // heartbeating feed) or adversely selected (it only fills when the
        // market has already moved against us).
        if self.clear_rate() < bar.min_clear_rate {
            return RouteVerdict::Phantom;
        }
        // It fills, but not at a net edge worth the operational + inventory
        // risk of running it.
        match self.avg_net_edge_bps() {
            Some(edge) if edge > bar.min_avg_net_edge_bps => RouteVerdict::Clears,
            _ => RouteVerdict::Unprofitable,
        }
    }
}

/// Go/no-go classification for one route against [`SurvivalBar`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RouteVerdict {
    /// Enough sample, fills often enough, and net-positive after fees - a real
    /// edge worth hardening for live.
    Clears,
    /// Fills, but the net edge doesn't beat the bar (a loss or too thin).
    Unprofitable,
    /// Quotes a spread but almost never fills - phantom / adverse, not real.
    Phantom,
    /// Not enough attempts (or zero fills) to judge yet.
    ThinData,
}

impl RouteVerdict {
    fn label(self) -> &'static str {
        match self {
            RouteVerdict::Clears => "CLEARS",
            RouteVerdict::Unprofitable => "unprofit",
            RouteVerdict::Phantom => "phantom",
            RouteVerdict::ThinData => "thin",
        }
    }

    /// Verdict sort rank - CLEARS routes float to the top of the report.
    fn rank(self) -> u8 {
        match self {
            RouteVerdict::Clears => 0,
            RouteVerdict::Unprofitable => 1,
            RouteVerdict::Phantom => 2,
            RouteVerdict::ThinData => 3,
        }
    }
}

/// The profitability bar a route must clear to count as a real edge. Tunable
/// via env so a measurement run can be tightened/loosened without recompiling:
/// `ARB_SURVIVAL_MIN_ATTEMPTS`, `ARB_SURVIVAL_MIN_NET_BPS`,
/// `ARB_SURVIVAL_MIN_CLEAR_RATE`.
#[derive(Debug, Clone, Copy)]
pub struct SurvivalBar {
    /// Minimum attempts before a route is judged at all (sample size).
    pub min_attempts: u64,
    /// Minimum mean realized net edge (bps) across fills to count as profit.
    pub min_avg_net_edge_bps: Decimal,
    /// Minimum fill rate; below this the quoted edge is treated as phantom.
    pub min_clear_rate: f64,
}

impl Default for SurvivalBar {
    fn default() -> Self {
        // Deliberately conservative: a real edge should survive a decent
        // sample, fill at least a quarter of the time, and net a couple of bps
        // after fees. These are the knobs to argue about with the data in hand.
        Self {
            min_attempts: 20,
            min_avg_net_edge_bps: rust_decimal_macros::dec!(2),
            min_clear_rate: 0.25,
        }
    }
}

impl SurvivalBar {
    pub fn from_env() -> Self {
        let d = Self::default();
        Self {
            min_attempts: std::env::var("ARB_SURVIVAL_MIN_ATTEMPTS")
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(d.min_attempts),
            min_avg_net_edge_bps: std::env::var("ARB_SURVIVAL_MIN_NET_BPS")
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(d.min_avg_net_edge_bps),
            min_clear_rate: std::env::var("ARB_SURVIVAL_MIN_CLEAR_RATE")
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(d.min_clear_rate),
        }
    }
}

/// Thread-safe survival tracker. Clone to share the same underlying tally.
#[derive(Clone, Default)]
pub struct SurvivalTracker {
    inner: Arc<Mutex<HashMap<PathKey, RouteStats>>>,
}

impl SurvivalTracker {
    pub fn new() -> Self {
        Self::default()
    }

    /// Fold one execution outcome into the per-route tally.
    pub fn record(&self, feedback: &ExecutionFeedback) {
        let Ok(mut guard) = self.inner.lock() else {
            return;
        };
        let stats = guard.entry(feedback.path.clone()).or_default();
        stats.attempts += 1;
        match feedback.status {
            ExecutionStatus::Success => stats.fills += 1,
            ExecutionStatus::BuyOnlyHedged | ExecutionStatus::SellOnlyHedged => stats.hedged += 1,
            ExecutionStatus::BuyOnlyHeld => stats.held += 1,
            ExecutionStatus::Skipped => stats.skipped += 1,
            ExecutionStatus::Failed => stats.failed += 1,
        }
        // Realized edge is only meaningful when a leg actually executed; the
        // strategy reports it for fills and hedged half-fills.
        if matches!(
            feedback.status,
            ExecutionStatus::Success
                | ExecutionStatus::BuyOnlyHedged
                | ExecutionStatus::SellOnlyHedged
        ) {
            if let Some(edge) = feedback.realized_edge_bps {
                stats.net_edge_bps_sum += edge;
                stats.net_edge_bps_n += 1;
            }
        }
    }

    /// Render the current tally as human-readable lines against the decision
    /// `bar`, CLEARS routes first. The first line is the headline verdict
    /// ("N of M routes clear ...") - the single number that answers whether any
    /// durable cross-venue edge exists in this sample. Returned (not just
    /// logged) so it can also feed a dashboard endpoint or a memo.
    pub fn report_lines(&self, bar: &SurvivalBar) -> Vec<String> {
        let Ok(guard) = self.inner.lock() else {
            return vec!["survival report unavailable (lock poisoned)".to_string()];
        };
        if guard.is_empty() {
            return vec!["survival report: no attempts recorded yet".to_string()];
        }
        let mut rows: Vec<(&PathKey, &RouteStats)> = guard.iter().collect();
        // CLEARS first, then by expected edge per attempt - winners on top.
        rows.sort_by(|a, b| {
            a.1.verdict(bar)
                .rank()
                .cmp(&b.1.verdict(bar).rank())
                .then(b.1.ev_per_attempt_bps().cmp(&a.1.ev_per_attempt_bps()))
        });

        let clears = rows
            .iter()
            .filter(|(_, s)| s.verdict(bar) == RouteVerdict::Clears)
            .count();

        let mut lines = Vec::with_capacity(rows.len() + 2);
        lines.push(format!(
            "VERDICT: {clears} of {} routes clear (≥{} attempts, fills ≥{:.0}%, avg net >{} bps){}",
            rows.len(),
            bar.min_attempts,
            bar.min_clear_rate * 100.0,
            bar.min_avg_net_edge_bps,
            if clears == 0 {
                " - no durable cross-venue edge in this sample"
            } else {
                ""
            }
        ));
        lines.push(format!(
            "{:<26} {:>8} {:>6} {:>6} {:>6} {:>7} {:>11} {:>11} {:>9}",
            "route (pair: buy→sell)",
            "attempts",
            "fills",
            "skip",
            "hedge",
            "clear%",
            "avg_net_bps",
            "ev/attempt",
            "verdict",
        ));
        for (path, stats) in rows {
            let route = format!(
                "{}: {}→{}",
                path.symbol, path.buy_exchange, path.sell_exchange
            );
            let avg_edge = stats
                .avg_net_edge_bps()
                .map(|e| format!("{}", e.round_dp(2)))
                .unwrap_or_else(|| "-".to_string());
            lines.push(format!(
                "{:<26} {:>8} {:>6} {:>6} {:>6} {:>6.1}% {:>11} {:>11} {:>9}",
                truncate(&route, 26),
                stats.attempts,
                stats.fills,
                stats.skipped,
                stats.hedged,
                stats.clear_rate() * 100.0,
                avg_edge,
                stats.ev_per_attempt_bps().round_dp(2),
                stats.verdict(bar).label(),
            ));
        }
        lines
    }

    /// Number of routes that clear `bar`, and the total routes seen. The
    /// go/no-go for a paper run in one tuple.
    pub fn clearing_count(&self, bar: &SurvivalBar) -> (usize, usize) {
        let Ok(guard) = self.inner.lock() else {
            return (0, 0);
        };
        let total = guard.len();
        let clears = guard
            .values()
            .filter(|s| s.verdict(bar) == RouteVerdict::Clears)
            .count();
        (clears, total)
    }

    /// Emit the report to the log at INFO using the env-configured bar.
    pub fn log_summary(&self) {
        let lines = self.report_lines(&SurvivalBar::from_env());
        info!(target: "survival_report", "\n{}", lines.join("\n"));
    }
}

fn truncate(s: &str, max: usize) -> String {
    if s.chars().count() <= max {
        s.to_string()
    } else {
        let kept: String = s.chars().take(max.saturating_sub(1)).collect();
        format!("{kept}…")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::domain::{ExchangeId, Symbol, TradeDetails};
    use rust_decimal_macros::dec;

    fn feedback(route: &str, status: ExecutionStatus, edge: Option<Decimal>) -> ExecutionFeedback {
        ExecutionFeedback {
            path: PathKey {
                symbol: Symbol::new("WLD/USDT"),
                buy_exchange: ExchangeId::new(route),
                sell_exchange: ExchangeId::new("mexc"),
            },
            status,
            realized_edge_bps: edge,
            trade: TradeDetails {
                opportunity_id: None,
                buy_price: dec!(1),
                sell_price: dec!(1),
                buy_executed_price: None,
                sell_executed_price: None,
                quantity: dec!(1),
                expected_edge_bps: dec!(0),
                buy_fee_bps: dec!(0),
                sell_fee_bps: dec!(0),
                failure_reason: None,
            },
        }
    }

    fn record_n(
        t: &SurvivalTracker,
        route: &str,
        n: u64,
        status: ExecutionStatus,
        edge: Option<Decimal>,
    ) {
        for _ in 0..n {
            t.record(&feedback(route, status, edge));
        }
    }

    #[test]
    fn profitable_high_fill_route_clears() {
        let t = SurvivalTracker::new();
        record_n(&t, "binance", 30, ExecutionStatus::Success, Some(dec!(5)));
        assert_eq!(t.clearing_count(&SurvivalBar::default()), (1, 1));
        assert!(t.report_lines(&SurvivalBar::default())[0].contains("1 of 1 routes clear"));
    }

    #[test]
    fn rarely_filling_route_is_phantom_not_a_clear() {
        // Fat quoted edge on the few fills, but it fills ~5% of attempts - the
        // classic laggy-feed phantom. Must NOT count as a real edge.
        let t = SurvivalTracker::new();
        record_n(&t, "coinex", 2, ExecutionStatus::Success, Some(dec!(8)));
        record_n(&t, "coinex", 40, ExecutionStatus::Skipped, None);
        assert_eq!(t.clearing_count(&SurvivalBar::default()), (0, 1));
        assert!(t.report_lines(&SurvivalBar::default())[0].contains("no durable cross-venue edge"));
    }

    #[test]
    fn filling_but_thin_edge_does_not_clear() {
        let t = SurvivalTracker::new();
        record_n(&t, "okx", 30, ExecutionStatus::Success, Some(dec!(1)));
        assert_eq!(t.clearing_count(&SurvivalBar::default()), (0, 1));
    }

    #[test]
    fn insufficient_sample_does_not_clear() {
        let t = SurvivalTracker::new();
        record_n(&t, "kucoin", 10, ExecutionStatus::Success, Some(dec!(9)));
        assert_eq!(t.clearing_count(&SurvivalBar::default()), (0, 1));
    }

    #[test]
    fn ev_per_attempt_dilutes_with_misses() {
        // 10 fills @ +10 bps and 30 skips -> avg-per-fill is +10, but expected
        // value per attempt is 10*10/40 = 2.5 bps. The dilution is the point.
        let t = SurvivalTracker::new();
        record_n(&t, "gate", 10, ExecutionStatus::Success, Some(dec!(10)));
        record_n(&t, "gate", 30, ExecutionStatus::Skipped, None);
        let line = t
            .report_lines(&SurvivalBar::default())
            .into_iter()
            .find(|l| l.contains("gate"))
            .expect("route line present");
        assert!(
            line.contains("2.5"),
            "ev/attempt should dilute to 2.5, got: {line}"
        );
    }
}

/// Default cadence for logging the survival report.
pub const DEFAULT_REPORT_EVERY: Duration = Duration::from_secs(120);

/// Spawn a task that logs the survival report every `every`. Returns the handle
/// so the caller can abort it on shutdown.
pub fn spawn_survival_reporter(
    tracker: SurvivalTracker,
    every: Duration,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let mut ticker = interval(every);
        ticker.set_missed_tick_behavior(MissedTickBehavior::Skip);
        // Skip the immediate first tick - nothing has happened at t=0.
        ticker.tick().await;
        loop {
            ticker.tick().await;
            tracker.log_summary();
        }
    })
}
