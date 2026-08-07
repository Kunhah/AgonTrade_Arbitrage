use crate::domain::{ExchangeId, ExecutionFeedback, ExecutionStatus, PathKey, Symbol};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ScoringConfig {
    pub min_success_rate: Decimal,
    pub min_expected_edge_bps: Decimal,
    pub miss_penalty_bps: Decimal,
    pub warmup_attempts: u32,
    /// When `true` (default), opportunity emission rejects candidates
    /// whose `net_edge - 2·slippage_cushion < 0` — mathematically
    /// guaranteed losses even at perfect fills. When `false`, the bot
    /// trusts `min_edge_bps` alone (legacy behaviour). Older profiles
    /// without this field default to `true`.
    #[serde(default = "default_true_breakeven")]
    pub require_breakeven_edge: bool,
}

fn default_true_breakeven() -> bool {
    true
}

#[derive(Debug, Clone, Default)]
pub struct PathStats {
    pub attempts: u32,
    pub successes: u32,
    /// Accepted maker orders that expired/cancelled before any fill. They are
    /// risk-free but still measure whether the route can capture liquidity.
    pub skipped: u32,
    pub hedged_failures: u32,
    pub hard_failures: u32,
    pub realized_edge_sum_bps: Decimal,
    /// Sum of the *detected* net edge (the opportunity's `net_edge_bps` at
    /// emission time) over the same successful executions that populate
    /// `realized_edge_sum_bps`. The two sums share a denominator
    /// (`successes`), so their difference measures how much of the detected
    /// edge this path actually delivers after latency + slippage — the
    /// per-path "slippage decay" the EV gate discounts by.
    pub detected_edge_sum_bps: Decimal,
}

impl PathStats {
    pub fn success_rate(&self) -> Decimal {
        if self.attempts == 0 {
            return Decimal::ONE;
        }

        Decimal::from(self.successes) / Decimal::from(self.attempts)
    }

    pub fn average_realized_edge_bps(&self) -> Decimal {
        if self.successes == 0 {
            return Decimal::ZERO;
        }

        self.realized_edge_sum_bps / Decimal::from(self.successes)
    }

    /// How many bps of detected edge this path historically fails to deliver
    /// on its *successful* fills: `avg(detected) − avg(realized)`, floored at
    /// zero. A path whose fills land 4 bps worse than detection (books drift
    /// in the detect→fill gap, IOC limits walk the cushion) shows 4 here; a
    /// path that delivers detection or better shows 0 — over-delivery is not
    /// credited, only under-delivery is charged. Floored so a lucky streak
    /// can't inflate future EV.
    pub fn average_shortfall_bps(&self) -> Decimal {
        if self.successes == 0 {
            return Decimal::ZERO;
        }

        ((self.detected_edge_sum_bps - self.realized_edge_sum_bps)
            / Decimal::from(self.successes))
        .max(Decimal::ZERO)
    }
}

/// The shared scoring / expected-value gate, used identically by the live
/// detector (`aggregator.rs`), the backtest detector (`strategy.rs`) and
/// [`OpportunityScorer::should_trade`] — one implementation so the three
/// call sites can't drift.
///
/// A path inside its warmup window always passes (not enough history to
/// judge). After warmup:
///   1. reject if `success_rate < min_success_rate`;
///   2. discount the detected edge by the path's measured average
///      shortfall (detected − realized on past successful fills), then
///      reject if
///      `(net_edge − shortfall) × success_rate − miss_penalty × failures/attempts
///       < min_expected_edge_bps`.
///
/// The shortfall discount makes the EV term honest: a path that detects
/// 12 bps but historically delivers 7 is scored on the 7 it actually
/// captures, so systematically-decaying routes stop passing on their
/// paper edge.
pub fn passes_path_gate(stats: &PathStats, config: &ScoringConfig, net_edge_bps: Decimal) -> bool {
    if stats.attempts < config.warmup_attempts {
        return true;
    }

    let success_rate = stats.success_rate();
    if success_rate < config.min_success_rate {
        return false;
    }

    let discounted_edge_bps = net_edge_bps - stats.average_shortfall_bps();
    let expected_edge_bps = (discounted_edge_bps * success_rate)
        - (config.miss_penalty_bps
            * Decimal::from(stats.skipped + stats.hedged_failures + stats.hard_failures)
            / Decimal::from(stats.attempts));

    expected_edge_bps >= config.min_expected_edge_bps
}

#[derive(Debug)]
pub struct OpportunityScorer {
    config: ScoringConfig,
    stats: HashMap<PathKey, PathStats>,
}

impl OpportunityScorer {
    pub fn new(config: ScoringConfig) -> Self {
        Self {
            config,
            stats: HashMap::new(),
        }
    }

    pub fn record(&mut self, feedback: ExecutionFeedback) {
        let entry = self.stats.entry(feedback.path).or_default();

        match feedback.status {
            ExecutionStatus::Success => {
                entry.attempts += 1;
                entry.successes += 1;
                entry.realized_edge_sum_bps += feedback.realized_edge_bps.unwrap_or_default();
                // Paired with the realized sum above (same denominator:
                // `successes`) so `average_shortfall_bps` can measure how
                // much of the detected edge this path really delivers.
                entry.detected_edge_sum_bps += feedback.trade.expected_edge_bps;
            }
            ExecutionStatus::BuyOnlyHedged | ExecutionStatus::SellOnlyHedged => {
                entry.attempts += 1;
                entry.hedged_failures += 1;
            }
            ExecutionStatus::Failed => {
                entry.attempts += 1;
                entry.hard_failures += 1;
            }
            // `Skipped` (IOC didn't cross) and `BuyOnlyHeld` (waiting for
            // a better sell) are *not* bot failures — we deliberately
            // chose not to take a worse fill. Don't count toward the
            // route's attempt or failure stats, so a route that misses
            // five times in a row and then takes a clean one looks the
            // same as one that hits all five.
            // Maker expirations are risk-free, but they are attempts for
            // fill-probability qualification. Otherwise routes that never
            // fill remain permanently unproven and continue being retried.
            ExecutionStatus::Skipped => {
                entry.attempts += 1;
                entry.skipped += 1;
            }
            ExecutionStatus::BuyOnlyHeld => {}
        }
    }

    pub fn should_trade(
        &self,
        symbol: &Symbol,
        buy_exchange: &ExchangeId,
        sell_exchange: &ExchangeId,
        net_edge_bps: Decimal,
    ) -> bool {
        let key = PathKey {
            symbol: symbol.clone(),
            buy_exchange: buy_exchange.clone(),
            sell_exchange: sell_exchange.clone(),
        };

        let Some(stats) = self.stats.get(&key) else {
            return true;
        };

        passes_path_gate(stats, &self.config, net_edge_bps)
    }

    /// Borrow the underlying stats. Used on the hot path so the strategy
    /// engine can look up `PathStats` without cloning the whole map per
    /// quote tick (the previous `snapshot()` returned an owned clone).
    pub fn stats(&self) -> &HashMap<PathKey, PathStats> {
        &self.stats
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::domain::TradeDetails;
    use rust_decimal_macros::dec;

    fn scoring_config() -> ScoringConfig {
        ScoringConfig {
            min_success_rate: dec!(0.4),
            min_expected_edge_bps: dec!(5),
            miss_penalty_bps: dec!(0),
            warmup_attempts: 3,
            require_breakeven_edge: true,
        }
    }

    fn success_feedback(detected_bps: Decimal, realized_bps: Decimal) -> ExecutionFeedback {
        ExecutionFeedback {
            path: PathKey {
                symbol: Symbol::new("BTC/USDT"),
                buy_exchange: ExchangeId::new("a"),
                sell_exchange: ExchangeId::new("b"),
            },
            status: ExecutionStatus::Success,
            realized_edge_bps: Some(realized_bps),
            trade: TradeDetails {
                opportunity_id: None,
                buy_price: dec!(100),
                sell_price: dec!(100.1),
                buy_executed_price: Some(dec!(100)),
                sell_executed_price: Some(dec!(100.1)),
                quantity: dec!(1),
                expected_edge_bps: detected_bps,
                buy_fee_bps: dec!(1),
                sell_fee_bps: dec!(1),
                failure_reason: None,
            },
        }
    }

    #[test]
    fn shortfall_is_detected_minus_realized_over_successes() {
        let mut scorer = OpportunityScorer::new(scoring_config());
        for _ in 0..3 {
            scorer.record(success_feedback(dec!(12), dec!(7)));
        }
        let stats = scorer.stats().values().next().expect("stats recorded");
        assert_eq!(stats.average_shortfall_bps(), dec!(5));
    }

    #[test]
    fn shortfall_floors_at_zero_when_path_over_delivers() {
        let mut scorer = OpportunityScorer::new(scoring_config());
        for _ in 0..3 {
            scorer.record(success_feedback(dec!(5), dec!(9)));
        }
        let stats = scorer.stats().values().next().expect("stats recorded");
        assert_eq!(stats.average_shortfall_bps(), Decimal::ZERO);
    }

    #[test]
    fn gate_discounts_detected_edge_by_measured_shortfall() {
        let mut scorer = OpportunityScorer::new(scoring_config());
        for _ in 0..3 {
            scorer.record(success_feedback(dec!(12), dec!(4)));
        }
        let symbol = Symbol::new("BTC/USDT");
        let (buy, sell) = (ExchangeId::new("a"), ExchangeId::new("b"));
        assert!(!scorer.should_trade(&symbol, &buy, &sell, dec!(12)));
        assert!(scorer.should_trade(&symbol, &buy, &sell, dec!(14)));
    }

    #[test]
    fn gate_unchanged_for_paths_that_deliver_what_they_detect() {
        let mut scorer = OpportunityScorer::new(scoring_config());
        for _ in 0..3 {
            scorer.record(success_feedback(dec!(12), dec!(12)));
        }
        let symbol = Symbol::new("BTC/USDT");
        let (buy, sell) = (ExchangeId::new("a"), ExchangeId::new("b"));
        assert!(scorer.should_trade(&symbol, &buy, &sell, dec!(12)));
        assert!(scorer.should_trade(&symbol, &buy, &sell, dec!(5)));
        assert!(!scorer.should_trade(&symbol, &buy, &sell, dec!(4)));
    }

    #[test]
    fn warmup_paths_always_pass() {
        let mut scorer = OpportunityScorer::new(scoring_config());
        scorer.record(success_feedback(dec!(12), dec!(1)));
        let symbol = Symbol::new("BTC/USDT");
        let (buy, sell) = (ExchangeId::new("a"), ExchangeId::new("b"));
        assert!(scorer.should_trade(&symbol, &buy, &sell, dec!(1)));
    }

    #[test]
    fn maker_expirations_qualify_and_disable_an_unfillable_route() {
        let mut scorer = OpportunityScorer::new(scoring_config());
        let mut skipped = success_feedback(dec!(12), dec!(12));
        skipped.status = ExecutionStatus::Skipped;
        skipped.realized_edge_bps = None;

        scorer.record(success_feedback(dec!(12), dec!(12)));
        scorer.record(skipped.clone());
        scorer.record(skipped);

        let stats = scorer.stats().values().next().expect("stats recorded");
        assert_eq!(stats.attempts, 3);
        assert_eq!(stats.skipped, 2);
        assert!(!scorer.should_trade(
            &Symbol::new("BTC/USDT"),
            &ExchangeId::new("a"),
            &ExchangeId::new("b"),
            dec!(12),
        ));
    }
}
