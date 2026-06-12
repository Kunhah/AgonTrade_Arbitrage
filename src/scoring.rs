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
    pub hedged_failures: u32,
    pub hard_failures: u32,
    pub realized_edge_sum_bps: Decimal,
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
            ExecutionStatus::Skipped | ExecutionStatus::BuyOnlyHeld => {}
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

        if stats.attempts < self.config.warmup_attempts {
            return true;
        }

        let success_rate = stats.success_rate();
        if success_rate < self.config.min_success_rate {
            return false;
        }

        let expected_edge_bps = (net_edge_bps * success_rate)
            - (self.config.miss_penalty_bps
                * Decimal::from(stats.hedged_failures + stats.hard_failures)
                / Decimal::from(stats.attempts));

        expected_edge_bps >= self.config.min_expected_edge_bps
    }

    /// Borrow the underlying stats. Used on the hot path so the strategy
    /// engine can look up `PathStats` without cloning the whole map per
    /// quote tick (the previous `snapshot()` returned an owned clone).
    pub fn stats(&self) -> &HashMap<PathKey, PathStats> {
        &self.stats
    }
}
