use crate::domain::{ExchangeId, ExecutionFeedback, ExecutionStatus, PathKey, Symbol};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::time::Instant;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ScoringConfig {
    /// Floor on how often a route that *acquired inventory* came out whole:
    /// `successes / (successes + hedged + hard failures)`. Zero-fill
    /// expirations are excluded on purpose — they say nothing about whether
    /// the route's economics work, only about whether it fills.
    pub min_success_rate: Decimal,
    pub min_expected_edge_bps: Decimal,
    /// EV charge per attempt that opened a position and had to be unwound.
    /// This is the cost of a stranded/hedged leg, so it is charged only to
    /// those outcomes — never to a zero-fill.
    pub miss_penalty_bps: Decimal,
    pub warmup_attempts: u32,
    /// When `true` (default), opportunity emission rejects candidates
    /// whose `net_edge - 2·slippage_cushion < 0` — mathematically
    /// guaranteed losses even at perfect fills. When `false`, the bot
    /// trusts `min_edge_bps` alone (legacy behaviour). Older profiles
    /// without this field default to `true`.
    #[serde(default = "default_true_breakeven")]
    pub require_breakeven_edge: bool,
    /// Floor on how often an accepted order engages the book at all
    /// (`1 − skipped/attempts`). This is the fill-probability qualifier: a
    /// route whose IOCs or resting quotes essentially never fill is not worth
    /// scanning. Deliberately far below [`Self::min_success_rate`], because a
    /// zero-fill costs nothing but a cancelled order — it must take a *lot* of
    /// them to retire a route.
    #[serde(default = "default_min_fill_rate")]
    pub min_fill_rate: Decimal,
    /// EV charge per zero-fill. Defaults to 0: an IOC that never crossed opened
    /// no position and lost no money, so the fill-rate floor above is the right
    /// instrument for it, not the expected-value term.
    #[serde(default)]
    pub skip_penalty_bps: Decimal,
    /// Half-life of a route's recorded evidence, in seconds. Every
    /// `stats_half_life_secs` without an attempt halves the counters, so a
    /// route retired during one bad regime re-enters warmup instead of staying
    /// dead for the life of the process. `0` disables aging (evidence is
    /// permanent).
    #[serde(default = "default_stats_half_life_secs")]
    pub stats_half_life_secs: u64,
}

fn default_true_breakeven() -> bool {
    true
}

fn default_min_fill_rate() -> Decimal {
    dec!(0.10)
}

fn default_stats_half_life_secs() -> u64 {
    1800
}

#[derive(Debug, Clone, Default)]
pub struct PathStats {
    pub attempts: u32,
    pub successes: u32,
    /// Accepted orders that expired/cancelled before any fill — a maker quote
    /// that timed out, or a taker IOC whose limit never crossed. They are
    /// risk-free but still measure whether the route can capture liquidity,
    /// so they count toward [`Self::fill_rate`] and nothing else.
    pub skipped: u32,
    pub hedged_failures: u32,
    pub hard_failures: u32,
    /// When the last attempt was recorded. Drives evidence aging so a route
    /// retired during a bad stretch is not condemned forever.
    pub last_attempt_at: Option<Instant>,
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
    /// Attempts that actually acquired inventory or failed trying — everything
    /// except the risk-free zero-fills. This is the denominator for judging a
    /// route's *economics*, as opposed to its fill probability.
    pub fn engaged_attempts(&self) -> u32 {
        self.attempts.saturating_sub(self.skipped)
    }

    /// Of the attempts that engaged the book, how many came out whole. A route
    /// with only zero-fills has no evidence either way and scores `1`.
    pub fn success_rate(&self) -> Decimal {
        let engaged = self.engaged_attempts();
        if engaged == 0 {
            return Decimal::ONE;
        }

        Decimal::from(self.successes) / Decimal::from(engaged)
    }

    /// How often an accepted order engaged the book at all. Answers "can this
    /// route ever fill", which is a different question from "does it make
    /// money when it does".
    pub fn fill_rate(&self) -> Decimal {
        if self.attempts == 0 {
            return Decimal::ONE;
        }

        Decimal::from(self.engaged_attempts()) / Decimal::from(self.attempts)
    }

    /// Age this route's evidence by `half_life_secs`-sized halvings of the
    /// time since its last attempt, leaving every average (realized edge,
    /// shortfall) unchanged. Counters shrink, ratios don't — so a route goes
    /// quiet, falls back under the warmup threshold, and gets retried rather
    /// than staying retired on evidence from another market regime.
    pub fn aged(&self, half_life_secs: u64) -> Self {
        let halvings = match (half_life_secs, self.last_attempt_at) {
            (0, _) | (_, None) => return self.clone(),
            (half_life, Some(last)) => (last.elapsed().as_secs() / half_life).min(31) as u32,
        };
        if halvings == 0 {
            return self.clone();
        }

        // Averages are preserved by rescaling the sums to the decayed success
        // count, so shrinking the sample can't distort the shortfall discount.
        let average_realized = self.average_realized_edge_bps();
        let average_detected = if self.successes == 0 {
            Decimal::ZERO
        } else {
            self.detected_edge_sum_bps / Decimal::from(self.successes)
        };
        let successes = self.successes >> halvings;
        let skipped = self.skipped >> halvings;
        let hedged_failures = self.hedged_failures >> halvings;
        let hard_failures = self.hard_failures >> halvings;
        let scale = Decimal::from(successes);

        Self {
            // Recomposed from the decayed parts rather than shifted on its own,
            // so `attempts − skipped` still equals the engaged outcomes and the
            // two rates stay consistent with each other.
            attempts: successes + skipped + hedged_failures + hard_failures,
            successes,
            skipped,
            hedged_failures,
            hard_failures,
            last_attempt_at: self.last_attempt_at,
            realized_edge_sum_bps: average_realized * scale,
            detected_edge_sum_bps: average_detected * scale,
        }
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

        ((self.detected_edge_sum_bps - self.realized_edge_sum_bps) / Decimal::from(self.successes))
            .max(Decimal::ZERO)
    }
}

/// The shared scoring / expected-value gate, used identically by the live
/// detector (`aggregator.rs`), the backtest detector (`strategy.rs`) and
/// [`OpportunityScorer::should_trade`] — one implementation so the three
/// call sites can't drift.
///
/// The evidence is aged first (see [`PathStats::aged`]), so a route only stays
/// gated while it keeps failing recently. A path inside its warmup window
/// always passes (not enough history to judge). After warmup:
///   1. reject if `fill_rate < min_fill_rate` — the route can't capture
///      liquidity at all;
///   2. reject if `success_rate < min_success_rate` — when it *does* trade it
///      doesn't come out whole;
///   3. discount the detected edge by the path's measured average
///      shortfall (detected − realized on past successful fills), then
///      reject if
///      `(net_edge − shortfall) × success_rate
///       − miss_penalty × unwinds/engaged − skip_penalty × skips/attempts
///       < min_expected_edge_bps`.
///
/// The two rates are deliberately separate. A zero-fill IOC opens no position
/// and loses no money, so charging it against the success rate would retire
/// perfectly good routes for the crime of quoting into a fast market — the
/// exact conditions that produce the edges worth taking. It is only evidence
/// about *fill probability*, which is what `min_fill_rate` measures.
///
/// The shortfall discount makes the EV term honest: a path that detects
/// 12 bps but historically delivers 7 is scored on the 7 it actually
/// captures, so systematically-decaying routes stop passing on their
/// paper edge.
pub fn passes_path_gate(stats: &PathStats, config: &ScoringConfig, net_edge_bps: Decimal) -> bool {
    let stats = stats.aged(config.stats_half_life_secs);
    if stats.attempts < config.warmup_attempts {
        return true;
    }

    if stats.fill_rate() < config.min_fill_rate {
        return false;
    }

    let success_rate = stats.success_rate();
    if success_rate < config.min_success_rate {
        return false;
    }

    let unwinds = Decimal::from(stats.hedged_failures + stats.hard_failures);
    let unwind_penalty_bps = if stats.engaged_attempts() == 0 {
        Decimal::ZERO
    } else {
        config.miss_penalty_bps * unwinds / Decimal::from(stats.engaged_attempts())
    };
    let skip_penalty_bps =
        config.skip_penalty_bps * Decimal::from(stats.skipped) / Decimal::from(stats.attempts);

    let discounted_edge_bps = net_edge_bps - stats.average_shortfall_bps();
    let expected_edge_bps =
        (discounted_edge_bps * success_rate) - unwind_penalty_bps - skip_penalty_bps;

    expected_edge_bps >= config.min_expected_edge_bps
}

/// Bounded capital allocation for a `(symbol, buy venue, sell venue)` route.
/// New routes remain at their configured base amount until warm-up completes.
/// Thereafter fill reliability and retained edge map to `0.5x..=1.5x`; order
/// book depth, venue filters, and the risk controller remain hard caps.
///
/// Sizing keys off outcomes that traded, not off fill probability: a route
/// that quotes into a fast book and misses has told us nothing about how much
/// capital it deserves when it *does* fill.
pub fn performance_size_multiplier(stats: &PathStats, warmup_attempts: u32) -> Decimal {
    if stats.attempts < warmup_attempts || stats.successes == 0 {
        return Decimal::ONE;
    }
    let average_detected = stats.detected_edge_sum_bps / Decimal::from(stats.successes);
    let capture_ratio = if average_detected > Decimal::ZERO {
        (stats.average_realized_edge_bps() / average_detected)
            .max(Decimal::ZERO)
            .min(Decimal::ONE)
    } else {
        Decimal::ZERO
    };
    let quality = (stats.success_rate() * capture_ratio)
        .max(Decimal::ZERO)
        .min(Decimal::ONE);
    dec!(0.5) + quality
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
        // Age the accumulated evidence before folding in this attempt, so the
        // decay the gate applies at read time is actually banked and a revived
        // route doesn't snap straight back to its old counters.
        *entry = entry.aged(self.config.stats_half_life_secs);
        if !matches!(feedback.status, ExecutionStatus::BuyOnlyHeld) {
            entry.last_attempt_at = Some(Instant::now());
        }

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
            // A zero-fill carries no inventory risk, but it is an attempt for
            // fill-probability qualification. Without this, a route that never
            // fills remains permanently "unproven". It is counted separately
            // from the failures above so it only moves `fill_rate` — see
            // `passes_path_gate`.
            ExecutionStatus::Skipped => {
                entry.attempts += 1;
                entry.skipped += 1;
            }
            // Held inventory is an open trade, not a resolved one; it scores
            // when the resell loop closes it.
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
    use std::time::Duration;

    fn scoring_config() -> ScoringConfig {
        ScoringConfig {
            min_success_rate: dec!(0.4),
            min_expected_edge_bps: dec!(5),
            miss_penalty_bps: dec!(0),
            warmup_attempts: 3,
            require_breakeven_edge: true,
            min_fill_rate: dec!(0.10),
            skip_penalty_bps: Decimal::ZERO,
            // Tests assert on the counters they record, not on aging.
            stats_half_life_secs: 0,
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

    fn skip_feedback() -> ExecutionFeedback {
        let mut feedback = success_feedback(dec!(12), dec!(12));
        feedback.status = ExecutionStatus::Skipped;
        feedback.realized_edge_bps = None;
        feedback
    }

    #[test]
    fn zero_fills_measure_fill_rate_without_condemning_a_profitable_route() {
        let mut scorer = OpportunityScorer::new(scoring_config());
        // One fill and two zero-fills. The route filled a third of the time,
        // but every trade it *did* make came out whole — it must stay enabled,
        // because a missed IOC costs nothing and the next one may be the edge.
        scorer.record(success_feedback(dec!(12), dec!(12)));
        scorer.record(skip_feedback());
        scorer.record(skip_feedback());

        let stats = scorer.stats().values().next().expect("stats recorded");
        assert_eq!(stats.attempts, 3);
        assert_eq!(stats.skipped, 2);
        assert_eq!(stats.success_rate(), Decimal::ONE);
        assert_eq!(stats.fill_rate(), dec!(1) / dec!(3));
        assert!(scorer.should_trade(
            &Symbol::new("BTC/USDT"),
            &ExchangeId::new("a"),
            &ExchangeId::new("b"),
            dec!(12),
        ));
    }

    #[test]
    fn a_route_that_essentially_never_fills_is_retired() {
        let mut scorer = OpportunityScorer::new(scoring_config());
        scorer.record(success_feedback(dec!(12), dec!(12)));
        // 1 fill in 20 accepted orders is a 5% fill rate, under the 10% floor:
        // scanning this route is just burning quote budget.
        for _ in 0..19 {
            scorer.record(skip_feedback());
        }

        let stats = scorer.stats().values().next().expect("stats recorded");
        assert_eq!(stats.fill_rate(), dec!(0.05));
        assert!(!scorer.should_trade(
            &Symbol::new("BTC/USDT"),
            &ExchangeId::new("a"),
            &ExchangeId::new("b"),
            dec!(12),
        ));
    }

    #[test]
    fn aging_returns_a_retired_route_to_warmup() {
        // Four hard failures against one success: below the 40% success floor,
        // so the route is gated on its own evidence.
        let mut stats = PathStats {
            attempts: 5,
            successes: 1,
            hard_failures: 4,
            detected_edge_sum_bps: dec!(12),
            realized_edge_sum_bps: dec!(12),
            ..PathStats::default()
        };
        let config = ScoringConfig {
            stats_half_life_secs: 1800,
            ..scoring_config()
        };
        stats.last_attempt_at = Some(Instant::now());
        assert!(!passes_path_gate(&stats, &config, dec!(12)));

        // Two half-lives later the same evidence is worth a quarter of the
        // sample, which drops the route back under warmup so it gets retried
        // rather than staying dead for the life of the process.
        stats.last_attempt_at = Some(Instant::now() - Duration::from_secs(3600));
        let aged = stats.aged(config.stats_half_life_secs);
        assert_eq!(aged.attempts, 1);
        assert_eq!(aged.hard_failures, 1);
        assert!(passes_path_gate(&stats, &config, dec!(12)));
    }

    #[test]
    fn aging_preserves_the_shortfall_discount_it_shrinks_the_sample_of() {
        let stats = PathStats {
            attempts: 8,
            successes: 8,
            detected_edge_sum_bps: dec!(96), // 12 bps detected per fill
            realized_edge_sum_bps: dec!(32), // 4 bps realized per fill
            last_attempt_at: Some(Instant::now() - Duration::from_secs(3600)),
            ..PathStats::default()
        };
        let aged = stats.aged(1800);
        assert_eq!(aged.attempts, 2);
        assert_eq!(aged.average_realized_edge_bps(), dec!(4));
        assert_eq!(aged.average_shortfall_bps(), dec!(8));
    }

    #[test]
    fn performance_allocation_waits_for_warmup_then_tracks_fill_quality() {
        let mut stats = PathStats::default();
        assert_eq!(performance_size_multiplier(&stats, 3), Decimal::ONE);

        stats.attempts = 3;
        stats.successes = 3;
        stats.detected_edge_sum_bps = dec!(30);
        stats.realized_edge_sum_bps = dec!(30);
        assert_eq!(performance_size_multiplier(&stats, 3), dec!(1.5));

        stats.attempts = 6;
        stats.successes = 3;
        stats.detected_edge_sum_bps = dec!(30);
        stats.realized_edge_sum_bps = dec!(15);
        assert_eq!(performance_size_multiplier(&stats, 3), dec!(0.75));
    }
}
