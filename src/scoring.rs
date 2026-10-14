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
    /// expirations are excluded here on purpose - they say nothing about
    /// whether the route's economics work, only about whether it fills.
    pub min_success_rate: Decimal,
    pub min_expected_edge_bps: Decimal,
    /// EV charge per attempt that opened a position and had to be unwound.
    /// This is the cost of a stranded/hedged leg, so it is charged only to
    /// those outcomes - never to a zero-fill.
    pub miss_penalty_bps: Decimal,
    pub warmup_attempts: u32,
    /// When `true` (default), opportunity emission rejects candidates
    /// whose `net_edge - 2*slippage_cushion < 0` - mathematically
    /// guaranteed losses even at perfect fills. When `false`, the bot
    /// trusts `min_edge_bps` alone (legacy behaviour). Older profiles
    /// without this field default to `true`.
    #[serde(default = "default_true_breakeven")]
    pub require_breakeven_edge: bool,
    /// Floor on how often an accepted order engages the book at all
    /// (`1 - skipped/attempts`). This is the fill-probability qualifier: a
    /// route whose IOCs or resting quotes essentially never fill is not worth
    /// scanning. Deliberately far below [`Self::min_success_rate`], because a
    /// zero-fill costs nothing but a cancelled order - it must take a *lot* of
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
    /// Accepted orders that expired/cancelled before any fill - a maker quote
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
    /// edge this path actually delivers after latency + slippage - the
    /// per-path "slippage decay" the EV gate discounts by.
    pub detected_edge_sum_bps: Decimal,
}

impl PathStats {
    /// Attempts that actually acquired inventory or failed trying - everything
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
    /// shortfall) unchanged. Counters shrink, ratios don't - so a route goes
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
            // so `attempts - skipped` still equals the engaged outcomes and the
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
    /// on its *successful* fills: `avg(detected) - avg(realized)`, floored at
    /// zero. A path whose fills land 4 bps worse than detection (books drift
    /// in the detect->fill gap, IOC limits walk the cushion) shows 4 here; a
    /// path that delivers detection or better shows 0 - over-delivery is not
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
/// [`OpportunityScorer::should_trade`] - one implementation so the three
/// call sites can't drift.
///
/// The evidence is aged first (see [`PathStats::aged`]), so a route only stays
/// gated while it keeps failing recently. A path inside its warmup window
/// always passes (not enough history to judge). After warmup:
///   1. reject if `fill_rate < min_fill_rate` - the route can't capture
///      liquidity at all;
///   2. reject if `success_rate < min_success_rate` - when it *does* trade it
///      doesn't come out whole;
///   3. discount the detected edge by the path's measured average
///      shortfall (detected - realized on past successful fills), then
///      reject if
///      `(net_edge - shortfall) x success_rate
///       - miss_penalty x unwinds/engaged - skip_penalty x skips/attempts
///       < min_expected_edge_bps`.
///
/// The two rates are deliberately separate. A zero-fill IOC opens no position
/// and loses no money, so charging it against the success rate would retire
/// perfectly good routes for the crime of quoting into a fast market - the
/// exact conditions that produce the edges worth taking. It is only evidence
/// about *fill probability*, which is what `min_fill_rate` measures.
///
/// The shortfall discount makes the EV term honest: a path that detects
/// 12 bps but historically delivers 7 is scored on the 7 it actually
/// captures, so systematically-decaying routes stop passing on their
/// paper edge.
pub fn passes_path_gate(stats: &PathStats, config: &ScoringConfig, net_edge_bps: Decimal) -> bool {
    if !passes_path_health_gate(stats, config) {
        return false;
    }
    let stats = stats.aged(config.stats_half_life_secs);
    if stats.attempts < config.warmup_attempts {
        return true;
    }

    let success_rate = stats.success_rate();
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

/// Steps 1-2 of [`passes_path_gate`] on their own: has this route been filling
/// and succeeding, judged purely on what it has already done.
///
/// Split out for strategies whose pre-trade edge figure is an *estimate the
/// strategy itself refuses to trade on*. The stablecoin grid is the case: it
/// bids a support wall and exits at a resistance wall, neither of which exists
/// until the executor reads live L2, so the aggregator's top-of-book number is
/// a report, not a forecast - and the min-edge gate skips it for exactly that
/// reason. Feeding the same number into the EV arithmetic here would re-impose
/// the veto the other gate declined to apply, from a second door, which is how
/// a grid ends up reporting "this route's own history is losing" over a figure
/// the code has already documented as not worth judging. The history checks
/// still apply: a route that never fills is a real finding either way.
pub fn passes_path_health_gate(stats: &PathStats, config: &ScoringConfig) -> bool {
    let stats = stats.aged(config.stats_half_life_secs);
    if stats.attempts < config.warmup_attempts {
        return true;
    }
    stats.fill_rate() >= config.min_fill_rate && stats.success_rate() >= config.min_success_rate
}

/// Smallest share of the base size the learned allocator will hand a route.
/// A route this far down is one MIN_NOTIONAL rejection away from being shut
/// off entirely, which is the intent: keep a token position on it so it can
/// earn its way back, but stop funding it.
pub const MIN_ALLOCATION_MULTIPLIER: Decimal = dec!(0.1);
/// Largest share of the base size any route can reach, and also the cap on
/// the *combined* (edge-proportional x learned) multiplier - so the envelope
/// is one number the operator can reason about: 0.1x..5x the base amount,
/// before depth, venue filters and `max_trade_usd` cut it further.
pub const MAX_ALLOCATION_MULTIPLIER: Decimal = dec!(5);
/// Quality that maps to the flat base size. Above it a route is bidding for
/// more capital, below it the allocator withdraws capital. Set at 0.5 rather
/// than midway between the bounds so "half the advertised edge, half the
/// time" is treated as par, not as a route worth doubling.
const NEUTRAL_QUALITY: Decimal = dec!(0.5);

/// Allocation multiplier for a specific `(symbol, buy venue, sell venue)`.
///
/// This is deliberately separate from the pass/fail gate: a route that has
/// earned admission can still receive less capital when its fills are weak,
/// and more when it consistently captures the edge it advertises. Until the
/// configured warm-up sample is available it returns `1`, avoiding decisions
/// based on a lucky first fill. Thereafter the multiplier is bounded to
/// [`MIN_ALLOCATION_MULTIPLIER`]..=[`MAX_ALLOCATION_MULTIPLIER`]; depth,
/// exchange filters, and the risk controller are applied afterwards and
/// remain hard limits.
///
/// Sizing keys off outcomes that traded, not off fill probability: a route
/// that quotes into a fast book and misses has told us nothing about how much
/// capital it deserves when it *does* fill.
///
/// The score is `success_rate x (base + yield + capture)`, then shrunk toward
/// 1x by sample size:
///
///   1. **Success rate** multiplies rather than averages, which makes it a
///      veto: quality can never exceed it, so a route that strands half its
///      legs cannot buy its way past par with a fat headline number. Stranded
///      legs are where the losses actually come from.
///   2. **Yield** (weight 0.45) - realized bps per fill against the operator's
///      EV bar (`min_expected_edge_bps`); full marks at twice the bar. Two
///      routes that both fill cleanly are not equally worth funding, and the
///      one paying 12 bps a fill should get the capital before the one paying
///      2. This is the "put more money into what works" term, and a score
///      built only on fill quality is blind to it.
///   3. **Capture** (weight 0.20) - how much of the *advertised* edge survived
///      to the fill. Deliberately the smallest term: the EV gate already
///      discounts detected edge by this route's measured shortfall, and the
///      yield term above is computed from realized bps, so weighting capture
///      heavily here would charge the same decay a third time and shrink every
///      honest route below its base size.
///   4. **Base** (weight 0.35) - what a clean route scores with neither a fat
///      yield nor perfect capture, so a small-but-reliable route sits near par
///      instead of being defunded for the crime of being small.
///   5. **Confidence** - the multiplier is shrunk back toward 1x by the size
///      of the sample behind it, *asymmetrically*: raising allocation needs
///      roughly three warm-up windows of evidence, cutting it needs one.
///      Being slow to promote and quick to demote is the correct asymmetry
///      when the downside is real money on a decaying route.
///
/// The evidence is aged first (same half-life the gate uses), so a route
/// keeps its allocation only while it keeps earning it recently.
pub fn performance_size_multiplier(stats: &PathStats, config: &ScoringConfig) -> Decimal {
    let stats = stats.aged(config.stats_half_life_secs);
    let engaged = stats.engaged_attempts();
    if stats.attempts < config.warmup_attempts || engaged == 0 || stats.successes == 0 {
        return Decimal::ONE;
    }

    // Capture ratio says how much of the advertised edge this route actually
    // delivered. A route that over-delivers is capped at 1 so a short lucky
    // streak cannot compound allocation.
    let average_detected = stats.detected_edge_sum_bps / Decimal::from(stats.successes);
    let capture_ratio = if average_detected > Decimal::ZERO {
        clamp_unit(stats.average_realized_edge_bps() / average_detected)
    } else {
        Decimal::ZERO
    };
    // Yield relative to the EV bar: a route paying twice what the operator
    // asked for scores full marks. The bar is floored at 1 bp so a profile
    // that set it to zero doesn't divide by zero and hand everyone full marks.
    let bar = config.min_expected_edge_bps.max(Decimal::ONE);
    let yield_score = clamp_unit(stats.average_realized_edge_bps() / (bar * dec!(2)));

    // Success rate multiplies (veto), the three merit weights sum to 1 - so
    // quality never exceeds the share of engaged attempts that came out whole.
    let merit = dec!(0.35) + dec!(0.45) * yield_score + dec!(0.20) * capture_ratio;
    let quality = clamp_unit(stats.success_rate() * merit);

    // Both arms are quadratic in the distance from par rather than linear, and
    // that convexity is the point: a linear curve hands ~3x to every merely
    // adequate route and ~0.5x to one that strands most of its legs. Squaring
    // makes the top of the range something a route has to be genuinely
    // excellent to reach, and makes capital drain off a decaying route fast.
    let raw = if quality >= NEUTRAL_QUALITY {
        let above = (quality - NEUTRAL_QUALITY) / (Decimal::ONE - NEUTRAL_QUALITY);
        Decimal::ONE + (MAX_ALLOCATION_MULTIPLIER - Decimal::ONE) * above * above
    } else {
        let below = quality / NEUTRAL_QUALITY;
        MIN_ALLOCATION_MULTIPLIER + (Decimal::ONE - MIN_ALLOCATION_MULTIPLIER) * below * below
    };

    // Shrink toward flat sizing by how much evidence stands behind the score.
    // `n / (n + k)`: k is the sample at which the route gets half of what it
    // asked for. Promotion uses 3x the warm-up window, demotion 1x.
    let warmup = Decimal::from(config.warmup_attempts.max(1));
    let sample = Decimal::from(engaged);
    let confidence = if raw >= Decimal::ONE {
        sample / (sample + warmup * dec!(3))
    } else {
        sample / (sample + warmup)
    };

    (Decimal::ONE + (raw - Decimal::ONE) * confidence)
        .clamp(MIN_ALLOCATION_MULTIPLIER, MAX_ALLOCATION_MULTIPLIER)
        .round_dp(4)
}

/// Total adaptive size multiplier: the edge-proportional term (this
/// opportunity looks fat) times the learned route term (this route has been
/// paying), bounded to the single 0.1x..5x envelope so the two can't compound
/// into a size the operator never signed up for.
pub fn combined_size_multiplier(
    edge_multiplier: Decimal,
    performance_multiplier: Decimal,
) -> Decimal {
    (edge_multiplier * performance_multiplier)
        .clamp(MIN_ALLOCATION_MULTIPLIER, MAX_ALLOCATION_MULTIPLIER)
}

fn clamp_unit(value: Decimal) -> Decimal {
    value.clamp(Decimal::ZERO, Decimal::ONE)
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
        // A wiring fault is not evidence about the route. Folding "this venue
        // has no depth endpoint" into the counters drives fill rate to zero
        // and the skip penalty up, until the path gate reports the route as
        // losing - a market verdict for something the market never touched,
        // and one that buries the actual fault under a plausible story. Leave
        // the scorecard untouched; the row still reaches the dashboard, where
        // it is shown as the error it is. See `is_blocking_misconfiguration`.
        // The same goes for a risk-gate refusal: the bot declined to trade, so
        // the route was never tested.
        if !crate::domain::is_market_evidence(&feedback) {
            return;
        }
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
            // from the failures above so it only moves `fill_rate` - see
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

    fn skip_feedback_because(reason: &str) -> ExecutionFeedback {
        let mut feedback = success_feedback(Decimal::ZERO, Decimal::ZERO);
        feedback.status = ExecutionStatus::Skipped;
        feedback.realized_edge_bps = None;
        feedback.trade.failure_reason = Some(reason.to_string());
        feedback
    }

    /// A daily-loss halt rejects every opportunity on every route. Counted as
    /// failures, those refusals would gate healthy routes off long after the
    /// halt lifts.
    #[test]
    fn a_risk_gate_refusal_does_not_count_against_the_route() {
        let mut scorer = OpportunityScorer::new(scoring_config());
        for _ in 0..25 {
            let mut feedback = skip_feedback_because(&format!(
                "{} daily_loss_limit",
                crate::domain::RISK_GATE_PREFIX
            ));
            feedback.status = ExecutionStatus::Failed;
            scorer.record(feedback);
        }
        assert!(
            scorer.stats().is_empty(),
            "a refusal must leave the scorecard untouched"
        );
    }

    /// The two symptoms the operator saw were causally linked: every skip for
    /// "this venue has no depth endpoint" counted as a failed fill, which is
    /// what drove the path gate to report the route as losing - a market
    /// verdict on a wiring fault, with the real fault buried underneath it.
    #[test]
    fn a_wiring_fault_does_not_count_against_the_route() {
        let mut scorer = OpportunityScorer::new(scoring_config());
        for _ in 0..25 {
            scorer.record(skip_feedback_because(&format!(
                "{} the mexc adapter has no L2 order-book endpoint",
                crate::domain::MISCONFIGURED_SKIP_PREFIX
            )));
        }
        assert!(
            scorer.stats().is_empty(),
            "a wiring fault must leave the route's scorecard untouched"
        );

        // An ordinary no-fill is still honest evidence about the route.
        scorer.record(skip_feedback_because("resting entry expired unfilled"));
        let stats = scorer.stats().values().next().expect("stats recorded");
        assert_eq!(stats.attempts, 1, "a genuine miss must still be counted");
        assert_eq!(stats.skipped, 1);
    }

    /// The grid's pre-trade edge is a report, not a forecast - the min-edge
    /// gate skips it deliberately. The health gate must therefore judge the
    /// record alone, or the same veto lands from a second door.
    #[test]
    fn the_health_gate_ignores_the_edge_the_full_gate_would_reject_on() {
        let config = scoring_config();
        let mut scorer = OpportunityScorer::new(config.clone());
        // A route that fills and succeeds every time it engages.
        for _ in 0..5 {
            scorer.record(success_feedback(dec!(12), dec!(12)));
        }
        let stats = scorer.stats().values().next().expect("stats recorded");

        // A negative top-of-book estimate fails the EV arithmetic outright.
        assert!(!passes_path_gate(stats, &config, dec!(-12)));
        // The route's own record is spotless, so the health gate lets it run
        // and leaves the verdict to the executor's live-L2 round-trip proof.
        assert!(passes_path_health_gate(stats, &config));
    }

    /// The split must not turn the health checks into decoration: a route
    /// that never fills is a real finding under either gate.
    #[test]
    fn the_health_gate_still_retires_a_route_that_never_fills() {
        let config = scoring_config();
        let mut scorer = OpportunityScorer::new(config.clone());
        for _ in 0..25 {
            scorer.record(skip_feedback_because("resting entry expired unfilled"));
        }
        let stats = scorer.stats().values().next().expect("stats recorded");
        assert!(!passes_path_health_gate(stats, &config));
        assert!(!passes_path_gate(stats, &config, dec!(50)));
    }

    #[test]
    fn shortfall_is_detected_minus_realized_over_successes() {
        let mut scorer = OpportunityScorer::new(scoring_config());
        // Three fills detected at 12 bps that realized only 7 -> 5 bps decay.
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
        // Perfect success rate, but every 12 bps detection realizes 4 bps -
        // an 8 bps decay. A fresh 12 bps detection is really worth 4, which
        // is below the 5 bps EV floor: reject.
        for _ in 0..3 {
            scorer.record(success_feedback(dec!(12), dec!(4)));
        }
        let symbol = Symbol::new("BTC/USDT");
        let (buy, sell) = (ExchangeId::new("a"), ExchangeId::new("b"));
        assert!(!scorer.should_trade(&symbol, &buy, &sell, dec!(12)));
        // A fatter detection still clears once the discount is applied:
        // 14 - 8 = 6 >= 5.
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
        // Only 1 of 3 warmup attempts recorded - the huge shortfall isn't
        // trusted yet.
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
        // but every trade it *did* make came out whole - it must stay enabled,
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

    fn allocation_config() -> ScoringConfig {
        ScoringConfig {
            min_success_rate: dec!(0.5),
            min_expected_edge_bps: dec!(5),
            miss_penalty_bps: dec!(10),
            warmup_attempts: 3,
            require_breakeven_edge: true,
            min_fill_rate: dec!(0.1),
            skip_penalty_bps: Decimal::ZERO,
            stats_half_life_secs: 1800,
        }
    }

    #[test]
    fn performance_allocation_waits_for_warmup_then_tracks_fill_quality() {
        let config = allocation_config();
        let mut stats = PathStats::default();
        assert_eq!(performance_size_multiplier(&stats, &config), Decimal::ONE);

        // A route that fills every time, retains every advertised bp and pays
        // twice the EV bar scores quality 1 - but on a bare warm-up sample it
        // only gets a quarter of the way to 5x, because promotion is slow.
        stats.attempts = 3;
        stats.successes = 3;
        stats.detected_edge_sum_bps = dec!(30);
        stats.realized_edge_sum_bps = dec!(30);
        assert_eq!(performance_size_multiplier(&stats, &config), dec!(2));

        // The same route with a large sample behind it is funded near the cap.
        stats.attempts = 200;
        stats.successes = 200;
        stats.detected_edge_sum_bps = dec!(2000);
        stats.realized_edge_sum_bps = dec!(2000);
        assert!(performance_size_multiplier(&stats, &config) > dec!(4.5));

        // A route that fills only half the time and captures half its edge is
        // de-emphasized - and demotion needs far less evidence than promotion.
        stats.attempts = 6;
        stats.successes = 3;
        stats.detected_edge_sum_bps = dec!(30);
        stats.realized_edge_sum_bps = dec!(15);
        let weak = performance_size_multiplier(&stats, &config);
        assert!(
            weak < Decimal::ONE,
            "weak route must be de-emphasized: {weak}"
        );
        assert!(weak >= MIN_ALLOCATION_MULTIPLIER);
    }

    /// Two routes that both fill perfectly are not equally worth funding: the
    /// one paying multiples of the EV bar gets the capital. Without the yield
    /// term both would sit at the same multiplier, which is exactly the
    /// "prioritize what works" failure this allocator exists to fix.
    #[test]
    fn allocation_prefers_the_route_that_pays_more_per_fill() {
        let config = allocation_config();
        let thin = PathStats {
            attempts: 40,
            successes: 40,
            detected_edge_sum_bps: dec!(80), // 2 bps detected, all retained
            realized_edge_sum_bps: dec!(80),
            ..PathStats::default()
        };
        let fat = PathStats {
            attempts: 40,
            successes: 40,
            detected_edge_sum_bps: dec!(600), // 15 bps detected, all retained
            realized_edge_sum_bps: dec!(600),
            ..PathStats::default()
        };

        let thin_multiplier = performance_size_multiplier(&thin, &config);
        let fat_multiplier = performance_size_multiplier(&fat, &config);
        assert!(
            fat_multiplier > thin_multiplier,
            "fat route {fat_multiplier} must outrank thin route {thin_multiplier}"
        );
        assert!(
            thin_multiplier > Decimal::ONE,
            "a clean route still earns > 1x"
        );
    }

    /// Calibration guard. Live routes do not capture 100% of detected edge -
    /// books drift in the detect->fill gap, so 60-70% is a *good* route. An
    /// earlier draft multiplied success rate by capture ratio, which charged
    /// that decay twice (the EV gate already discounts it) and sized a solid
    /// route *below* its base amount - turning "prioritize what works" into
    /// across-the-board shrinkage. A realistic good route must sit above 1x.
    #[test]
    fn a_realistic_good_route_is_funded_above_base_size() {
        let config = allocation_config();
        let stats = PathStats {
            attempts: 34,
            successes: 27,
            hedged_failures: 3,
            skipped: 4,
            detected_edge_sum_bps: dec!(216), // 8 bps detected per fill
            realized_edge_sum_bps: dec!(135), // 5 bps realized - 62% retained
            ..PathStats::default()
        };

        let multiplier = performance_size_multiplier(&stats, &config);
        assert!(
            multiplier > Decimal::ONE && multiplier < dec!(2),
            "a solid-but-not-exceptional route should be modestly funded up: {multiplier}"
        );
    }

    /// A route that keeps stranding legs must lose capital fast, whatever its
    /// headline edge - the losses come from the unwinds, not the quotes.
    #[test]
    fn allocation_cuts_routes_that_strand_legs_even_when_the_edge_is_fat() {
        let config = allocation_config();
        let stats = PathStats {
            attempts: 20,
            successes: 4,
            hedged_failures: 12,
            hard_failures: 4,
            detected_edge_sum_bps: dec!(80), // 20 bps a fill when it works
            realized_edge_sum_bps: dec!(80),
            ..PathStats::default()
        };

        let multiplier = performance_size_multiplier(&stats, &config);
        assert!(
            multiplier < dec!(0.5),
            "stranding route must be defunded: {multiplier}"
        );
        assert!(multiplier >= MIN_ALLOCATION_MULTIPLIER);
    }

    /// The edge-proportional and learned terms multiply, but the product is
    /// held inside the same 0.1x..5x envelope the operator was shown.
    #[test]
    fn the_combined_multiplier_stays_inside_the_allocation_envelope() {
        assert_eq!(combined_size_multiplier(dec!(3), dec!(1)), dec!(3));
        assert_eq!(
            combined_size_multiplier(dec!(3), dec!(4)),
            MAX_ALLOCATION_MULTIPLIER
        );
        assert_eq!(
            combined_size_multiplier(dec!(1), dec!(0.05)),
            MIN_ALLOCATION_MULTIPLIER
        );
    }

    /// Aging applies to allocation as it does to the gate: a route that stops
    /// trading falls back under warm-up and returns to flat sizing rather than
    /// keeping a 5x allocation earned in another regime.
    #[test]
    fn a_quiet_route_decays_back_to_flat_sizing() {
        let config = allocation_config();
        let mut stats = PathStats {
            attempts: 8,
            successes: 8,
            detected_edge_sum_bps: dec!(80),
            realized_edge_sum_bps: dec!(80),
            last_attempt_at: Some(Instant::now()),
            ..PathStats::default()
        };

        assert!(performance_size_multiplier(&stats, &config) > Decimal::ONE);
        // Two half-lives of silence leave a 2-attempt sample, below warm-up.
        stats.last_attempt_at = Some(Instant::now() - Duration::from_secs(3600));
        assert_eq!(performance_size_multiplier(&stats, &config), Decimal::ONE);
    }
}
