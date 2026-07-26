//! Capital protection for the Polymarket strategy stack.
//!
//! Every Polymarket strategy in this crate — arb, dip-arb, copy-trading,
//! trend — routes its "may I open a position, and how big?" question through
//! one [`RiskManager`]. That is the point: per-strategy limits let four
//! strategies each lose "only" their own budget and jointly bust the account.
//!
//! Four independent layers, checked in escalating severity:
//!
//! | Layer | Trigger | Action |
//! |-------|---------|--------|
//! | 1. Daily loss | day PnL ≤ −5% of capital | pause 60 min |
//! | 2. Monthly loss | 30-day PnL ≤ −15% | pause 30 days |
//! | 3. Drawdown | equity ≤ −25% from peak | pause 7 days |
//! | 4. Total loss | lifetime PnL ≤ −40% | **permanent halt** |
//!
//! Layer 4 is deliberately not self-clearing: reaching it means the strategy
//! set is wrong, not that the market is temporarily unkind, so it requires an
//! operator to reset.
//!
//! On top of the gates, position size adapts to the current streak: shrink
//! while losing, grow (bounded) while winning. Sizing is expressed as a
//! *fraction of capital* so every strategy scales the same way.
//!
//! The whole module is pure and clock-injected (`now_ms` is a parameter, never
//! read from the system), so the day/month rollovers and every breach are
//! exercised deterministically in tests rather than hoped about in production.

use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use serde::{Deserialize, Serialize};

const MS_PER_DAY: i64 = 86_400_000;
const MS_PER_MINUTE: i64 = 60_000;

/// Thresholds for all four layers plus dynamic sizing. Percentages are
/// fractions (0.05 = 5%), matching the reference bot's config shape.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct RiskConfig {
    /// Risk budget the percentages are taken against. This is *not* the wallet
    /// balance — it's what the operator is willing to lose.
    pub capital_usd: Decimal,

    // Layer 1-4 thresholds.
    pub daily_max_loss_pct: Decimal,
    pub monthly_max_loss_pct: Decimal,
    pub max_drawdown_pct: Decimal,
    pub total_max_loss_pct: Decimal,

    /// How long a daily breach pauses trading.
    pub pause_on_breach_minutes: i64,
    /// A losing streak this long pauses trading even if no PnL limit is hit —
    /// it usually means the edge has stopped working, not that we've been
    /// unlucky.
    pub max_consecutive_losses: u32,

    // Dynamic sizing.
    pub enable_dynamic_sizing: bool,
    /// Baseline fraction of capital per trade.
    pub base_position_pct: Decimal,
    pub min_position_pct: Decimal,
    pub max_position_pct: Decimal,
    /// Multiplicative shrink per consecutive loss beyond the second.
    pub loss_sizing_reduction: Decimal,
    /// Additive growth per consecutive win beyond the third.
    pub win_sizing_increase: Decimal,

    /// Never open a position smaller than this — Polymarket rejects orders
    /// under \$1, and a position that can't be exited is worse than no
    /// position.
    pub min_order_usd: Decimal,
    /// Hard cap on total open exposure as a fraction of capital.
    pub max_total_exposure_pct: Decimal,
}

impl Default for RiskConfig {
    fn default() -> Self {
        Self {
            capital_usd: dec!(250),
            daily_max_loss_pct: dec!(0.05),
            monthly_max_loss_pct: dec!(0.15),
            max_drawdown_pct: dec!(0.25),
            total_max_loss_pct: dec!(0.40),
            pause_on_breach_minutes: 60,
            max_consecutive_losses: 6,
            enable_dynamic_sizing: true,
            base_position_pct: dec!(0.02),
            min_position_pct: dec!(0.01),
            max_position_pct: dec!(0.05),
            loss_sizing_reduction: dec!(0.20),
            win_sizing_increase: dec!(0.10),
            min_order_usd: dec!(1.5),
            max_total_exposure_pct: dec!(0.30),
        }
    }
}

impl RiskConfig {
    /// Build from `POLYMARKET_RISK_*` env vars, falling back to [`Default`].
    pub fn from_env() -> Self {
        let base = Self::default();
        let dec_env = |key: &str, fallback: Decimal| -> Decimal {
            std::env::var(key)
                .ok()
                .and_then(|v| v.parse::<Decimal>().ok())
                .unwrap_or(fallback)
        };
        Self {
            capital_usd: dec_env("POLYMARKET_CAPITAL_USD", base.capital_usd),
            daily_max_loss_pct: dec_env("POLYMARKET_DAILY_MAX_LOSS_PCT", base.daily_max_loss_pct),
            monthly_max_loss_pct: dec_env(
                "POLYMARKET_MONTHLY_MAX_LOSS_PCT",
                base.monthly_max_loss_pct,
            ),
            max_drawdown_pct: dec_env("POLYMARKET_MAX_DRAWDOWN_PCT", base.max_drawdown_pct),
            total_max_loss_pct: dec_env("POLYMARKET_TOTAL_MAX_LOSS_PCT", base.total_max_loss_pct),
            pause_on_breach_minutes: std::env::var("POLYMARKET_PAUSE_MINUTES")
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(base.pause_on_breach_minutes),
            max_consecutive_losses: std::env::var("POLYMARKET_MAX_CONSECUTIVE_LOSSES")
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(base.max_consecutive_losses),
            base_position_pct: dec_env("POLYMARKET_BASE_POSITION_PCT", base.base_position_pct),
            min_position_pct: dec_env("POLYMARKET_MIN_POSITION_PCT", base.min_position_pct),
            max_position_pct: dec_env("POLYMARKET_MAX_POSITION_PCT", base.max_position_pct),
            min_order_usd: dec_env("POLYMARKET_MIN_ORDER_USD", base.min_order_usd),
            ..base
        }
    }
}

/// Why trading is currently blocked.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", tag = "state")]
pub enum TradeGate {
    /// Clear to trade.
    Allowed,
    /// Temporarily blocked; resumes on its own at `until_ms`.
    Paused { until_ms: i64, reason: String },
    /// Blocked until an operator resets. Never self-clears.
    Halted { reason: String },
}

impl TradeGate {
    pub fn is_allowed(&self) -> bool {
        matches!(self, TradeGate::Allowed)
    }

    /// Short label for logs/metrics.
    pub fn label(&self) -> &'static str {
        match self {
            TradeGate::Allowed => "allowed",
            TradeGate::Paused { .. } => "paused",
            TradeGate::Halted { .. } => "halted",
        }
    }
}

/// Running PnL/streak state. Serializable so a restart doesn't silently reset
/// a breach — a bot that forgets it hit its monthly limit is not risk-managed.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RiskState {
    pub daily_pnl: Decimal,
    pub monthly_pnl: Decimal,
    pub total_pnl: Decimal,
    pub peak_capital: Decimal,
    pub current_capital: Decimal,
    pub current_drawdown: Decimal,
    pub consecutive_losses: u32,
    pub consecutive_wins: u32,
    pub trades_recorded: u64,
    pub permanently_halted: bool,
    pub halt_reason: Option<String>,
    pub paused_until_ms: i64,
    pub pause_reason: Option<String>,
    pub day_started_ms: i64,
    pub month_started_ms: i64,
    /// Sum of currently-open position notionals, in USD.
    pub open_exposure_usd: Decimal,
}

impl RiskState {
    pub fn new(capital: Decimal, now_ms: i64) -> Self {
        Self {
            daily_pnl: Decimal::ZERO,
            monthly_pnl: Decimal::ZERO,
            total_pnl: Decimal::ZERO,
            peak_capital: capital,
            current_capital: capital,
            current_drawdown: Decimal::ZERO,
            consecutive_losses: 0,
            consecutive_wins: 0,
            trades_recorded: 0,
            permanently_halted: false,
            halt_reason: None,
            paused_until_ms: 0,
            pause_reason: None,
            day_started_ms: now_ms,
            month_started_ms: now_ms,
            open_exposure_usd: Decimal::ZERO,
        }
    }
}

/// The gate every strategy consults before opening a position.
#[derive(Debug, Clone)]
pub struct RiskManager {
    pub config: RiskConfig,
    pub state: RiskState,
}

impl RiskManager {
    pub fn new(config: RiskConfig, now_ms: i64) -> Self {
        let state = RiskState::new(config.capital_usd, now_ms);
        Self { config, state }
    }

    /// Roll the day/month windows and refresh equity/drawdown. Called by
    /// [`Self::can_trade`]; exposed separately so a status endpoint can read
    /// current numbers without implying a trade decision.
    pub fn refresh(&mut self, now_ms: i64) {
        if now_ms - self.state.day_started_ms >= MS_PER_DAY {
            self.state.daily_pnl = Decimal::ZERO;
            self.state.day_started_ms = now_ms;
        }
        if now_ms - self.state.month_started_ms >= 30 * MS_PER_DAY {
            self.state.monthly_pnl = Decimal::ZERO;
            self.state.month_started_ms = now_ms;
        }
        self.state.current_capital = self.config.capital_usd + self.state.total_pnl;
        if self.state.current_capital > self.state.peak_capital {
            self.state.peak_capital = self.state.current_capital;
        }
        self.state.current_drawdown = if self.state.peak_capital > Decimal::ZERO {
            ((self.state.peak_capital - self.state.current_capital) / self.state.peak_capital)
                .max(Decimal::ZERO)
        } else {
            Decimal::ZERO
        };
    }

    /// Evaluate all four layers. Layers are checked most-severe-first so a
    /// wallet that has blown through several limits reports the one that
    /// actually matters (a permanent halt, not "paused 60 min").
    pub fn can_trade(&mut self, now_ms: i64) -> TradeGate {
        self.refresh(now_ms);

        if self.state.permanently_halted {
            return TradeGate::Halted {
                reason: self
                    .state
                    .halt_reason
                    .clone()
                    .unwrap_or_else(|| "trading permanently halted".into()),
            };
        }

        // Layer 4 — total loss. Latched: once set it survives restarts via
        // the serialized state and only an operator can clear it.
        let total_limit = self.config.capital_usd * self.config.total_max_loss_pct;
        if total_limit > Decimal::ZERO && self.state.total_pnl <= -total_limit {
            let reason = format!(
                "total loss limit reached: {} vs limit -{} ({}% of capital) — permanent halt, \
                 review the strategy before restarting with new capital",
                self.state.total_pnl,
                total_limit,
                self.config.total_max_loss_pct * dec!(100)
            );
            self.state.permanently_halted = true;
            self.state.halt_reason = Some(reason.clone());
            return TradeGate::Halted { reason };
        }

        // Layer 3 — drawdown from peak equity.
        if self.config.max_drawdown_pct > Decimal::ZERO
            && self.state.current_drawdown >= self.config.max_drawdown_pct
        {
            return self.pause(
                now_ms,
                7 * MS_PER_DAY,
                format!(
                    "max drawdown {}% reached (peak {}, now {}) — paused 7 days",
                    (self.state.current_drawdown * dec!(100)).round_dp(1),
                    self.state.peak_capital.round_dp(2),
                    self.state.current_capital.round_dp(2)
                ),
            );
        }

        // Layer 2 — monthly loss.
        let monthly_limit = self.config.capital_usd * self.config.monthly_max_loss_pct;
        if monthly_limit > Decimal::ZERO && self.state.monthly_pnl <= -monthly_limit {
            return self.pause(
                now_ms,
                30 * MS_PER_DAY,
                format!(
                    "monthly loss limit breached: {} vs limit -{} — paused until next month",
                    self.state.monthly_pnl.round_dp(2),
                    monthly_limit.round_dp(2)
                ),
            );
        }

        // Layer 1 — daily loss.
        let daily_limit = self.config.capital_usd * self.config.daily_max_loss_pct;
        if daily_limit > Decimal::ZERO && self.state.daily_pnl <= -daily_limit {
            return self.pause(
                now_ms,
                self.config.pause_on_breach_minutes * MS_PER_MINUTE,
                format!(
                    "daily loss limit breached: {} vs limit -{} — paused {} minutes",
                    self.state.daily_pnl.round_dp(2),
                    daily_limit.round_dp(2),
                    self.config.pause_on_breach_minutes
                ),
            );
        }

        // Losing-streak circuit breaker.
        if self.config.max_consecutive_losses > 0
            && self.state.consecutive_losses >= self.config.max_consecutive_losses
        {
            return self.pause(
                now_ms,
                self.config.pause_on_breach_minutes * MS_PER_MINUTE,
                format!(
                    "{} consecutive losses — paused {} minutes",
                    self.state.consecutive_losses, self.config.pause_on_breach_minutes
                ),
            );
        }

        // An existing pause outlives the condition that set it.
        if now_ms < self.state.paused_until_ms {
            return TradeGate::Paused {
                until_ms: self.state.paused_until_ms,
                reason: self
                    .state
                    .pause_reason
                    .clone()
                    .unwrap_or_else(|| "paused".into()),
            };
        }
        // Pause elapsed — clear it so the reason doesn't linger in status.
        if self.state.paused_until_ms > 0 {
            self.state.paused_until_ms = 0;
            self.state.pause_reason = None;
        }

        TradeGate::Allowed
    }

    fn pause(&mut self, now_ms: i64, duration_ms: i64, reason: String) -> TradeGate {
        let until = now_ms + duration_ms;
        // Never shorten an existing, longer pause: a fresh daily breach must
        // not release a monthly one.
        if until > self.state.paused_until_ms {
            self.state.paused_until_ms = until;
            self.state.pause_reason = Some(reason.clone());
        }
        TradeGate::Paused {
            until_ms: self.state.paused_until_ms,
            reason: self
                .state
                .pause_reason
                .clone()
                .unwrap_or(reason),
        }
    }

    /// Record a settled trade's realized PnL and update the streak counters.
    pub fn record_trade(&mut self, profit_usd: Decimal) {
        self.state.trades_recorded += 1;
        self.state.daily_pnl += profit_usd;
        self.state.monthly_pnl += profit_usd;
        self.state.total_pnl += profit_usd;
        if profit_usd < Decimal::ZERO {
            self.state.consecutive_losses += 1;
            self.state.consecutive_wins = 0;
        } else {
            self.state.consecutive_losses = 0;
            self.state.consecutive_wins += 1;
        }
    }

    /// Fraction of capital to risk on the next trade, adapted to the streak
    /// and clamped to `[min_position_pct, max_position_pct]`.
    ///
    /// Shrink starts after 2 consecutive losses and compounds; growth starts
    /// after 3 consecutive wins and is capped at 5 increments so a hot streak
    /// can't ladder the size to the ceiling in one session.
    pub fn position_size_pct(&self) -> Decimal {
        let base = self.config.base_position_pct;
        if !self.config.enable_dynamic_sizing {
            return base;
        }
        let mut size = base;

        if self.state.consecutive_losses > 2 {
            let steps = self.state.consecutive_losses - 2;
            let factor = Decimal::ONE - self.config.loss_sizing_reduction;
            for _ in 0..steps.min(20) {
                size *= factor;
            }
        }

        if self.state.consecutive_wins > 3 {
            let steps = Decimal::from((self.state.consecutive_wins - 3).min(5));
            size *= Decimal::ONE + steps * self.config.win_sizing_increase;
        }

        size.clamp(self.config.min_position_pct, self.config.max_position_pct)
    }

    /// USD size for the next position, after streak sizing, the exposure cap
    /// and the venue minimum.
    ///
    /// Returns `None` when the trade cannot be opened safely — including the
    /// case where the remaining exposure headroom is *below the venue
    /// minimum*, because a position too small to exit is worse than none.
    pub fn position_size_usd(&self) -> Option<Decimal> {
        let target = self.config.capital_usd * self.position_size_pct();

        let exposure_cap = self.config.capital_usd * self.config.max_total_exposure_pct;
        let headroom = exposure_cap - self.state.open_exposure_usd;
        if headroom <= Decimal::ZERO {
            return None;
        }
        let size = target.min(headroom);

        if size < self.config.min_order_usd {
            return None;
        }
        Some(size)
    }

    /// Track an opened position against the exposure cap.
    pub fn add_exposure(&mut self, notional_usd: Decimal) {
        self.state.open_exposure_usd += notional_usd;
    }

    /// Release exposure when a position closes. Floors at zero so a
    /// double-release can't create phantom headroom.
    pub fn release_exposure(&mut self, notional_usd: Decimal) {
        self.state.open_exposure_usd =
            (self.state.open_exposure_usd - notional_usd).max(Decimal::ZERO);
    }

    /// Operator reset of a permanent halt. Deliberately explicit — nothing in
    /// the automated path may call this.
    pub fn clear_halt(&mut self) {
        self.state.permanently_halted = false;
        self.state.halt_reason = None;
        self.state.paused_until_ms = 0;
        self.state.pause_reason = None;
        self.state.consecutive_losses = 0;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const T0: i64 = 1_700_000_000_000;

    fn manager() -> RiskManager {
        RiskManager::new(
            RiskConfig {
                capital_usd: dec!(250),
                ..Default::default()
            },
            T0,
        )
    }

    #[test]
    fn clean_slate_allows_trading() {
        assert_eq!(manager().can_trade(T0), TradeGate::Allowed);
    }

    #[test]
    fn layer1_daily_loss_pauses_for_the_configured_window() {
        let mut m = manager();
        // 5% of $250 = $12.50.
        m.record_trade(dec!(-13));
        let gate = m.can_trade(T0);
        let TradeGate::Paused { until_ms, .. } = gate else {
            panic!("expected a pause, got {gate:?}");
        };
        assert_eq!(until_ms, T0 + 60 * MS_PER_MINUTE);
        // Still paused a minute later, clear once the window elapses.
        assert!(!m.can_trade(T0 + MS_PER_MINUTE).is_allowed());
        // Roll past the daily window too, so the PnL resets and the pause ends.
        assert!(m.can_trade(T0 + MS_PER_DAY + 1).is_allowed());
    }

    #[test]
    fn layer2_monthly_loss_outlasts_a_daily_reset() {
        let mut m = manager();
        // 15% of $250 = $37.50, spread so no single day trips layer 1 alone.
        m.record_trade(dec!(-38));
        let gate = m.can_trade(T0);
        let TradeGate::Paused { until_ms, reason } = gate else {
            panic!("expected a pause");
        };
        assert!(reason.contains("monthly"), "got: {reason}");
        assert_eq!(until_ms, T0 + 30 * MS_PER_DAY);
        // A new day resets daily PnL but must NOT release the monthly pause.
        assert!(!m.can_trade(T0 + MS_PER_DAY + 1).is_allowed());
    }

    #[test]
    fn layer3_drawdown_measures_from_peak_not_from_start() {
        let mut m = manager();
        // Run capital up to $350, then give back 25% of the peak ($87.50).
        m.record_trade(dec!(100));
        assert!(m.can_trade(T0).is_allowed());
        assert_eq!(m.state.peak_capital, dec!(350));
        m.record_trade(dec!(-88));
        let gate = m.can_trade(T0);
        let TradeGate::Paused { reason, .. } = gate else {
            panic!("expected a drawdown pause");
        };
        assert!(reason.contains("drawdown"), "got: {reason}");
        // Total PnL is still positive (+$12) — only the peak-relative drop
        // trips this layer.
        assert!(m.state.total_pnl > Decimal::ZERO);
    }

    #[test]
    fn layer4_total_loss_halts_permanently_and_does_not_self_clear() {
        let mut m = manager();
        // 40% of $250 = $100.
        m.record_trade(dec!(-101));
        let gate = m.can_trade(T0);
        assert!(matches!(gate, TradeGate::Halted { .. }), "got {gate:?}");
        // A year later it is still halted — this layer never expires.
        assert!(matches!(
            m.can_trade(T0 + 365 * MS_PER_DAY),
            TradeGate::Halted { .. }
        ));
        // Only an explicit operator reset clears it.
        m.clear_halt();
        m.state.total_pnl = Decimal::ZERO;
        m.state.daily_pnl = Decimal::ZERO;
        m.state.monthly_pnl = Decimal::ZERO;
        assert!(m.can_trade(T0 + 365 * MS_PER_DAY).is_allowed());
    }

    #[test]
    fn severe_breach_wins_over_mild_one() {
        let mut m = manager();
        // A single loss that trips daily, monthly AND total at once must
        // report the halt, not the 60-minute pause.
        m.record_trade(dec!(-200));
        assert!(matches!(m.can_trade(T0), TradeGate::Halted { .. }));
    }

    #[test]
    fn losing_streak_breaker_fires_without_a_pnl_breach() {
        let mut m = manager();
        // Six tiny losses: nowhere near the 5% daily limit, but the streak
        // says the edge has stopped working.
        for _ in 0..6 {
            m.record_trade(dec!(-0.10));
        }
        let gate = m.can_trade(T0);
        let TradeGate::Paused { reason, .. } = gate else {
            panic!("expected a streak pause, got {gate:?}");
        };
        assert!(reason.contains("consecutive"), "got: {reason}");
    }

    #[test]
    fn sizing_shrinks_on_losses_and_grows_on_wins_within_bounds() {
        let mut m = manager();
        assert_eq!(m.position_size_pct(), dec!(0.02), "base size");

        // Two losses don't shrink yet; the third starts compounding.
        m.record_trade(dec!(-1));
        m.record_trade(dec!(-1));
        assert_eq!(m.position_size_pct(), dec!(0.02));
        m.record_trade(dec!(-1));
        assert_eq!(m.position_size_pct(), dec!(0.016), "0.02 × 0.8");
        m.record_trade(dec!(-1));
        assert_eq!(m.position_size_pct(), dec!(0.0128), "0.02 × 0.8²");

        // A long losing streak floors at min_position_pct, never zero.
        for _ in 0..40 {
            m.record_trade(dec!(-1));
        }
        assert_eq!(m.position_size_pct(), dec!(0.01), "clamped to the floor");

        // Wins reset the streak; growth starts after the third.
        for _ in 0..4 {
            m.record_trade(dec!(1));
        }
        assert_eq!(m.position_size_pct(), dec!(0.022), "0.02 × 1.1");
        // Growth stops at 5 increments (×1.5), so from a 2% base the streak
        // cap binds at 3% — well below the 5% ceiling. However hot the run
        // gets, size never ladders to the maximum on wins alone.
        for _ in 0..50 {
            m.record_trade(dec!(1));
        }
        assert_eq!(m.position_size_pct(), dec!(0.03));
        assert!(m.position_size_pct() <= m.config.max_position_pct);
    }

    #[test]
    fn dynamic_sizing_can_be_switched_off() {
        let mut m = RiskManager::new(
            RiskConfig {
                enable_dynamic_sizing: false,
                ..Default::default()
            },
            T0,
        );
        for _ in 0..10 {
            m.record_trade(dec!(-1));
        }
        assert_eq!(m.position_size_pct(), m.config.base_position_pct);
    }

    #[test]
    fn exposure_cap_bounds_size_and_refuses_unexitable_scraps() {
        let mut m = manager();
        // Cap is 30% of $250 = $75. Base size is 2% = $5.
        assert_eq!(m.position_size_usd(), Some(dec!(5)));

        // With $74 open, headroom is $1 — below the $1.50 venue minimum, so
        // no position at all rather than one we couldn't exit.
        m.add_exposure(dec!(74));
        assert_eq!(m.position_size_usd(), None);

        // At the cap exactly, also nothing.
        m.add_exposure(dec!(1));
        assert_eq!(m.position_size_usd(), None);

        // Releasing frees headroom again, and can't go negative.
        m.release_exposure(dec!(1000));
        assert_eq!(m.state.open_exposure_usd, Decimal::ZERO);
        assert_eq!(m.position_size_usd(), Some(dec!(5)));
    }

    #[test]
    fn headroom_partially_caps_a_full_size_trade() {
        let mut m = manager();
        m.add_exposure(dec!(72)); // $3 of headroom, above the $1.50 minimum
        assert_eq!(m.position_size_usd(), Some(dec!(3)));
    }

    #[test]
    fn day_rollover_resets_only_the_daily_window() {
        let mut m = manager();
        m.record_trade(dec!(-5));
        m.refresh(T0 + MS_PER_DAY + 1);
        assert_eq!(m.state.daily_pnl, Decimal::ZERO);
        assert_eq!(m.state.monthly_pnl, dec!(-5), "monthly survives a new day");
        assert_eq!(m.state.total_pnl, dec!(-5), "total is never reset");
    }

    #[test]
    fn month_rollover_resets_the_monthly_window() {
        let mut m = manager();
        m.record_trade(dec!(-5));
        m.refresh(T0 + 30 * MS_PER_DAY + 1);
        assert_eq!(m.state.monthly_pnl, Decimal::ZERO);
        assert_eq!(m.state.total_pnl, dec!(-5));
    }
}
