use std::collections::HashMap;
use std::sync::Mutex;

use chrono::{DateTime, Datelike, NaiveDate, Utc};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use serde::{Deserialize, Serialize};

use crate::domain::{ArbOpportunity, ExecutionFeedback, ExecutionStatus, Symbol};

/// Pre-trade risk limits. A zero value means "no limit" for that field, so
/// an unconfigured profile keeps today's behavior. Limits are denominated in
/// the quote currency (typically USDT) — the controller treats `buy_price *
/// quantity` as the trade's USD-equivalent notional.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RiskConfig {
    /// Maximum notional per single arb pair attempt. 0 = no limit.
    #[serde(default)]
    pub max_trade_usd: Decimal,
    /// Stop placing new trades once today's realized losses (negative
    /// realized edge) reach this. 0 = no limit. Resets at UTC midnight.
    #[serde(default)]
    pub daily_loss_limit_usd: Decimal,
    /// Hard cap on cumulative notional held in a single symbol. 0 = no
    /// limit.
    #[serde(default)]
    pub max_open_notional_usd_per_symbol: Decimal,
    /// Operator kill-switch. When true, no new orders go out regardless of
    /// other limits.
    #[serde(default)]
    pub kill_switch: bool,
}

impl Default for RiskConfig {
    fn default() -> Self {
        Self {
            max_trade_usd: Decimal::ZERO,
            daily_loss_limit_usd: Decimal::ZERO,
            max_open_notional_usd_per_symbol: Decimal::ZERO,
            kill_switch: false,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RiskRejection {
    KillSwitch,
    TradeNotionalExceedsLimit,
    DailyLossLimitReached,
    SymbolNotionalCapReached,
}

impl RiskRejection {
    pub fn as_str(&self) -> &'static str {
        match self {
            RiskRejection::KillSwitch => "kill_switch",
            RiskRejection::TradeNotionalExceedsLimit => "trade_notional_limit",
            RiskRejection::DailyLossLimitReached => "daily_loss_limit",
            RiskRejection::SymbolNotionalCapReached => "symbol_notional_cap",
        }
    }
}

#[derive(Debug)]
struct RiskState {
    /// UTC date the running loss applies to. When the wall clock crosses
    /// midnight UTC, `realized_pnl_today` resets to zero.
    pnl_anchor: NaiveDate,
    realized_pnl_today: Decimal,
    /// Best-effort tally of in-flight notional per symbol (incremented at
    /// reservation, decremented when execution completes).
    open_notional: HashMap<Symbol, Decimal>,
}

#[derive(Debug)]
pub struct RiskController {
    config: RiskConfig,
    state: Mutex<RiskState>,
}

impl RiskController {
    pub fn new(config: RiskConfig) -> Self {
        Self {
            config,
            state: Mutex::new(RiskState {
                pnl_anchor: Utc::now().date_naive(),
                realized_pnl_today: Decimal::ZERO,
                open_notional: HashMap::new(),
            }),
        }
    }

    pub fn config(&self) -> &RiskConfig {
        &self.config
    }

    /// Pre-trade check. Reserves the notional on success so concurrent
    /// callers see the updated `open_notional`. Caller is responsible for
    /// invoking `record_outcome` to release the reservation.
    pub fn try_reserve(&self, opportunity: &ArbOpportunity) -> Result<Reservation, RiskRejection> {
        if self.config.kill_switch {
            return Err(RiskRejection::KillSwitch);
        }

        let notional = trade_notional(opportunity);

        if !is_zero_or_unset(self.config.max_trade_usd) && notional > self.config.max_trade_usd {
            return Err(RiskRejection::TradeNotionalExceedsLimit);
        }

        let mut state = self.state.lock().expect("risk state mutex poisoned");
        roll_day_if_needed(&mut state);

        if !is_zero_or_unset(self.config.daily_loss_limit_usd)
            && state.realized_pnl_today.is_sign_negative()
            && state.realized_pnl_today.abs() >= self.config.daily_loss_limit_usd
        {
            return Err(RiskRejection::DailyLossLimitReached);
        }

        if !is_zero_or_unset(self.config.max_open_notional_usd_per_symbol) {
            let current = state
                .open_notional
                .get(&opportunity.symbol)
                .copied()
                .unwrap_or(Decimal::ZERO);
            if current + notional > self.config.max_open_notional_usd_per_symbol {
                return Err(RiskRejection::SymbolNotionalCapReached);
            }
        }

        let entry = state
            .open_notional
            .entry(opportunity.symbol.clone())
            .or_insert(Decimal::ZERO);
        *entry += notional;

        Ok(Reservation {
            symbol: opportunity.symbol.clone(),
            notional,
        })
    }

    /// Update PnL and release reserved notional once an execution settles.
    pub fn record_outcome(&self, reservation: Reservation, feedback: &ExecutionFeedback) {
        let mut state = self.state.lock().expect("risk state mutex poisoned");
        roll_day_if_needed(&mut state);

        if let Some(slot) = state.open_notional.get_mut(&reservation.symbol) {
            *slot -= reservation.notional;
            if *slot <= Decimal::ZERO {
                state.open_notional.remove(&reservation.symbol);
            }
        }

        let realized = realized_usd(feedback, reservation.notional);
        state.realized_pnl_today += realized;
    }
}

/// Token returned by `try_reserve`. Holding it represents an in-flight
/// notional reservation which `record_outcome` releases.
#[derive(Debug, Clone)]
pub struct Reservation {
    symbol: Symbol,
    notional: Decimal,
}

fn trade_notional(opportunity: &ArbOpportunity) -> Decimal {
    opportunity.buy_price * opportunity.quantity
}

fn realized_usd(feedback: &ExecutionFeedback, notional: Decimal) -> Decimal {
    let edge_bps = feedback.realized_edge_bps.unwrap_or_default();
    // Prefer the actually-filled notional (executed buy price × filled qty) over
    // the reserved notional: an IOC buy can partially fill, and applying the
    // per-unit edge to the full reserved size would overstate the P&L. Fall back
    // to the reservation when the executed price isn't known.
    let filled_notional = match feedback.trade.buy_executed_price {
        Some(price) if price > Decimal::ZERO && feedback.trade.quantity > Decimal::ZERO => {
            price * feedback.trade.quantity
        }
        _ => notional,
    };
    let pnl = (filled_notional * edge_bps) / dec!(10000);
    match feedback.status {
        ExecutionStatus::Success
        | ExecutionStatus::BuyOnlyHedged
        | ExecutionStatus::SellOnlyHedged => pnl,
        // For hard failures the realized edge was None; treat as zero, not
        // as an unbounded loss. Operators get loss visibility through the
        // hedged/buy_only/sell_only outcomes which carry a real number.
        // `Skipped` (no fills at all) and `BuyOnlyHeld` (open inventory we
        // haven't closed yet) are also zero-PnL events at this point —
        // the held inventory's PnL is realized when a future trade
        // consumes it, not now.
        ExecutionStatus::Failed | ExecutionStatus::Skipped | ExecutionStatus::BuyOnlyHeld => {
            Decimal::ZERO
        }
    }
}

fn is_zero_or_unset(value: Decimal) -> bool {
    value.is_zero() || value.is_sign_negative()
}

fn roll_day_if_needed(state: &mut RiskState) {
    let today = Utc::now().date_naive();
    if today != state.pnl_anchor {
        state.pnl_anchor = today;
        state.realized_pnl_today = Decimal::ZERO;
    }
}

/// Returns true when the current UTC date is `day`. Helper for tests/logs.
pub fn is_today(day: DateTime<Utc>) -> bool {
    let now = Utc::now();
    now.year() == day.year() && now.ordinal() == day.ordinal()
}

/// Helper used by the runtime to decide whether any non-testnet exchange
/// will see real orders. Live mode should be off whenever every leg is
/// testnet — but operators can also force it off via env to disable real
/// execution globally.
#[derive(Debug, Clone, Copy)]
pub enum LiveModeDecision {
    /// All legs are in sandbox/testnet, live-mode toggle has no effect.
    AllTestnet,
    /// Profile is live, env permits, real orders allowed.
    LiveAllowed,
    /// Profile asked for live but env kill-switch is set, or profile is
    /// paper-mode while at least one leg points at production. Block.
    Blocked(&'static str),
}

pub fn evaluate_live_mode(profile_live: bool, any_production_leg: bool) -> LiveModeDecision {
    let env_allows_live = matches!(
        std::env::var("ARB_ALLOW_LIVE_MODE").as_deref(),
        Ok("1") | Ok("true") | Ok("TRUE") | Ok("yes")
    );

    if !any_production_leg {
        return LiveModeDecision::AllTestnet;
    }

    if !profile_live {
        return LiveModeDecision::Blocked(
            "profile mode is 'simulation' but at least one exchange is configured against production credentials; switch the profile to live or move the exchange to testnet",
        );
    }

    if !env_allows_live {
        return LiveModeDecision::Blocked(
            "ARB_ALLOW_LIVE_MODE is not set; the operator has not enabled real-money execution on this host",
        );
    }

    LiveModeDecision::LiveAllowed
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::domain::{ExchangeId, PathKey, TradeDetails};
    use std::time::Instant;

    fn dummy_opportunity(symbol: &str, price: Decimal, qty: Decimal) -> ArbOpportunity {
        ArbOpportunity {
            symbol: Symbol::new(symbol),
            buy_exchange: ExchangeId::new("a"),
            sell_exchange: ExchangeId::new("b"),
            buy_price: price,
            sell_price: price + dec!(1),
            quantity: qty,
            gross_spread_bps: dec!(10),
            net_edge_bps: dec!(8),
            buy_fee_bps: dec!(1),
            sell_fee_bps: dec!(1),
            slippage_tolerance_bps: dec!(0),
            max_quote_age: std::time::Duration::from_secs(1),
            price_scale: 2,
            detected_at: Instant::now(),
            db_id: None,
            plan: crate::domain::ExecutionPlan::Taker,
        }
    }

    fn dummy_feedback(status: ExecutionStatus, realized_bps: Option<Decimal>) -> ExecutionFeedback {
        ExecutionFeedback {
            path: PathKey {
                symbol: Symbol::new("X"),
                buy_exchange: ExchangeId::new("a"),
                sell_exchange: ExchangeId::new("b"),
            },
            status,
            realized_edge_bps: realized_bps,
            trade: TradeDetails {
                opportunity_id: None,
                buy_price: dec!(0),
                sell_price: dec!(0),
                buy_executed_price: None,
                sell_executed_price: None,
                quantity: dec!(0),
                expected_edge_bps: dec!(0),
                buy_fee_bps: dec!(0),
                sell_fee_bps: dec!(0),
                failure_reason: None,
            },
        }
    }

    #[test]
    fn rejects_when_kill_switch_set() {
        let controller = RiskController::new(RiskConfig {
            kill_switch: true,
            ..RiskConfig::default()
        });
        let opp = dummy_opportunity("X", dec!(100), dec!(1));
        assert_eq!(
            controller.try_reserve(&opp).unwrap_err(),
            RiskRejection::KillSwitch
        );
    }

    #[test]
    fn rejects_oversized_trade() {
        let controller = RiskController::new(RiskConfig {
            max_trade_usd: dec!(50),
            ..RiskConfig::default()
        });
        let opp = dummy_opportunity("X", dec!(100), dec!(1));
        assert_eq!(
            controller.try_reserve(&opp).unwrap_err(),
            RiskRejection::TradeNotionalExceedsLimit
        );
    }

    #[test]
    fn caps_per_symbol_open_notional() {
        let controller = RiskController::new(RiskConfig {
            max_open_notional_usd_per_symbol: dec!(150),
            ..RiskConfig::default()
        });
        let opp = dummy_opportunity("X", dec!(100), dec!(1));
        let _first = controller.try_reserve(&opp).expect("first ok");
        assert_eq!(
            controller.try_reserve(&opp).unwrap_err(),
            RiskRejection::SymbolNotionalCapReached
        );
    }

    #[test]
    fn daily_loss_limit_blocks_after_realized_loss() {
        let controller = RiskController::new(RiskConfig {
            daily_loss_limit_usd: dec!(5),
            ..RiskConfig::default()
        });
        let opp = dummy_opportunity("X", dec!(100), dec!(1));
        let reservation = controller.try_reserve(&opp).expect("first ok");
        // Realized -10 bps on $100 = -$0.10; loop until we cross -5.
        for _ in 0..60 {
            controller.record_outcome(
                reservation.clone(),
                &dummy_feedback(ExecutionStatus::BuyOnlyHedged, Some(dec!(-10))),
            );
        }
        assert_eq!(
            controller.try_reserve(&opp).unwrap_err(),
            RiskRejection::DailyLossLimitReached
        );
    }

    #[test]
    fn live_mode_blocks_when_env_unset() {
        // SAFETY: tests run single-threaded by default; this mutates env.
        unsafe { std::env::remove_var("ARB_ALLOW_LIVE_MODE") };
        let decision = evaluate_live_mode(true, true);
        assert!(matches!(decision, LiveModeDecision::Blocked(_)));
    }

    #[test]
    fn live_mode_allows_with_env_and_profile() {
        unsafe { std::env::set_var("ARB_ALLOW_LIVE_MODE", "true") };
        let decision = evaluate_live_mode(true, true);
        unsafe { std::env::remove_var("ARB_ALLOW_LIVE_MODE") };
        assert!(matches!(decision, LiveModeDecision::LiveAllowed));
    }
}
