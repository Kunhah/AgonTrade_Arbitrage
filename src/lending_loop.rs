//! Leveraged stablecoin lending carry (the DeFi "multiply" / looping trade).
//!
//! This is deliberately separate from instant CEX arbitrage and spot-perp
//! funding carry.  The trade supplies a yield-bearing stablecoin as collateral,
//! borrows a cheaper stablecoin, swaps the borrow into more collateral, and
//! repeats.  Its return comes from the *rate* spread over time, not from a
//! quote discrepancy that must be crossed immediately.
//!
//! This module owns the economics and the risk gate.  It does not submit a
//! transaction: a protocol adapter must supply current lending-market data and
//! execute the protocol-specific supply/borrow/swap steps.  Keeping the gate
//! here means an adapter cannot accidentally turn an attractive headline APY
//! into a position with insufficient liquidation room.

use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use serde::{Deserialize, Serialize};

/// User-selected limits for a lending loop.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LendingLoopConfig {
    /// Capital supplied before any borrowing, denominated in USD.
    pub equity_usd: Decimal,
    /// Desired total collateral / equity.  `1` is unlevered; `6.2` means
    /// $1,000 equity becomes $6,200 collateral and $5,200 debt.
    pub target_multiplier: Decimal,
    /// Smallest acceptable collateral-price drop before liquidation, in
    /// percent.  This is a depeg buffer, not an expected loss allowance.
    pub min_liquidation_buffer_pct: Decimal,
    /// Minimum annualized return after borrow cost and amortized entry/exit
    /// costs.  `5` means 5% APR.
    pub min_net_apr_pct: Decimal,
    /// Expected hold duration used to annualize one-time costs.
    pub assumed_hold_days: Decimal,
    /// Refuse a market whose borrow APY is above this ceiling, even if the
    /// current spread happens to clear the APR floor.
    pub max_borrow_apy_pct: Decimal,
}

impl Default for LendingLoopConfig {
    fn default() -> Self {
        Self {
            equity_usd: dec!(1000),
            target_multiplier: dec!(6),
            min_liquidation_buffer_pct: dec!(5),
            min_net_apr_pct: dec!(5),
            assumed_hold_days: dec!(30),
            max_borrow_apy_pct: dec!(12),
        }
    }
}

/// A fresh rate and risk snapshot from a lending protocol.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LendingMarketSnapshot {
    pub protocol: String,
    pub chain: String,
    pub collateral_asset: String,
    pub debt_asset: String,
    /// Yield paid on supplied collateral, expressed as a percentage APR.
    pub supply_apy_pct: Decimal,
    /// Variable borrow cost, expressed as a percentage APR.
    pub borrow_apy_pct: Decimal,
    /// Protocol liquidation LTV as a fraction: `0.89` means liquidation at
    /// debt / collateral = 89%.
    pub max_ltv: Decimal,
    /// All expected one-time costs for opening *and closing* the complete
    /// loop, in bps of equity.  Include every swap, routing fee, network fee,
    /// and protocol fee; do not hide them in the headline rate spread.
    pub roundtrip_cost_bps_of_equity: Decimal,
}

/// Fully explained output of the lending-loop rate and liquidation gate.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LendingLoopOpportunity {
    pub protocol: String,
    pub chain: String,
    pub collateral_asset: String,
    pub debt_asset: String,
    pub equity_usd: Decimal,
    pub collateral_usd: Decimal,
    pub debt_usd: Decimal,
    pub multiplier: Decimal,
    pub ltv_pct: Decimal,
    pub supply_income_apr_usd: Decimal,
    pub borrow_cost_apr_usd: Decimal,
    pub gross_net_apr_pct: Decimal,
    pub one_time_cost_apr_pct: Decimal,
    pub net_apr_pct: Decimal,
    /// Collateral price fall from its entry value which reaches max LTV.
    pub liquidation_buffer_pct: Decimal,
    pub recommended: bool,
    pub reject_reason: Option<String>,
}

/// Score a lending-loop carry using the real leveraged cash flows.
///
/// For a multiplier `m`, collateral is `equity * m` and debt is
/// `equity * (m - 1)`.  Therefore the gross return on equity is
/// `supply_apy * m - borrow_apy * (m - 1)`, before transaction costs.
pub fn score_lending_loop(
    market: &LendingMarketSnapshot,
    cfg: &LendingLoopConfig,
) -> LendingLoopOpportunity {
    let invalid = cfg.equity_usd <= Decimal::ZERO
        || cfg.target_multiplier < Decimal::ONE
        || market.max_ltv <= Decimal::ZERO
        || market.max_ltv >= Decimal::ONE
        || cfg.assumed_hold_days <= Decimal::ZERO;

    let multiplier = cfg.target_multiplier;
    let collateral_usd = cfg.equity_usd * multiplier;
    let debt_usd = (collateral_usd - cfg.equity_usd).max(Decimal::ZERO);
    let ltv = if collateral_usd > Decimal::ZERO {
        debt_usd / collateral_usd
    } else {
        Decimal::ZERO
    };
    // Debt remains approximately $1 while a depegging collateral falls.  At
    // liquidation: debt / (collateral * remaining_price) = max_ltv.
    let liquidation_buffer = if invalid || ltv >= market.max_ltv {
        Decimal::ZERO
    } else {
        (Decimal::ONE - (ltv / market.max_ltv)) * dec!(100)
    };

    let supply_income_apr_usd = collateral_usd * market.supply_apy_pct / dec!(100);
    let borrow_cost_apr_usd = debt_usd * market.borrow_apy_pct / dec!(100);
    let gross_net_apr_pct = if cfg.equity_usd > Decimal::ZERO {
        (supply_income_apr_usd - borrow_cost_apr_usd) / cfg.equity_usd * dec!(100)
    } else {
        Decimal::ZERO
    };
    let one_time_cost_apr_pct = market.roundtrip_cost_bps_of_equity / dec!(100)
        * (dec!(365) / cfg.assumed_hold_days.max(Decimal::ONE));
    let net_apr_pct = gross_net_apr_pct - one_time_cost_apr_pct;

    let reject_reason = if invalid {
        Some("invalid equity, multiplier, max LTV, or hold duration".to_string())
    } else if market
        .collateral_asset
        .eq_ignore_ascii_case(&market.debt_asset)
    {
        Some("collateral and debt assets must differ; no loopable conversion".to_string())
    } else if market.borrow_apy_pct > cfg.max_borrow_apy_pct {
        Some(format!(
            "borrow APY {:.2}% exceeds ceiling {:.2}%",
            market.borrow_apy_pct, cfg.max_borrow_apy_pct
        ))
    } else if ltv >= market.max_ltv {
        Some(format!(
            "target LTV {:.2}% reaches/exceeds protocol max {:.2}%",
            ltv * dec!(100),
            market.max_ltv * dec!(100)
        ))
    } else if liquidation_buffer < cfg.min_liquidation_buffer_pct {
        Some(format!(
            "liquidation buffer {:.2}% below floor {:.2}%",
            liquidation_buffer, cfg.min_liquidation_buffer_pct
        ))
    } else if net_apr_pct < cfg.min_net_apr_pct {
        Some(format!(
            "net {:.2}% APR below floor {:.2}% after costs",
            net_apr_pct, cfg.min_net_apr_pct
        ))
    } else {
        None
    };

    LendingLoopOpportunity {
        protocol: market.protocol.clone(),
        chain: market.chain.clone(),
        collateral_asset: market.collateral_asset.clone(),
        debt_asset: market.debt_asset.clone(),
        equity_usd: cfg.equity_usd,
        collateral_usd,
        debt_usd,
        multiplier,
        ltv_pct: ltv * dec!(100),
        supply_income_apr_usd,
        borrow_cost_apr_usd,
        gross_net_apr_pct,
        one_time_cost_apr_pct,
        net_apr_pct,
        liquidation_buffer_pct: liquidation_buffer,
        recommended: reject_reason.is_none(),
        reject_reason,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn market() -> LendingMarketSnapshot {
        LendingMarketSnapshot {
            protocol: "Jupiter Lend".into(),
            chain: "Solana".into(),
            collateral_asset: "syrupUSDC".into(),
            debt_asset: "USDC".into(),
            supply_apy_pct: dec!(6),
            borrow_apy_pct: dec!(4),
            max_ltv: dec!(0.89),
            roundtrip_cost_bps_of_equity: dec!(0),
        }
    }

    #[test]
    fn six_point_two_x_loop_uses_leveraged_cash_flows() {
        let mut cfg = LendingLoopConfig {
            target_multiplier: dec!(6.2),
            ..Default::default()
        };
        cfg.min_liquidation_buffer_pct = dec!(5);
        let opportunity = score_lending_loop(&market(), &cfg);
        assert_eq!(opportunity.collateral_usd, dec!(6200));
        assert_eq!(opportunity.debt_usd, dec!(5200));
        assert_eq!(opportunity.ltv_pct.round_dp(2), dec!(83.87));
        assert_eq!(opportunity.net_apr_pct.round_dp(2), dec!(16.40));
        assert!(opportunity.liquidation_buffer_pct > dec!(5));
        assert!(opportunity.recommended, "{:?}", opportunity.reject_reason);
    }

    #[test]
    fn rejects_loop_without_depeg_room() {
        let cfg = LendingLoopConfig {
            target_multiplier: dec!(8),
            ..Default::default()
        };
        let opportunity = score_lending_loop(&market(), &cfg);
        assert!(!opportunity.recommended);
        assert!(
            opportunity
                .reject_reason
                .unwrap()
                .contains("liquidation buffer")
        );
    }

    #[test]
    fn fees_are_annualized_over_the_actual_hold() {
        let mut m = market();
        m.roundtrip_cost_bps_of_equity = dec!(50);
        let cfg = LendingLoopConfig {
            assumed_hold_days: dec!(30),
            ..Default::default()
        };
        let opportunity = score_lending_loop(&m, &cfg);
        assert_eq!(opportunity.one_time_cost_apr_pct.round_dp(2), dec!(6.08));
        assert_eq!(opportunity.net_apr_pct.round_dp(2), dec!(9.92));
    }
}
