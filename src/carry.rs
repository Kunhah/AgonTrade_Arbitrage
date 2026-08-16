//! Spot-perp cash-and-carry: model, scoring, and signal detection.
//!
//! The trade: hold **long spot + short perp** of equal notional. Net price
//! exposure ≈ 0 (delta-neutral), so you don't care which way the asset moves —
//! you collect the perpetual **funding** payment each interval for as long as
//! funding stays positive (longs pay shorts). Profit = funding accrued − the
//! round-trip taker fees on both legs − any adverse entry basis. Unlike
//! cross-venue taker arb this is *not* a latency race: funding settles on a
//! fixed schedule and the position is held for hours-to-days, so a 50 ms round
//! trip is irrelevant. That's why it's the durable edge for a non-colocated
//! player.
//!
//! This module is the **scoring + signal** layer only. It reads the live
//! [`crate::funding::FundingCache`] plus spot quotes and produces scored
//! [`CarryOpportunity`] signals; it opens no positions. The position manager
//! (lifecycle stage) consumes these signals to actually trade and hold.
//!
//! Direction supported: **positive funding only** (long spot / short perp).
//! Negative funding would require shorting spot — which needs margin/borrow a
//! retail spot account usually lacks — so it's scored and rejected, not traded.

use crate::domain::{ExchangeId, FundingRate, Symbol};
use crate::funding::FundingCache;
use crate::venue::Venue;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use std::sync::Arc;
use std::time::Duration;
use tokio::time::{MissedTickBehavior, interval};
use tracing::{debug, info};

/// Tunables for the carry scorer. Defaults are conservative; a profile or env
/// can override before the position manager goes live.
#[derive(Debug, Clone)]
pub struct CarryConfig {
    /// Minimum *net* annualized return (percent) a carry must clear after
    /// fees and adverse basis to be recommended. e.g. `5.0` = 5% APR.
    pub min_net_apr_pct: Decimal,
    /// Hold horizon (days) used to amortize the one-time entry+exit costs
    /// into an APR. Shorter holds need fatter funding to clear the bar.
    ///
    /// NOTE — this makes the recommend gate *optimistic*: it assumes the carry
    /// is held the full `assumed_hold_days` and collects funding the whole time.
    /// If funding flips and the position exits early (see
    /// `CarryManagerConfig::exit_funding_apr_pct`), the fees were still paid but
    /// less funding was collected, so realized net APR is below what was scored.
    /// Keep this conservatively SHORT (the default 7d, not 30d) so the bar a
    /// signal must clear stays honest about early-exit risk.
    pub assumed_hold_days: Decimal,
    /// Reject if |basis| (perp vs spot, bps) exceeds this — a large gap means
    /// dislocation / illiquidity, not a clean carry.
    pub max_abs_basis_bps: Decimal,
    /// Target leverage on the short-perp leg (used by margin/risk stage).
    pub target_leverage: u32,
    /// Notional (USD) per carry position. Used as the per-leg size when
    /// `total_budget_usd` is `None`; otherwise it acts as a per-position cap on
    /// the budget-split size (see [`select_carry_portfolio`]).
    pub per_position_notional_usd: Decimal,
    /// Cap on simultaneously-open carry positions.
    pub max_concurrent_positions: usize,

    // --- Portfolio-allocator controls (fused from EpochalQuant_Bot's
    // `funding_yield` cash-and-carry). These let the carry book behave like a
    // funding-yield portfolio: gate on raw funding, hold only the top funders,
    // and split a fixed budget across them — on top of the lifecycle/scoring
    // engine the rest of this module provides.
    /// Raw per-period funding floor (decimal, e.g. `0.0001` = 1 bp/settlement).
    /// A symbol is only ever held while its *current* funding clears this — the
    /// single most important coin-selection control: roughly half of liquid alts
    /// have had negative average funding, so this keeps the book out of regimes
    /// where carry bleeds. Applied *before* the fee-aware net-APR floor.
    /// `None` → only the net-APR floor gates (legacy behaviour).
    pub min_funding_rate: Option<Decimal>,
    /// Cap on how many symbols to hold at once, ranked by funding APR (hold the
    /// top funders). `None` → no extra cap beyond `max_concurrent_positions`.
    pub max_symbols: Option<usize>,
    /// Total quote budget (USD) to deploy as spot notional across the selected
    /// carries. When set, each selected leg gets an equal share
    /// (`budget / count`, capped at `per_position_notional_usd`); when `None`
    /// each leg uses a fixed `per_position_notional_usd` (legacy behaviour).
    pub total_budget_usd: Option<Decimal>,
}

impl Default for CarryConfig {
    fn default() -> Self {
        Self {
            min_net_apr_pct: dec!(5),
            assumed_hold_days: dec!(7),
            max_abs_basis_bps: dec!(50),
            target_leverage: 2,
            per_position_notional_usd: dec!(100),
            max_concurrent_positions: 3,
            min_funding_rate: None,
            max_symbols: None,
            total_budget_usd: None,
        }
    }
}

/// A scored cash-and-carry signal for one perp symbol on one venue, paired
/// with the spot venue that would hold the long leg. All the economics are
/// surfaced (gross funding, fee drag, basis, net) so the operator and the
/// position manager can see exactly why it does or doesn't clear.
#[derive(Debug, Clone)]
pub struct CarryOpportunity {
    pub symbol: Symbol,
    /// Venue for the long *spot* leg. `None` when no configured venue quotes
    /// this symbol on spot — the signal exists but isn't executable yet.
    pub spot_venue: Option<ExchangeId>,
    /// Venue for the short *perp* leg (the funding source).
    pub perp_venue: ExchangeId,
    pub funding_rate: Decimal,
    pub interval_hours: u32,
    pub funding_apr_pct: Decimal,
    pub basis_bps: Decimal,
    /// Total taker fee drag to open *and* close both legs, in bps.
    pub roundtrip_fee_bps: Decimal,
    /// Annualized cost (percent) = (fees + adverse basis) amortized over the
    /// assumed hold.
    pub cost_apr_pct: Decimal,
    /// Gross funding APR minus the cost APR.
    pub net_apr_pct: Decimal,
    pub notional_usd: Decimal,
    pub recommended: bool,
    /// Why it isn't recommended (None when it is).
    pub reject_reason: Option<String>,
}

/// Score a single funding reading into a carry opportunity. `spot_taker_bps`
/// is the long-leg venue's taker fee (0 if no spot venue found — the fee drag
/// then only counts the perp leg, and the signal is marked non-executable).
pub fn score_carry(
    funding: &FundingRate,
    spot_venue: Option<ExchangeId>,
    spot_taker_bps: Decimal,
    perp_taker_bps: Decimal,
    cfg: &CarryConfig,
    notional_usd: Decimal,
) -> CarryOpportunity {
    let funding_apr_pct = funding.apr_pct();
    let basis_bps = funding.basis_bps();

    // Open + close, both legs → 2 × (spot + perp) taker fills.
    let roundtrip_fee_bps = Decimal::from(2u32) * (spot_taker_bps + perp_taker_bps);
    // Long spot / short perp wants the perp ABOVE spot at entry (sell high).
    // Only count basis that hurts that (perp below spot ⇒ negative basis).
    let adverse_basis_bps = if basis_bps < Decimal::ZERO {
        -basis_bps
    } else {
        Decimal::ZERO
    };
    let one_time_cost_bps = roundtrip_fee_bps + adverse_basis_bps;
    // bps → percent (÷100), then annualize over the hold (× 365/hold_days).
    let hold_days = if cfg.assumed_hold_days > Decimal::ZERO {
        cfg.assumed_hold_days
    } else {
        dec!(1)
    };
    let cost_apr_pct =
        (one_time_cost_bps / Decimal::from(100u32)) * (Decimal::from(365u32) / hold_days);
    let net_apr_pct = funding_apr_pct - cost_apr_pct;

    // Gate, with the first failing reason reported.
    let reject_reason = if funding.rate <= Decimal::ZERO {
        Some("non-positive funding (would require shorting spot — unsupported)".to_string())
    } else if cfg
        .min_funding_rate
        .is_some_and(|floor| funding.rate < floor)
    {
        Some(format!(
            "funding {:.5} below min-funding floor {:.5} (coin-selection gate)",
            funding.rate,
            cfg.min_funding_rate.unwrap_or(Decimal::ZERO)
        ))
    } else if spot_venue.is_none() {
        Some("no spot venue quotes this symbol (not executable)".to_string())
    } else if basis_bps.abs() > cfg.max_abs_basis_bps {
        Some(format!(
            "basis {:.1} bps exceeds max {:.1} (dislocation/illiquidity)",
            basis_bps, cfg.max_abs_basis_bps
        ))
    } else if net_apr_pct < cfg.min_net_apr_pct {
        Some(format!(
            "net {:.2}% APR below floor {:.2}%",
            net_apr_pct, cfg.min_net_apr_pct
        ))
    } else {
        None
    };

    CarryOpportunity {
        symbol: funding.symbol.clone(),
        spot_venue,
        perp_venue: funding.exchange.clone(),
        funding_rate: funding.rate,
        interval_hours: funding.interval_hours,
        funding_apr_pct,
        basis_bps,
        roundtrip_fee_bps,
        cost_apr_pct,
        net_apr_pct,
        notional_usd,
        recommended: reject_reason.is_none(),
        reject_reason,
    }
}

/// Look up a venue's taker fee (bps) by id; 0 if not found.
fn taker_bps_of(venues: &[Arc<dyn Venue>], id: &ExchangeId) -> Decimal {
    venues
        .iter()
        .find(|v| v.id() == id)
        .map(|v| v.fees().taker_bps)
        .unwrap_or(Decimal::ZERO)
}

/// Find a venue (other than `perp_venue`) that has a live spot quote for
/// `symbol`, returning its id and taker fee. Picks the lowest-ask venue so the
/// long-spot leg buys as cheaply as possible. `None` if nothing quotes it.
fn pick_spot_venue(
    venues: &[Arc<dyn Venue>],
    symbol: &Symbol,
    perp_venue: &ExchangeId,
) -> Option<(ExchangeId, Decimal)> {
    venues
        .iter()
        .filter(|v| v.id() != perp_venue)
        .filter_map(|v| v.latest_quote(symbol).map(|q| (v, q.best_ask)))
        .filter(|(_, ask)| *ask > Decimal::ZERO)
        .min_by(|a, b| a.1.cmp(&b.1))
        .map(|(v, _)| (v.id().clone(), v.fees().taker_bps))
}

/// Score every cached funding reading into carry opportunities against the
/// configured spot venues. Returns all of them (recommended or not) so callers
/// can report rejections too.
pub fn detect_carries(
    venues: &[Arc<dyn Venue>],
    funding: &FundingCache,
    cfg: &CarryConfig,
) -> Vec<CarryOpportunity> {
    funding
        .snapshot()
        .into_iter()
        .map(|reading| {
            let perp_taker_bps = taker_bps_of(venues, &reading.exchange);
            let (spot_venue, spot_taker_bps) =
                match pick_spot_venue(venues, &reading.symbol, &reading.exchange) {
                    Some((id, fee)) => (Some(id), fee),
                    None => (None, Decimal::ZERO),
                };
            score_carry(
                &reading,
                spot_venue,
                spot_taker_bps,
                perp_taker_bps,
                cfg,
                cfg.per_position_notional_usd,
            )
        })
        .collect()
}

/// Portfolio-allocator selection over the scored carries (fused from
/// EpochalQuant_Bot's `funding_yield`). Given every scored opportunity, keep
/// only the recommended ones, rank them by funding APR (hold the top funders),
/// take the top `max_symbols`, and — when `total_budget_usd` is set — rewrite
/// each leg's notional to an equal share of the budget (capped at
/// `per_position_notional_usd`). The returned opportunities are ready to hand to
/// the position manager, which still applies its per-open risk gate.
///
/// This is what turns the per-signal carry engine into a funding-yield book:
/// instead of opening a fixed-size position for every signal in arbitrary order,
/// it concentrates a capital budget on the highest-funding symbols.
pub fn select_carry_portfolio(
    venues: &[Arc<dyn Venue>],
    funding: &FundingCache,
    cfg: &CarryConfig,
) -> Vec<CarryOpportunity> {
    let mut recommended: Vec<CarryOpportunity> = detect_carries(venues, funding, cfg)
        .into_iter()
        .filter(|c| c.recommended)
        .collect();

    // Rank by funding APR, highest first — concentrate on the best funders.
    recommended.sort_by(|a, b| b.funding_apr_pct.cmp(&a.funding_apr_pct));

    // Cap the held set at the smaller of `max_symbols` and the concurrency cap.
    let mut limit = cfg.max_concurrent_positions;
    if let Some(max) = cfg.max_symbols {
        limit = limit.min(max);
    }
    recommended.truncate(limit);

    // Budget split: each selected leg gets an equal share of the total budget,
    // never exceeding the per-position cap. With no budget, keep the per-signal
    // notional already on each opportunity (legacy behaviour).
    if let Some(budget) = cfg.total_budget_usd {
        let count = recommended.len();
        if count > 0 && budget > Decimal::ZERO {
            let per = (budget / Decimal::from(count as u64)).min(cfg.per_position_notional_usd);
            for opp in &mut recommended {
                opp.notional_usd = per;
            }
        }
    }

    recommended
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Instant;

    fn funding(rate: Decimal, interval_hours: u32, mark: Decimal, index: Decimal) -> FundingRate {
        FundingRate {
            exchange: ExchangeId::new("binance_futures"),
            symbol: Symbol::new("BTC/USDT"),
            rate,
            interval_hours,
            mark_price: mark,
            index_price: index,
            next_funding_time_ms: 0,
            observed_at: Instant::now(),
        }
    }

    #[test]
    fn positive_funding_above_floor_is_recommended() {
        // 3 bps / 8h → 32.835% gross APR. Fees 2×(10+5)=30 bps over a 7-day
        // hold ≈ 15.64% cost APR. Net ≈ 17.19% > 5% floor.
        let f = funding(dec!(0.0003), 8, dec!(100.1), dec!(100));
        let cfg = CarryConfig::default();
        let c = score_carry(
            &f,
            Some(ExchangeId::new("binance")),
            dec!(10),
            dec!(5),
            &cfg,
            dec!(100),
        );
        assert_eq!(c.basis_bps.round_dp(1), dec!(10.0));
        assert_eq!(c.roundtrip_fee_bps, dec!(30));
        assert!(c.recommended, "reason: {:?}", c.reject_reason);
        assert!(c.net_apr_pct > cfg.min_net_apr_pct);
    }

    #[test]
    fn negative_funding_is_rejected() {
        let f = funding(dec!(-0.0001), 8, dec!(100), dec!(100));
        let c = score_carry(
            &f,
            Some(ExchangeId::new("binance")),
            dec!(10),
            dec!(5),
            &CarryConfig::default(),
            dec!(100),
        );
        assert!(!c.recommended);
        assert!(c.reject_reason.unwrap().contains("non-positive funding"));
    }

    #[test]
    fn funding_below_min_floor_is_rejected() {
        // Funding is positive and would clear the net-APR floor, but it's under
        // the raw min-funding coin-selection gate → rejected before scoring.
        let f = funding(dec!(0.0003), 8, dec!(100.1), dec!(100));
        let cfg = CarryConfig {
            min_funding_rate: Some(dec!(0.0005)),
            ..CarryConfig::default()
        };
        let c = score_carry(
            &f,
            Some(ExchangeId::new("binance")),
            dec!(10),
            dec!(5),
            &cfg,
            dec!(100),
        );
        assert!(!c.recommended);
        assert!(c.reject_reason.unwrap().contains("min-funding floor"));
    }

    #[test]
    fn thin_funding_below_floor_is_rejected() {
        // 0.2 bps / 8h → ~2.19% gross APR, below the 5% floor after fees.
        let f = funding(dec!(0.00002), 8, dec!(100), dec!(100));
        let c = score_carry(
            &f,
            Some(ExchangeId::new("binance")),
            dec!(10),
            dec!(5),
            &CarryConfig::default(),
            dec!(100),
        );
        assert!(!c.recommended);
        assert!(c.reject_reason.unwrap().contains("below floor"));
    }
}

/// Default cadence for logging carry signals.
pub const DEFAULT_CARRY_SCAN_EVERY: Duration = Duration::from_secs(120);

/// Spawn a task that periodically scores and logs carry signals. Pure
/// observability for now (the lifecycle stage turns recommendations into
/// positions); lets the operator watch whether real carry edge exists before
/// any capital is committed.
pub fn spawn_carry_detector(
    venues: Vec<Arc<dyn Venue>>,
    funding: FundingCache,
    cfg: CarryConfig,
    every: Duration,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let mut ticker = interval(every);
        ticker.set_missed_tick_behavior(MissedTickBehavior::Skip);
        ticker.tick().await; // skip the immediate t=0 tick
        loop {
            ticker.tick().await;
            let carries = detect_carries(&venues, &funding, &cfg);
            if carries.is_empty() {
                continue; // no perp venues / no funding data yet
            }
            let recommended: Vec<&CarryOpportunity> =
                carries.iter().filter(|c| c.recommended).collect();
            for c in &recommended {
                info!(
                    target: "carry_signal",
                    symbol = %c.symbol,
                    spot = %c.spot_venue.as_ref().map(|v| v.0.as_str()).unwrap_or("—"),
                    perp = %c.perp_venue,
                    funding_apr_pct = %c.funding_apr_pct.round_dp(2),
                    net_apr_pct = %c.net_apr_pct.round_dp(2),
                    basis_bps = %c.basis_bps.round_dp(1),
                    "CARRY recommended: long spot / short perp clears the net-APR floor"
                );
            }
            for c in carries.iter().filter(|c| !c.recommended) {
                debug!(
                    target: "carry_signal",
                    symbol = %c.symbol,
                    perp = %c.perp_venue,
                    net_apr_pct = %c.net_apr_pct.round_dp(2),
                    reason = %c.reject_reason.as_deref().unwrap_or(""),
                    "carry rejected"
                );
            }
            info!(
                target: "carry_signal",
                scanned = carries.len(),
                recommended = recommended.len(),
                "carry scan complete"
            );
        }
    })
}
