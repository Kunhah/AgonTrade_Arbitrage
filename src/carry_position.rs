//! Cash-and-carry position lifecycle + margin/leverage risk.
//!
//! A carry position is **long spot + short perp**, held for hours-to-days to
//! collect funding. Unlike the fire-and-forget instant-arb path, it has a real
//! lifecycle: *open* (subject to margin/leverage/collateral caps) → *monitor*
//! (accrue funding each interval, watch funding/basis/margin) → *exit* (when
//! funding turns unfavorable, the net APR decays below the exit floor, basis
//! blows out, or the max hold elapses).
//!
//! This module owns that lifecycle and the risk gate. Position *prices* and
//! funding come from live data passed in, so the same code runs in paper mode
//! (the manager records and tracks simulated positions — no real orders) and,
//! once the live-execution seam in [`CarryManager::open`] is wired, in live
//! mode. The accrual and exit math is unit-tested because it decides real P&L.

use crate::carry::{CarryConfig, CarryOpportunity};
use crate::domain::{ExchangeId, Symbol};
use crate::domain::{OrderRequest as VenueOrderRequest, Side};
use crate::funding::FundingCache;
use crate::venue::Venue;
use anyhow::{Result, anyhow};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use std::sync::Arc;
use std::time::Duration;
use tokio::time::{MissedTickBehavior, interval};
use tracing::{info, warn};

/// Margin / collateral guardrails for the short-perp leg. Conservative
/// defaults: a carry that needs more than 3× leverage or would push total
/// open notional past the cap is refused.
#[derive(Debug, Clone)]
pub struct MarginLimits {
    /// Hard ceiling on the short-perp leg's leverage. A delta-neutral carry
    /// should run *low* leverage — the spot leg offsets P&L, but margin is
    /// per-venue, so the perp can still be liquidated on an up-move if it's
    /// thinly collateralized.
    pub max_leverage: u32,
    /// Minimum maintenance-margin buffer (percent of notional) to keep on the
    /// perp venue beyond the exchange's maintenance requirement. Liquidation
    /// safety cushion.
    pub min_margin_buffer_pct: Decimal,
    /// Cap on total open carry notional (USD) across all positions — the
    /// collateral budget. Refuse opens that would exceed it.
    pub max_total_notional_usd: Decimal,
}

impl Default for MarginLimits {
    fn default() -> Self {
        Self {
            max_leverage: 3,
            min_margin_buffer_pct: dec!(40),
            max_total_notional_usd: dec!(1000),
        }
    }
}

/// Manager-level tunables: the carry scorer config plus exit thresholds and
/// margin limits.
#[derive(Debug, Clone)]
pub struct CarryManagerConfig {
    pub carry: CarryConfig,
    /// Close a held position once its *current* gross funding APR decays below
    /// this. Compared against `FundingRate::apr_pct()` (gross funding), not the
    /// fee-netted entry APR — entry gates on net, exit on gross, which is the
    /// intended hysteresis (open high net, exit on low raw funding). Set below
    /// `carry.min_net_apr_pct` so a position isn't churned on small wiggles.
    pub exit_funding_apr_pct: Decimal,
    /// Force-close after this many days regardless of funding.
    pub max_hold_days: Decimal,
    /// Slippage cushion (bps) added to each leg's IOC limit so it crosses and
    /// fills on entry/exit. Carry isn't latency-sensitive, but the legs still
    /// need to fill, so this is generous.
    pub entry_slippage_bps: Decimal,
    pub margin: MarginLimits,
}

impl Default for CarryManagerConfig {
    fn default() -> Self {
        Self {
            carry: CarryConfig::default(),
            exit_funding_apr_pct: dec!(2),
            max_hold_days: dec!(30),
            entry_slippage_bps: dec!(10),
            margin: MarginLimits::default(),
        }
    }
}

impl CarryManagerConfig {
    /// Start from the conservative defaults and apply any `ARB_CARRY_*` env
    /// overrides. This is how the fused funding-yield allocator controls
    /// (min-funding gate, top-funder cap, budget split) reach the running
    /// manager without a profile-schema change.
    pub fn from_env() -> Self {
        fn dec_env(key: &str) -> Option<Decimal> {
            std::env::var(key).ok().and_then(|v| v.trim().parse().ok())
        }
        fn u32_env(key: &str) -> Option<u32> {
            std::env::var(key).ok().and_then(|v| v.trim().parse().ok())
        }
        fn usize_env(key: &str) -> Option<usize> {
            std::env::var(key).ok().and_then(|v| v.trim().parse().ok())
        }

        let mut cfg = Self::default();
        if let Some(v) = dec_env("ARB_CARRY_MIN_NET_APR_PCT") {
            cfg.carry.min_net_apr_pct = v;
        }
        if let Some(v) = u32_env("ARB_CARRY_TARGET_LEVERAGE") {
            cfg.carry.target_leverage = v;
        }
        if let Some(v) = dec_env("ARB_CARRY_PER_POSITION_USD") {
            cfg.carry.per_position_notional_usd = v;
        }
        if let Some(v) = usize_env("ARB_CARRY_MAX_POSITIONS") {
            cfg.carry.max_concurrent_positions = v;
        }
        // Fused funding-yield allocator controls.
        cfg.carry.min_funding_rate = dec_env("ARB_CARRY_MIN_FUNDING_RATE");
        cfg.carry.max_symbols = usize_env("ARB_CARRY_MAX_SYMBOLS");
        cfg.carry.total_budget_usd = dec_env("ARB_CARRY_TOTAL_BUDGET_USD");
        // Lifecycle/exit tuning. `ARB_CARRY_EXIT_FUNDING_APR_PCT` is the
        // accurate name (it gates on gross funding APR); the old
        // `ARB_CARRY_EXIT_NET_APR_PCT` is still honored as a fallback.
        if let Some(v) = dec_env("ARB_CARRY_EXIT_FUNDING_APR_PCT")
            .or_else(|| dec_env("ARB_CARRY_EXIT_NET_APR_PCT"))
        {
            cfg.exit_funding_apr_pct = v;
        }
        if let Some(v) = dec_env("ARB_CARRY_MAX_HOLD_DAYS") {
            cfg.max_hold_days = v;
        }
        if let Some(v) = u32_env("ARB_CARRY_MAX_LEVERAGE") {
            cfg.margin.max_leverage = v;
        }
        if let Some(v) = dec_env("ARB_CARRY_MAX_TOTAL_NOTIONAL_USD") {
            cfg.margin.max_total_notional_usd = v;
        }
        cfg
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CarryPositionStatus {
    Open,
    /// Exit was triggered and we are unwinding both legs, but they are NOT yet
    /// confirmed flat. The position still carries live exposure and must keep
    /// being retried — it is only `Closed` once both legs are confirmed unwound.
    /// This prevents a failed/partial close from being silently abandoned as a
    /// naked perp (or naked spot).
    Unwinding,
    Closed,
}

impl CarryPositionStatus {
    /// The `carry_positions.status` value for this state.
    pub fn as_db_str(self) -> &'static str {
        match self {
            Self::Open => "open",
            Self::Unwinding => "unwinding",
            Self::Closed => "closed",
        }
    }
}

/// A live (or simulated) cash-and-carry position.
#[derive(Debug, Clone)]
pub struct CarryPosition {
    pub id: u64,
    /// Server-assigned `carry_id` from the `carry_positions` table once
    /// persisted; `None` for in-memory-only (no DB / paper without sink).
    pub db_id: Option<i64>,
    pub symbol: Symbol,
    pub spot_venue: ExchangeId,
    pub perp_venue: ExchangeId,
    pub notional_usd: Decimal,
    /// Base-asset quantity on each leg (equal and opposite → delta-neutral).
    pub quantity: Decimal,
    pub spot_entry_price: Decimal,
    pub perp_entry_price: Decimal,
    pub leverage: u32,
    pub entry_funding_apr_pct: Decimal,
    /// Cumulative funding collected (USD) since open.
    pub accrued_funding_usd: Decimal,
    pub opened_at_ms: i64,
    pub last_accrual_ms: i64,
    pub status: CarryPositionStatus,
    pub close_reason: Option<String>,
    pub closed_at_ms: Option<i64>,
    /// Base quantity still held on the spot leg (long). Equals `quantity`
    /// while Open; decremented by confirmed sell fills while Unwinding.
    pub spot_remaining: Decimal,
    /// Base quantity of the perp short still open. Equals `quantity` while
    /// Open; decremented by confirmed buy-to-close fills while Unwinding.
    pub perp_remaining: Decimal,
}

impl CarryPosition {
    pub fn age_days(&self, now_ms: i64) -> Decimal {
        let ms = (now_ms - self.opened_at_ms).max(0);
        Decimal::from(ms) / dec!(86_400_000)
    }

    /// True once neither leg holds any residual quantity.
    pub fn is_flat(&self) -> bool {
        self.spot_remaining <= Decimal::ZERO && self.perp_remaining <= Decimal::ZERO
    }
}

/// Outcome of an attempted open — either the new position id or why it was
/// refused by the risk gate.
#[derive(Debug, Clone)]
pub enum OpenOutcome {
    Opened(u64),
    Refused(String),
}

/// In-memory carry position book + lifecycle engine. Persistence (the
/// `carry_positions` table) layers on top via [`PgClient`] — see the
/// `persist_*` seam in the manager task.
#[derive(Debug)]
pub struct CarryManager {
    cfg: CarryManagerConfig,
    positions: Vec<CarryPosition>,
    next_id: u64,
}

impl CarryManager {
    pub fn new(cfg: CarryManagerConfig) -> Self {
        Self {
            cfg,
            positions: Vec::new(),
            next_id: 1,
        }
    }

    pub fn config(&self) -> &CarryManagerConfig {
        &self.cfg
    }

    pub fn open_positions(&self) -> impl Iterator<Item = &CarryPosition> {
        self.positions
            .iter()
            .filter(|p| p.status == CarryPositionStatus::Open)
    }

    /// Positions that still carry exposure: Open plus Unwinding (an unwind in
    /// progress may hold residual legs). The risk gate counts both, so a stuck
    /// unwind can't free up collateral/concurrency headroom for a new open.
    fn live_positions(&self) -> impl Iterator<Item = &CarryPosition> {
        self.positions
            .iter()
            .filter(|p| p.status != CarryPositionStatus::Closed)
    }

    fn open_count(&self) -> usize {
        self.live_positions().count()
    }

    fn open_notional_total(&self) -> Decimal {
        self.live_positions().map(|p| p.notional_usd).sum()
    }

    /// Whether a position with `symbol`+`perp_venue` is already held (open or
    /// still unwinding) — we don't stack identical carries.
    fn already_holding(&self, symbol: &Symbol, perp_venue: &ExchangeId) -> bool {
        self.live_positions()
            .any(|p| &p.symbol == symbol && &p.perp_venue == perp_venue)
    }

    /// The risk gate. Returns `Some(reason)` if opening this carry would breach
    /// a margin/leverage/collateral/concurrency limit. Public so the executor
    /// can check it *before* placing any orders.
    pub fn risk_refusal(&self, opp: &CarryOpportunity) -> Option<String> {
        let leverage = self.cfg.carry.target_leverage;
        if leverage == 0 {
            return Some("target leverage is 0".to_string());
        }
        if leverage > self.cfg.margin.max_leverage {
            return Some(format!(
                "leverage {} exceeds max {}",
                leverage, self.cfg.margin.max_leverage
            ));
        }
        if self.open_count() >= self.cfg.carry.max_concurrent_positions {
            return Some(format!(
                "at max concurrent positions ({})",
                self.cfg.carry.max_concurrent_positions
            ));
        }
        if self.open_notional_total() + opp.notional_usd > self.cfg.margin.max_total_notional_usd {
            return Some(format!(
                "total notional {} + {} would exceed collateral cap {}",
                self.open_notional_total(),
                opp.notional_usd,
                self.cfg.margin.max_total_notional_usd
            ));
        }
        if let Some(spot) = &opp.spot_venue {
            if spot == &opp.perp_venue {
                return Some("spot and perp legs on the same venue".to_string());
            }
        } else {
            return Some("no spot venue for the long leg".to_string());
        }
        if self.already_holding(&opp.symbol, &opp.perp_venue) {
            return Some("already holding this symbol/perp carry".to_string());
        }
        None
    }

    /// Attempt to open a carry from a recommended opportunity at the given live
    /// prices. Applies the risk gate first.
    ///
    /// LIVE-EXECUTION SEAM: in paper/observe mode this just books the position
    /// (no orders). To go live, place the spot buy + leveraged perp short here
    /// (set margin mode + leverage on the perp venue, IOC both legs) and only
    /// book the position if *both* legs fill; abort/unwind otherwise.
    pub fn open(
        &mut self,
        opp: &CarryOpportunity,
        spot_price: Decimal,
        perp_price: Decimal,
        now_ms: i64,
    ) -> OpenOutcome {
        if !opp.recommended {
            return OpenOutcome::Refused(
                opp.reject_reason
                    .clone()
                    .unwrap_or_else(|| "not recommended".to_string()),
            );
        }
        if let Some(reason) = self.risk_refusal(opp) {
            return OpenOutcome::Refused(reason);
        }
        if opp.spot_venue.is_none() {
            return OpenOutcome::Refused("no spot venue".to_string());
        }
        if spot_price <= Decimal::ZERO {
            return OpenOutcome::Refused("invalid spot price".to_string());
        }
        let quantity = opp.notional_usd / spot_price;
        OpenOutcome::Opened(self.book(opp, spot_price, perp_price, quantity, now_ms))
    }

    /// Unconditionally record a position from already-determined fills (the
    /// executor calls this after both legs fill; `open` calls it after the risk
    /// gate). Returns the new local id.
    pub fn book(
        &mut self,
        opp: &CarryOpportunity,
        spot_price: Decimal,
        perp_price: Decimal,
        quantity: Decimal,
        now_ms: i64,
    ) -> u64 {
        let spot_venue = opp
            .spot_venue
            .clone()
            .unwrap_or_else(|| ExchangeId::new("<none>"));
        let id = self.next_id;
        self.next_id += 1;
        self.positions.push(CarryPosition {
            id,
            db_id: None,
            symbol: opp.symbol.clone(),
            spot_venue,
            perp_venue: opp.perp_venue.clone(),
            notional_usd: opp.notional_usd,
            quantity,
            spot_entry_price: spot_price,
            perp_entry_price: perp_price,
            leverage: self.cfg.carry.target_leverage,
            entry_funding_apr_pct: opp.funding_apr_pct,
            accrued_funding_usd: Decimal::ZERO,
            opened_at_ms: now_ms,
            last_accrual_ms: now_ms,
            status: CarryPositionStatus::Open,
            close_reason: None,
            closed_at_ms: None,
            spot_remaining: quantity,
            perp_remaining: quantity,
        });
        id
    }

    /// Mutable access to a position by local id (for the executor to stamp the
    /// DB id after persisting, and the persister to read closed positions).
    pub fn position_mut(&mut self, id: u64) -> Option<&mut CarryPosition> {
        self.positions.iter_mut().find(|p| p.id == id)
    }

    /// Seed a previously-persisted open position on restart so monitoring
    /// resumes. Bumps `next_id` past any restored local id.
    pub fn restore(&mut self, position: CarryPosition) {
        self.next_id = self.next_id.max(position.id + 1);
        self.positions.push(position);
    }

    /// Accrue funding income on every open position. Funding only changes hands
    /// at the venue's discrete settlement boundaries — NOT continuously — so we
    /// credit `notional × rate` once per settlement that actually fell inside
    /// `(last_accrual_ms, now_ms]`, using the current rate as the estimate for
    /// each. Crediting a continuous fraction (the old model) overstated P&L,
    /// since a position opened and closed between two settlements collects
    /// nothing in reality. `last_accrual_ms` always advances to `now_ms` so each
    /// settlement is counted exactly once across ticks (and across restarts).
    pub fn accrue(&mut self, funding: &FundingCache, now_ms: i64) {
        for pos in self
            .positions
            .iter_mut()
            .filter(|p| p.status == CarryPositionStatus::Open)
        {
            let Some(reading) = funding.get(&pos.perp_venue, &pos.symbol) else {
                continue;
            };
            let interval_ms = i64::from(reading.interval_hours).max(1) * 3_600_000;
            if now_ms <= pos.last_accrual_ms {
                continue;
            }
            // Anchor settlement times on the venue's reported next-funding clock
            // when available; otherwise fall back to the position's open time.
            let anchor = if reading.next_funding_time_ms > 0 {
                reading.next_funding_time_ms
            } else {
                pos.opened_at_ms
            };
            let settlements =
                settlements_in_window(pos.last_accrual_ms, now_ms, interval_ms, anchor);
            pos.last_accrual_ms = now_ms;
            if settlements == 0 {
                continue;
            }
            // Short perp collects funding when rate > 0 (longs pay shorts);
            // pays when rate < 0. Either way the sign of `rate` is correct.
            let income = pos.notional_usd * reading.rate * Decimal::from(settlements);
            pos.accrued_funding_usd += income;
        }
    }

    /// Evaluate exit conditions and close any position that trips one. Returns
    /// the ids closed this pass (for persistence / logging).
    pub fn evaluate_exits(&mut self, funding: &FundingCache, now_ms: i64) -> Vec<u64> {
        let exit_floor = self.cfg.exit_funding_apr_pct;
        let max_basis = self.cfg.carry.max_abs_basis_bps;
        let max_hold = self.cfg.max_hold_days;
        let mut closed = Vec::new();
        for pos in self
            .positions
            .iter_mut()
            .filter(|p| p.status == CarryPositionStatus::Open)
        {
            let reason = if pos.age_days(now_ms) >= max_hold {
                Some(format!("max hold {} days reached", max_hold))
            } else if let Some(reading) = funding.get(&pos.perp_venue, &pos.symbol) {
                if reading.rate <= Decimal::ZERO {
                    Some("funding turned non-positive".to_string())
                } else if reading.apr_pct() < exit_floor {
                    Some(format!(
                        "funding APR {:.2}% decayed below exit floor {:.2}%",
                        reading.apr_pct(),
                        exit_floor
                    ))
                } else if reading.basis_bps().abs() > max_basis {
                    Some(format!(
                        "basis {:.1} bps blew past max {:.1}",
                        reading.basis_bps(),
                        max_basis
                    ))
                } else {
                    None
                }
            } else {
                None
            };

            if let Some(reason) = reason {
                // Flag for unwind — do NOT mark Closed here. The manager loop
                // unwinds both legs (spot sell + perp buy-to-close) and only
                // transitions to Closed once they are confirmed flat. Marking
                // Closed before the unwind succeeded would strand a naked leg.
                pos.status = CarryPositionStatus::Unwinding;
                pos.close_reason = Some(reason);
                closed.push(pos.id);
            }
        }
        closed
    }

    /// Flag every open carry touched by an Agon risk-desk ruling of level 4+
    /// for unwind. Uses the same Open -> Unwinding transition as the other
    /// exits, so both legs are closed together and the position is only
    /// marked Closed once both are confirmed flat.
    pub fn flag_agon_exits(&mut self, holds: &[crate::agon_holds::AgonHold]) -> Vec<u64> {
        let mut flagged = Vec::new();
        for pos in self.positions.iter_mut().filter(|p| p.status == CarryPositionStatus::Open) {
            if let Some(h) = crate::agon_holds::strongest(
                holds,
                &pos.spot_venue.0,
                &pos.perp_venue.0,
                &pos.symbol.0,
                crate::agon_holds::REDUCE_POSITIONS,
            ) {
                pos.status = CarryPositionStatus::Unwinding;
                pos.close_reason = Some(format!("Agon risk desk: {}", h.title));
                flagged.push(pos.id);
            }
        }
        flagged
    }

    /// Ids of every position currently being unwound (newly flagged this tick
    /// plus any whose previous unwind attempt failed). The manager retries each
    /// of these until both legs are confirmed flat.
    pub fn unwinding_ids(&self) -> Vec<u64> {
        self.positions
            .iter()
            .filter(|p| p.status == CarryPositionStatus::Unwinding)
            .map(|p| p.id)
            .collect()
    }

    /// Apply confirmed unwind fills to an Unwinding position's residual legs.
    /// Transitions to Closed only when BOTH legs are confirmed flat; returns
    /// whether it closed. A zero/partial fill leaves it Unwinding with the
    /// exact residual so the next retry sends only what's left on each leg.
    pub fn apply_unwind_fills(
        &mut self,
        id: u64,
        spot_filled: Decimal,
        perp_filled: Decimal,
        now_ms: i64,
    ) -> bool {
        let Some(pos) = self.position_mut(id) else {
            return false;
        };
        if pos.status != CarryPositionStatus::Unwinding {
            return pos.status == CarryPositionStatus::Closed;
        }
        pos.spot_remaining =
            (pos.spot_remaining - spot_filled.max(Decimal::ZERO)).max(Decimal::ZERO);
        pos.perp_remaining =
            (pos.perp_remaining - perp_filled.max(Decimal::ZERO)).max(Decimal::ZERO);
        if pos.is_flat() {
            pos.status = CarryPositionStatus::Closed;
            pos.closed_at_ms = Some(now_ms);
            true
        } else {
            false
        }
    }

    /// Close a position that never placed real legs (observe-only mode), so
    /// there is nothing to unwind.
    pub fn close_without_legs(&mut self, id: u64, now_ms: i64) {
        if let Some(pos) = self.position_mut(id) {
            pos.spot_remaining = Decimal::ZERO;
            pos.perp_remaining = Decimal::ZERO;
            pos.status = CarryPositionStatus::Closed;
            pos.closed_at_ms = Some(now_ms);
        }
    }
}

/// Actual fills returned by opening both legs of a carry.
#[derive(Debug, Clone)]
pub struct CarryFills {
    /// Delta-neutral base quantity actually held on both legs (= the perp fill,
    /// after reconciling any spot/perp size mismatch).
    pub quantity: Decimal,
    pub spot_price: Decimal,
    pub perp_price: Decimal,
}

/// Apply a slippage cushion to a limit price: `up` for a buy (cross the ask),
/// down for a sell (cross the bid).
fn slip(price: Decimal, bps: Decimal, up: bool) -> Decimal {
    let factor = bps / dec!(10_000);
    if up {
        price * (Decimal::ONE + factor)
    } else {
        price * (Decimal::ONE - factor)
    }
}

/// Open both legs of a carry: long spot (buy) + short perp (sell), matched in
/// size. Sets perp leverage first (best-effort). If the perp leg can't be
/// established, the spot leg is unwound so we never carry naked directional
/// exposure. In paper mode the venues are [`crate::shadow::ShadowVenue`]s, so
/// these "orders" are simulated against the live book — safe and exercising the
/// same code path as live.
pub async fn open_carry_legs(
    spot: &Arc<dyn Venue>,
    perp: &Arc<dyn Venue>,
    symbol: &Symbol,
    quantity: Decimal,
    leverage: u32,
    slip_bps: Decimal,
) -> Result<CarryFills> {
    if let Err(error) = perp.set_leverage(symbol, leverage).await {
        warn!(perp = %perp.id(), ?error, "carry: set_leverage failed; continuing (size is set by quantity, not leverage)");
    }
    let spot_q = spot
        .latest_quote(symbol)
        .ok_or_else(|| anyhow!("carry: no spot quote for {symbol} on {}", spot.id()))?;
    let perp_q = perp
        .latest_quote(symbol)
        .ok_or_else(|| anyhow!("carry: no perp quote for {symbol} on {}", perp.id()))?;

    // Leg 1 — long spot.
    let spot_buy = spot
        .place_order(VenueOrderRequest {
            symbol: symbol.clone(),
            side: Side::Buy,
            quantity,
            limit_price: slip(spot_q.best_ask, slip_bps, true),
        })
        .await
        .map_err(|e| anyhow!("carry: spot buy on {} failed: {e}", spot.id()))?;
    let spot_filled = spot_buy.quantity;
    if spot_filled <= Decimal::ZERO {
        return Err(anyhow!("carry: spot buy filled zero"));
    }

    // Leg 2 — short perp, matched to the spot fill.
    let unwind_spot = |qty: Decimal| async move {
        let _ = spot
            .place_order(VenueOrderRequest {
                symbol: symbol.clone(),
                side: Side::Sell,
                quantity: qty,
                limit_price: slip(spot_q.best_bid, slip_bps, false),
            })
            .await;
    };
    match perp
        .place_order(VenueOrderRequest {
            symbol: symbol.clone(),
            side: Side::Sell,
            quantity: spot_filled,
            limit_price: slip(perp_q.best_bid, slip_bps, false),
        })
        .await
    {
        Ok(perp_sell) => {
            let perp_filled = perp_sell.quantity;
            if perp_filled <= Decimal::ZERO {
                unwind_spot(spot_filled).await;
                return Err(anyhow!("carry: perp short filled zero; unwound spot leg"));
            }
            // Reconcile a partial perp fill so we stay delta-neutral.
            if perp_filled < spot_filled {
                unwind_spot(spot_filled - perp_filled).await;
            }
            Ok(CarryFills {
                quantity: perp_filled,
                spot_price: spot_buy.executed_price,
                perp_price: perp_sell.executed_price,
            })
        }
        Err(error) => {
            unwind_spot(spot_filled).await;
            Err(anyhow!(
                "carry: perp short failed ({error}); unwound spot leg"
            ))
        }
    }
}

/// Per-leg outcome of one unwind attempt. `*_filled` is the base quantity the
/// venue actually confirmed (IOC fills can be zero or partial even when the
/// order call succeeds); `errors` lists legs that failed outright.
#[derive(Debug, Clone, Default)]
pub struct UnwindFills {
    pub spot_filled: Decimal,
    pub perp_filled: Decimal,
    pub errors: Vec<String>,
}

/// One unwind attempt: sell `spot_qty` of spot and buy-to-close `perp_qty` of
/// the perp short. A leg with nothing left is skipped — re-sending a perp buy
/// for a short that's already closed would open a naked LONG. Returns the
/// confirmed fills per leg (capped at the requested size); the caller only
/// treats the position as flat once both residuals reach zero.
pub async fn close_carry_legs(
    spot: &Arc<dyn Venue>,
    perp: &Arc<dyn Venue>,
    symbol: &Symbol,
    spot_qty: Decimal,
    perp_qty: Decimal,
    slip_bps: Decimal,
) -> UnwindFills {
    let mut out = UnwindFills::default();
    if spot_qty > Decimal::ZERO {
        match spot.latest_quote(symbol) {
            Some(q) => match spot
                .place_order(VenueOrderRequest {
                    symbol: symbol.clone(),
                    side: Side::Sell,
                    quantity: spot_qty,
                    limit_price: slip(q.best_bid, slip_bps, false),
                })
                .await
            {
                Ok(ack) => out.spot_filled = ack.quantity.clamp(Decimal::ZERO, spot_qty),
                Err(e) => out.errors.push(format!("spot sell: {e}")),
            },
            None => out.errors.push("no spot quote to close".to_string()),
        }
    }
    if perp_qty > Decimal::ZERO {
        match perp.latest_quote(symbol) {
            Some(q) => match perp
                .place_order(VenueOrderRequest {
                    symbol: symbol.clone(),
                    side: Side::Buy,
                    quantity: perp_qty,
                    limit_price: slip(q.best_ask, slip_bps, true),
                })
                .await
            {
                Ok(ack) => out.perp_filled = ack.quantity.clamp(Decimal::ZERO, perp_qty),
                Err(e) => out.errors.push(format!("perp buy-to-close: {e}")),
            },
            None => out.errors.push("no perp quote to close".to_string()),
        }
    }
    out
}

/// DB persistence handle for the carry manager: the Postgres client plus the
/// owning user/profile the rows are keyed to.
#[derive(Clone)]
pub struct CarryPersistence {
    pub pg: crate::database::PgClient,
    pub user_id: String,
    pub profile_id: String,
}

/// Default cadence for the carry manager loop.
pub const DEFAULT_CARRY_MANAGE_EVERY: Duration = Duration::from_secs(60);

/// Look up a venue handle by id.
fn find_venue<'a>(venues: &'a [Arc<dyn Venue>], id: &ExchangeId) -> Option<&'a Arc<dyn Venue>> {
    venues.iter().find(|v| v.id() == id)
}

/// Spawn the carry position manager. Each tick it: detects recommended carries,
/// opens those that clear the risk gate (placing real legs when `execute`,
/// which in paper mode are simulated by the shadow venue), accrues funding,
/// evaluates exits and unwinds closed positions, and persists state.
///
/// `execute = false` (live mode without explicit opt-in) makes the manager
/// observe-only: it logs recommendations but books and places nothing.
pub fn spawn_carry_manager(
    venues: Vec<Arc<dyn Venue>>,
    funding: FundingCache,
    cfg: CarryManagerConfig,
    every: Duration,
    execute: bool,
    persist: Option<CarryPersistence>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let slip_bps = cfg.entry_slippage_bps;
        let mut manager = CarryManager::new(cfg);

        // Restart recovery: reload still-open positions so monitoring resumes.
        if let Some(p) = &persist {
            match p
                .pg
                .load_open_carry_positions(&p.user_id, &p.profile_id)
                .await
            {
                Ok(rows) => {
                    let n = rows.len();
                    for row in rows {
                        manager.restore(row.into_position());
                    }
                    if n > 0 {
                        info!(target: "carry_manager", restored = n, "restored open carry positions from DB");
                    }
                }
                Err(error) => {
                    warn!(target: "carry_manager", ?error, "failed to load open carry positions")
                }
            }
        }

        let mut ticker = interval(every);
        ticker.set_missed_tick_behavior(MissedTickBehavior::Skip);
        ticker.tick().await; // skip t=0
        loop {
            ticker.tick().await;
            let now_ms = now_ms();

            // 1) Open new carries from the selected portfolio. The selection
            //    (fused from AgonTrade_Bot's funding-yield allocator) ranks
            //    recommended signals by funding APR, caps the held set, and
            //    splits any configured budget across the top funders.
            let signals =
                crate::carry::select_carry_portfolio(&venues, &funding, &manager.config().carry);
            // Agon risk-desk rulings for this manager's owner (empty in shadow
            // mode, without an owner, or when the table cannot be read).
            let agon = match &persist {
                Some(p) => crate::agon_holds::load(&p.user_id).await,
                None => Vec::new(),
            };
            for opp in signals.iter() {
                if let Some(reason) = manager.risk_refusal(opp) {
                    info!(target: "carry_manager", symbol = %opp.symbol, perp = %opp.perp_venue, %reason, "carry open refused");
                    continue;
                }
                if let Some(hold) = opp.spot_venue.as_ref().and_then(|spot| {
                    crate::agon_holds::strongest(&agon, &spot.0, &opp.perp_venue.0, &opp.symbol.0, crate::agon_holds::BLOCK_ENTRIES)
                }) {
                    info!(target: "carry_manager", symbol = %opp.symbol, perp = %opp.perp_venue, title = %hold.title, "carry open held by Agon risk desk");
                    continue;
                }
                if !execute {
                    info!(target: "carry_manager", symbol = %opp.symbol, perp = %opp.perp_venue, funding_apr_pct = %opp.funding_apr_pct.round_dp(2), "carry recommended (observe-only; set ARB_CARRY_LIVE=1 to trade)");
                    continue;
                }
                let Some(spot_id) = opp.spot_venue.clone() else {
                    continue;
                };
                let (Some(spot), Some(perp)) = (
                    find_venue(&venues, &spot_id),
                    find_venue(&venues, &opp.perp_venue),
                ) else {
                    continue;
                };
                let quantity = opp.notional_usd
                    / spot
                        .latest_quote(&opp.symbol)
                        .map(|q| q.best_ask)
                        .filter(|p| *p > Decimal::ZERO)
                        .unwrap_or(Decimal::ONE);
                match open_carry_legs(
                    spot,
                    perp,
                    &opp.symbol,
                    quantity,
                    manager.config().carry.target_leverage,
                    slip_bps,
                )
                .await
                {
                    Ok(fills) => {
                        let id = manager.book(
                            opp,
                            fills.spot_price,
                            fills.perp_price,
                            fills.quantity,
                            now_ms,
                        );
                        // Persist the new position and stamp its DB id.
                        if let Some(p) = &persist {
                            if let Some(pos) = manager.position_mut(id) {
                                match p
                                    .pg
                                    .insert_carry_position(&p.user_id, &p.profile_id, pos)
                                    .await
                                {
                                    Ok(db_id) => pos.db_id = Some(db_id),
                                    Err(error) => {
                                        warn!(target: "carry_manager", ?error, "failed to persist new carry position")
                                    }
                                }
                            }
                        }
                        info!(target: "carry_manager", id, symbol = %opp.symbol, perp = %opp.perp_venue, qty = %fills.quantity, funding_apr_pct = %opp.funding_apr_pct.round_dp(2), "carry OPENED");
                    }
                    Err(error) => {
                        warn!(target: "carry_manager", symbol = %opp.symbol, ?error, "carry open failed")
                    }
                }
            }

            // 2) Accrue funding, then 3) flag exits (Open -> Unwinding).
            manager.accrue(&funding, now_ms);
            manager.evaluate_exits(&funding, now_ms);
            for id in manager.flag_agon_exits(&agon) {
                warn!(target: "carry_manager", id, "carry flagged for unwind by Agon risk desk (both legs)");
            }

            // 4) Unwind every position currently Unwinding — the ones just
            //    flagged plus any whose previous unwind failed or only partly
            //    filled. Each attempt sends only the residual on each leg, and a
            //    position is only marked Closed once BOTH residuals are
            //    confirmed zero by actual fills. Anything short of that stays
            //    Unwinding (persisted as 'unwinding' with its residuals, so it
            //    survives a restart) and is retried next tick instead of being
            //    abandoned as silent naked exposure.
            for id in manager.unwinding_ids() {
                // Collect the position's facts before any await.
                let Some((symbol, spot_id, perp_id, spot_rem, perp_rem)) =
                    manager.position_mut(id).map(|p| {
                        (
                            p.symbol.clone(),
                            p.spot_venue.clone(),
                            p.perp_venue.clone(),
                            p.spot_remaining,
                            p.perp_remaining,
                        )
                    })
                else {
                    continue;
                };

                let closed = if execute {
                    match (find_venue(&venues, &spot_id), find_venue(&venues, &perp_id)) {
                        (Some(spot), Some(perp)) => {
                            let fills =
                                close_carry_legs(spot, perp, &symbol, spot_rem, perp_rem, slip_bps)
                                    .await;
                            let closed = manager.apply_unwind_fills(
                                id,
                                fills.spot_filled,
                                fills.perp_filled,
                                now_ms,
                            );
                            if !closed {
                                let (spot_left, perp_left) = manager
                                    .position_mut(id)
                                    .map(|p| (p.spot_remaining, p.perp_remaining))
                                    .unwrap_or((spot_rem, perp_rem));
                                warn!(
                                    target: "carry_manager",
                                    id,
                                    symbol = %symbol,
                                    spot_residual = %spot_left,
                                    perp_short_residual = %perp_left,
                                    errors = ?fills.errors,
                                    "carry unwind incomplete — RESIDUAL EXPOSURE, will retry next tick"
                                );
                            }
                            closed
                        }
                        // A venue handle we can't resolve right now: do NOT claim
                        // the legs are flat — leave Unwinding and retry.
                        _ => {
                            warn!(target: "carry_manager", id, spot_residual = %spot_rem, perp_short_residual = %perp_rem, "carry unwind: venue handle missing — RESIDUAL EXPOSURE, will retry");
                            false
                        }
                    }
                } else {
                    // Observe-only: no real legs were ever placed, nothing to
                    // unwind — safe to treat as flat.
                    manager.close_without_legs(id, now_ms);
                    true
                };

                if let Some(p) = &persist {
                    persist_position(p, &mut manager, id).await;
                }
                if closed {
                    if let Some(pos) = manager.position_mut(id) {
                        info!(target: "carry_manager", id, symbol = %symbol, accrued_funding_usd = %pos.accrued_funding_usd.round_dp(4), reason = %pos.close_reason.clone().unwrap_or_default(), "carry CLOSED");
                    }
                }
            }

            // 5) Persist accrual + log book summary.
            let open_ids: Vec<(u64, Decimal)> = manager
                .open_positions()
                .map(|p| (p.id, p.accrued_funding_usd))
                .collect();
            if let Some(p) = &persist {
                // Also retries the INSERT for any position whose initial insert
                // failed, so live exposure never stays invisible to restart
                // recovery.
                for (id, _) in &open_ids {
                    persist_position(p, &mut manager, *id).await;
                }
            }
            if !open_ids.is_empty() {
                let total_accrued: Decimal = open_ids.iter().map(|(_, a)| *a).sum();
                info!(
                    target: "carry_manager",
                    open_positions = open_ids.len(),
                    open_notional_usd = %manager.open_notional_total(),
                    accrued_funding_usd = %total_accrued.round_dp(4),
                    "carry book"
                );
            }
        }
    })
}

/// Write an Unwinding/Closed position's state to the DB: status, close
/// reason and per-leg residuals. Inserts first if the row was never persisted
/// (so a stuck unwind is never invisible to restart recovery).
async fn persist_position(p: &CarryPersistence, manager: &mut CarryManager, id: u64) {
    let Some(pos) = manager.position_mut(id) else {
        return;
    };
    let db_id = match pos.db_id {
        Some(db_id) => db_id,
        None => match p
            .pg
            .insert_carry_position(&p.user_id, &p.profile_id, pos)
            .await
        {
            Ok(db_id) => {
                pos.db_id = Some(db_id);
                db_id
            }
            Err(error) => {
                warn!(target: "carry_manager", id, ?error, "failed to persist carry position; will retry next tick");
                return;
            }
        },
    };
    if let Err(error) =
        p.pg.update_carry_position(&p.user_id, &p.profile_id, db_id, pos)
            .await
    {
        warn!(target: "carry_manager", id, status = ?pos.status, ?error, "failed to persist carry position state");
    }
}

/// Current wall-clock in epoch-ms. Isolated so tests pass fixed timestamps.
fn now_ms() -> i64 {
    chrono::Utc::now().timestamp_millis()
}

/// Floor division for possibly-negative numerators (`b` is always positive
/// here). Rust's `/` truncates toward zero, which would miscount settlements
/// on either side of the anchor.
fn floor_div(a: i64, b: i64) -> i64 {
    let q = a / b;
    if a % b != 0 && a < 0 { q - 1 } else { q }
}

/// Number of funding settlements in the half-open window `(last_ms, now_ms]`.
/// Settlements occur at `anchor + k·interval` for every integer `k`, so the
/// count is `floor((now-anchor)/interval) − floor((last-anchor)/interval)`.
fn settlements_in_window(last_ms: i64, now_ms: i64, interval_ms: i64, anchor: i64) -> i64 {
    if interval_ms <= 0 || now_ms <= last_ms {
        return 0;
    }
    let upper = floor_div(now_ms - anchor, interval_ms);
    let lower = floor_div(last_ms - anchor, interval_ms);
    (upper - lower).max(0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::carry::score_carry;
    use crate::domain::FundingRate;
    use std::time::Instant;

    fn reading(rate: Decimal, mark: Decimal, index: Decimal) -> FundingRate {
        FundingRate {
            exchange: ExchangeId::new("perp"),
            symbol: Symbol::new("BTC/USDT"),
            rate,
            interval_hours: 8,
            mark_price: mark,
            index_price: index,
            next_funding_time_ms: 0,
            observed_at: Instant::now(),
        }
    }

    fn recommended_opp() -> CarryOpportunity {
        let f = reading(dec!(0.0003), dec!(100), dec!(100));
        score_carry(
            &f,
            Some(ExchangeId::new("spot")),
            dec!(10),
            dec!(5),
            &CarryConfig::default(),
            dec!(100),
        )
    }

    #[test]
    fn open_then_accrue_collects_funding() {
        let mut m = CarryManager::new(CarryManagerConfig::default());
        let opp = recommended_opp();
        assert!(matches!(
            m.open(&opp, dec!(100), dec!(100), 0),
            OpenOutcome::Opened(1)
        ));
        // One full 8h interval at 3 bps on $100 notional → $0.03.
        let cache = FundingCache::new();
        cache.insert(reading(dec!(0.0003), dec!(100), dec!(100)));
        m.accrue(&cache, 8 * 3_600_000);
        let pos = m.open_positions().next().unwrap();
        assert_eq!(pos.accrued_funding_usd.round_dp(4), dec!(0.0300));
    }

    #[test]
    fn settlements_in_window_counts_discrete_boundaries() {
        let interval = 8 * 3_600_000; // 8h
        // Anchor at 0: settlements at 0, 8h, 16h, ...
        assert_eq!(settlements_in_window(0, interval, interval, 0), 1);
        assert_eq!(settlements_in_window(0, interval - 1, interval, 0), 0);
        assert_eq!(settlements_in_window(0, 3 * interval, interval, 0), 3);
        // Window strictly after a settlement but before the next one → none.
        assert_eq!(
            settlements_in_window(interval, 2 * interval - 1, interval, 0),
            0
        );
        // Works across a negative offset from a future anchor.
        assert_eq!(settlements_in_window(-interval, 0, interval, interval), 1);
    }

    #[test]
    fn accrue_pays_nothing_between_settlements() {
        // A position opened and held only PART of an interval collects nothing —
        // funding settles discretely, not continuously.
        let mut m = CarryManager::new(CarryManagerConfig::default());
        let opp = recommended_opp();
        // Open at t=1000 so the anchor (opened_at) sits off the interval grid.
        m.open(&opp, dec!(100), dec!(100), 1000);
        let cache = FundingCache::new();
        cache.insert(reading(dec!(0.0003), dec!(100), dec!(100)));
        // Advance 1h — no 8h boundary crossed yet.
        m.accrue(&cache, 1000 + 3_600_000);
        assert_eq!(
            m.open_positions().next().unwrap().accrued_funding_usd,
            dec!(0)
        );
        // Advance past the first 8h settlement — now exactly one interval pays.
        m.accrue(&cache, 1000 + 8 * 3_600_000);
        assert_eq!(
            m.open_positions()
                .next()
                .unwrap()
                .accrued_funding_usd
                .round_dp(4),
            dec!(0.0300)
        );
    }

    #[test]
    fn leverage_over_cap_is_refused() {
        let mut cfg = CarryManagerConfig::default();
        cfg.carry.target_leverage = 10; // > max_leverage 3
        let mut m = CarryManager::new(cfg);
        let opp = recommended_opp();
        match m.open(&opp, dec!(100), dec!(100), 0) {
            OpenOutcome::Refused(r) => assert!(r.contains("leverage")),
            other => panic!("expected refusal, got {other:?}"),
        }
    }

    #[test]
    fn collateral_cap_blocks_second_position() {
        let mut cfg = CarryManagerConfig::default();
        cfg.margin.max_total_notional_usd = dec!(100); // only room for one
        cfg.carry.max_concurrent_positions = 5;
        let mut m = CarryManager::new(cfg);
        let opp = recommended_opp();
        assert!(matches!(
            m.open(&opp, dec!(100), dec!(100), 0),
            OpenOutcome::Opened(_)
        ));
        // Second identical-notional open would exceed the $100 cap. Use a
        // different perp venue so the "already holding" gate isn't what trips.
        let mut opp2 = opp.clone();
        opp2.perp_venue = ExchangeId::new("perp2");
        match m.open(&opp2, dec!(100), dec!(100), 0) {
            OpenOutcome::Refused(r) => assert!(r.contains("collateral cap")),
            other => panic!("expected refusal, got {other:?}"),
        }
    }

    #[test]
    fn slip_crosses_in_the_right_direction() {
        // Buy must price ABOVE the ask to cross; sell BELOW the bid.
        assert!(slip(dec!(100), dec!(10), true) > dec!(100));
        assert!(slip(dec!(100), dec!(10), false) < dec!(100));
        // 10 bps on 100 = 0.1.
        assert_eq!(slip(dec!(100), dec!(10), true), dec!(100.1));
        assert_eq!(slip(dec!(100), dec!(10), false), dec!(99.9));
    }

    #[test]
    fn funding_flip_triggers_exit() {
        let mut m = CarryManager::new(CarryManagerConfig::default());
        let opp = recommended_opp();
        m.open(&opp, dec!(100), dec!(100), 0);
        let cache = FundingCache::new();
        cache.insert(reading(dec!(-0.0001), dec!(100), dec!(100))); // flipped
        let closed = m.evaluate_exits(&cache, 3_600_000);
        assert_eq!(closed, vec![1]);
        let pos = &m.positions[0];
        // Exit is FLAGGED (Unwinding), not Closed — the legs must be confirmed
        // flat by the manager loop before it becomes Closed.
        assert_eq!(pos.status, CarryPositionStatus::Unwinding);
        assert!(pos.close_reason.as_ref().unwrap().contains("non-positive"));
    }

    #[test]
    fn unwinding_lifecycle_retries_until_confirmed_flat() {
        let mut m = CarryManager::new(CarryManagerConfig::default());
        let opp = recommended_opp();
        m.open(&opp, dec!(100), dec!(100), 0);
        let cache = FundingCache::new();
        cache.insert(reading(dec!(-0.0001), dec!(100), dec!(100))); // flipped

        // First evaluation flags the exit as Unwinding (still live exposure).
        m.evaluate_exits(&cache, 3_600_000);
        assert_eq!(m.unwinding_ids(), vec![1]);
        assert_eq!(m.open_positions().count(), 0); // no longer counted as open

        // A re-evaluation must NOT re-flag or drop it — it stays Unwinding so the
        // manager keeps retrying the unwind (simulating a failed close).
        m.evaluate_exits(&cache, 7_200_000);
        assert_eq!(m.unwinding_ids(), vec![1]);

        // Only once the legs are confirmed flat does it become Closed.
        let qty = m.positions[0].quantity;
        assert!(m.apply_unwind_fills(1, qty, qty, 7_200_000));
        assert!(m.unwinding_ids().is_empty());
        assert_eq!(m.positions[0].status, CarryPositionStatus::Closed);
        assert_eq!(m.positions[0].closed_at_ms, Some(7_200_000));
    }

    fn flagged_for_unwind() -> CarryManager {
        let mut m = CarryManager::new(CarryManagerConfig::default());
        m.open(&recommended_opp(), dec!(100), dec!(100), 0);
        let cache = FundingCache::new();
        cache.insert(reading(dec!(-0.0001), dec!(100), dec!(100)));
        m.evaluate_exits(&cache, 3_600_000);
        m
    }

    #[test]
    fn failed_perp_close_keeps_short_residual_and_stays_unwinding() {
        // Spot sold, perp buy-to-close failed: the short is still live, so the
        // position must NOT close — this was the naked-perp bug.
        let mut m = flagged_for_unwind();
        let qty = m.positions[0].quantity;
        assert!(!m.apply_unwind_fills(1, qty, Decimal::ZERO, 7_200_000));
        let pos = &m.positions[0];
        assert_eq!(pos.status, CarryPositionStatus::Unwinding);
        assert_eq!(pos.spot_remaining, Decimal::ZERO);
        assert_eq!(pos.perp_remaining, qty);
        assert_eq!(pos.closed_at_ms, None);
    }

    #[test]
    fn partial_unwind_fills_accumulate_until_flat() {
        let mut m = flagged_for_unwind();
        let qty = m.positions[0].quantity; // 1.0 at $100 / $100
        let half = qty / dec!(2);
        assert!(!m.apply_unwind_fills(1, half, half, 1));
        assert_eq!(m.positions[0].perp_remaining, half);
        // Over-reported fill can't drive the residual negative.
        assert!(m.apply_unwind_fills(1, qty, half, 2));
        assert_eq!(m.positions[0].spot_remaining, Decimal::ZERO);
        assert_eq!(m.positions[0].status, CarryPositionStatus::Closed);
    }

    #[test]
    fn unwinding_position_still_counts_against_risk_gate() {
        // A stuck unwind still holds exposure: it must block a re-open of the
        // same carry and keep consuming the collateral budget.
        let m = flagged_for_unwind();
        assert_eq!(m.open_positions().count(), 0);
        let reason = m.risk_refusal(&recommended_opp()).expect("must refuse");
        assert!(reason.contains("already holding"), "{reason}");
        assert_eq!(m.open_notional_total(), m.positions[0].notional_usd);
    }

    /// Venue whose fills are scripted per call and which records every order
    /// it was sent.
    struct ScriptedVenue {
        id: ExchangeId,
        fees: crate::domain::TradingFees,
        symbols: Vec<Symbol>,
        fills: std::sync::Mutex<std::collections::VecDeque<Result<Decimal>>>,
        sent: std::sync::Mutex<Vec<(Side, Decimal)>>,
    }

    impl ScriptedVenue {
        fn new(id: &str, fills: Vec<Result<Decimal>>) -> Arc<Self> {
            Arc::new(Self {
                id: ExchangeId::new(id),
                fees: crate::domain::TradingFees {
                    taker_bps: dec!(5),
                    maker_bps: dec!(2),
                },
                symbols: vec![Symbol::new("BTC/USDT")],
                fills: std::sync::Mutex::new(fills.into()),
                sent: std::sync::Mutex::new(Vec::new()),
            })
        }
        fn sent(&self) -> Vec<(Side, Decimal)> {
            self.sent.lock().unwrap().clone()
        }
    }

    #[async_trait::async_trait]
    impl Venue for ScriptedVenue {
        fn id(&self) -> &ExchangeId {
            &self.id
        }
        fn fees(&self) -> &crate::domain::TradingFees {
            &self.fees
        }
        fn symbols(&self) -> &[Symbol] {
            &self.symbols
        }
        fn latest_quote(&self, symbol: &Symbol) -> Option<crate::domain::Quote> {
            Some(crate::domain::Quote {
                exchange: self.id.clone(),
                symbol: symbol.clone(),
                best_bid: dec!(100),
                best_ask: dec!(100),
                bid_size: dec!(1000),
                ask_size: dec!(1000),
                observed_at: Instant::now(),
            })
        }
        async fn stream_quotes(
            &self,
            _tx: tokio::sync::mpsc::Sender<crate::domain::MarketEvent>,
        ) -> Result<()> {
            Ok(())
        }
        async fn place_order(&self, order: VenueOrderRequest) -> Result<crate::domain::OrderAck> {
            self.sent.lock().unwrap().push((order.side, order.quantity));
            let filled = self
                .fills
                .lock()
                .unwrap()
                .pop_front()
                .unwrap_or_else(|| Err(anyhow!("no scripted fill")))?;
            Ok(crate::domain::OrderAck {
                exchange: self.id.clone(),
                symbol: order.symbol,
                side: order.side,
                quantity: filled,
                executed_price: dec!(100),
            })
        }
        async fn balances(&self) -> Result<Vec<crate::domain::Balance>> {
            Ok(vec![])
        }
    }

    #[tokio::test]
    async fn unwind_retry_sends_only_residual_and_never_rebuys_closed_perp() {
        let mut m = flagged_for_unwind();
        let qty = m.positions[0].quantity;
        let symbol = m.positions[0].symbol.clone();
        // Attempt 1: spot fills fully; perp IOC "succeeds" but fills zero.
        // Attempt 2: perp fills the residual.
        let spot_v = ScriptedVenue::new("spot", vec![Ok(qty)]);
        let perp_v = ScriptedVenue::new("perp", vec![Ok(Decimal::ZERO), Ok(qty)]);
        let spot: Arc<dyn Venue> = spot_v.clone();
        let perp: Arc<dyn Venue> = perp_v.clone();

        let f = close_carry_legs(&spot, &perp, &symbol, qty, qty, dec!(10)).await;
        assert!(!m.apply_unwind_fills(1, f.spot_filled, f.perp_filled, 1));
        assert_eq!(m.positions[0].status, CarryPositionStatus::Unwinding);

        let (s_rem, p_rem) = (m.positions[0].spot_remaining, m.positions[0].perp_remaining);
        let f = close_carry_legs(&spot, &perp, &symbol, s_rem, p_rem, dec!(10)).await;
        assert!(f.errors.is_empty(), "{:?}", f.errors);
        assert!(m.apply_unwind_fills(1, f.spot_filled, f.perp_filled, 2));

        // Spot was sold exactly once; the perp got two buy-to-close attempts
        // for the residual only — never more than the short it held.
        assert_eq!(spot_v.sent(), vec![(Side::Sell, qty)]);
        assert_eq!(perp_v.sent(), vec![(Side::Buy, qty), (Side::Buy, qty)]);
    }

    #[tokio::test]
    async fn closed_perp_leg_is_skipped_on_retry() {
        // Perp closed, spot sell errored: the retry must not touch the perp
        // (a buy there would open a naked long).
        let qty = dec!(1);
        let symbol = Symbol::new("BTC/USDT");
        let spot_v = ScriptedVenue::new("spot", vec![Err(anyhow!("rejected")), Ok(qty)]);
        let perp_v = ScriptedVenue::new("perp", vec![Ok(qty)]);
        let spot: Arc<dyn Venue> = spot_v.clone();
        let perp: Arc<dyn Venue> = perp_v.clone();

        let f = close_carry_legs(&spot, &perp, &symbol, qty, qty, dec!(10)).await;
        assert_eq!((f.spot_filled, f.perp_filled), (Decimal::ZERO, qty));
        assert_eq!(f.errors.len(), 1);

        let f = close_carry_legs(&spot, &perp, &symbol, qty, Decimal::ZERO, dec!(10)).await;
        assert_eq!(f.spot_filled, qty);
        assert_eq!(perp_v.sent().len(), 1);
    }
}
