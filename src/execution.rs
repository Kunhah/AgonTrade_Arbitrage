use crate::domain::{
    ArbOpportunity, ExchangeId, ExecutionFeedback, ExecutionPlan, ExecutionReport, ExecutionStatus,
    MISCONFIGURED_SKIP_PREFIX, OrderAck, OrderLifecycle, OrderRequest, OrderState, PathKey,
    RISK_GATE_PREFIX, Side, Symbol, TradeDetails,
};
use crate::exchanges::AtomicArbExecutor;
use crate::risk::{
    HeldExposure, LiveModeDecision, Reservation, RiskController, RiskRejection, RiskSnapshot,
};
use crate::venue::Venue;
use anyhow::{Context, Result, anyhow};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};
use tokio::sync::Notify;
use tokio::sync::mpsc;
use tokio::task::JoinSet;
use tokio::time::timeout;
use tracing::{error, info, warn};

/// A position the bot bought but couldn't immediately sell - kept on the
/// buy venue while we wait for the local market to recover enough that a
/// sell on that *same* venue covers (buy_fee + sell_fee) for a clean
/// no-loss exit. The resell loop polls each of these against the venue's
/// cached top-of-book quote and fires an IOC sell when breakeven is met.
/// Serializable view of a held position for the dashboard. The internal
/// `HeldPosition` carries Symbol/ExchangeId newtypes and an `Instant`;
/// this flattens those so it round-trips through serde cleanly.
#[derive(Debug, Clone, serde::Serialize)]
pub struct HeldPositionPublic {
    pub symbol: String,
    pub venue: String,
    pub quantity: Decimal,
    pub buy_executed_price: Decimal,
    pub breakeven_sell_price: Decimal,
    pub target_exit_price: Decimal,
    pub strategy: String,
    pub held_since_ms: i64,
    pub venue_fee_bps: Decimal,
    pub price_scale: u32,
    pub opportunity_db_id: Option<i64>,
    pub expected_edge_bps: Decimal,
    pub current_bid: Option<Decimal>,
    /// Quote-currency P&L the bot would realize if it sold at the
    /// current best_bid right now. Negative = sitting on a paper loss.
    /// `None` when no current quote is available.
    pub unrealized_pnl_quote: Option<Decimal>,
    /// A post-only exit working on the venue right now, if any. Journaled so a
    /// restart can adopt the order instead of failing this row's free-balance
    /// reconciliation - the inventory is locked in the order, not free.
    pub resting_exit_order_id: Option<String>,
    pub resting_exit_price: Option<Decimal>,
    pub resting_exit_quantity: Option<Decimal>,
}

#[derive(Debug, Clone)]
struct HeldPosition {
    symbol: Symbol,
    venue: ExchangeId,
    quantity: Decimal,
    /// Per-unit price actually paid for the asset (includes the buy
    /// venue's fee implicitly via the executed_price the venue reported).
    buy_executed_price: Decimal,
    /// Taker fee on the venue where the asset is held. Used twice: once
    /// for the original buy (already incurred) and once for the deferred
    /// sell we're now waiting to execute. Both legs run on the same
    /// venue so the breakeven price compounds this fee.
    venue_fee_bps: Decimal,
    price_scale: u32,
    /// Original ArbOpportunity id (if any) so the activity log can link
    /// the eventual resell back to the trade that opened this position.
    opportunity_db_id: Option<i64>,
    /// Detection-time edge used by scoring when the deferred sell resolves.
    expected_edge_bps: Decimal,
    /// Consensus recovery target captured at entry. Only enforced for the
    /// stablecoin repeg strategy; volatile and failed-leg recovery use
    /// fee-adjusted breakeven.
    target_exit_price: Decimal,
    strategy: HeldStrategy,
    held_since_ms: i64,
    /// When this position was parked. Drives the `max_hold_secs` age
    /// backstop - once it's been held too long the resell loop force-exits
    /// at market instead of waiting forever for a profitable recovery.
    held_at: std::time::Instant,
    /// A post-only sell currently working on the venue for this position.
    ///
    /// This is journaled, and it has to be: the inventory backing a resting
    /// order is *locked*, not free, so a restart that did not know about the
    /// order would fail its free-balance reconciliation, drop the position,
    /// and leave the sell working on the venue with nothing tracking it.
    resting_exit: Option<RestingExit>,
}

/// A working post-only exit order. Carries the price and quantity it was
/// posted at so a restart can adopt it without re-deriving them.
#[derive(Debug, Clone, PartialEq)]
struct RestingExit {
    order_id: String,
    price: Decimal,
    quantity: Decimal,
}

/// What a resell scan should do with a position after the maker exit had its
/// turn.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum MakerExitOutcome {
    /// An order is on the venue; leave the position alone this scan.
    Working,
    /// The position was fully sold by the resting order.
    Resolved,
    /// Fall through to the ordinary taker exit.
    NotApplicable,
}

/// Rebuild the in-memory position from a journal row, preserving its original
/// age so the stop-loss and max-hold backstops keep counting from the real
/// entry rather than from the restart.
fn held_position_from_row(
    row: &HeldPositionPublic,
    symbol: Symbol,
    venue: ExchangeId,
    resting_exit: Option<RestingExit>,
) -> HeldPosition {
    let strategy = match row.strategy.as_str() {
        "stablecoin_repeg" => HeldStrategy::StablecoinRepeg,
        "volatile_mean_reversion" => HeldStrategy::VolatileMeanReversion,
        _ => HeldStrategy::FailedSellRecovery,
    };
    let now = std::time::Instant::now();
    let age_ms = chrono::Utc::now()
        .timestamp_millis()
        .saturating_sub(row.held_since_ms)
        .max(0) as u64;
    HeldPosition {
        symbol,
        venue,
        quantity: row.quantity,
        buy_executed_price: row.buy_executed_price,
        venue_fee_bps: row.venue_fee_bps,
        price_scale: row.price_scale,
        opportunity_db_id: row.opportunity_db_id,
        expected_edge_bps: row.expected_edge_bps,
        target_exit_price: row.target_exit_price,
        strategy,
        held_since_ms: row.held_since_ms,
        held_at: now
            .checked_sub(Duration::from_millis(age_ms))
            .unwrap_or(now),
        resting_exit,
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum HeldStrategy {
    VolatileMeanReversion,
    StablecoinRepeg,
    FailedSellRecovery,
}

impl HeldStrategy {
    fn as_str(self) -> &'static str {
        match self {
            Self::VolatileMeanReversion => "volatile_mean_reversion",
            Self::StablecoinRepeg => "stablecoin_repeg",
            Self::FailedSellRecovery => "failed_sell_recovery",
        }
    }
}

/// How a held position is being exited on a given resell scan. Drives both the
/// IOC limit pricing and the activity-log note, and tells the queue bookkeeping
/// whether the position may be laddered (voluntary exits) or must dump its whole
/// remainder (forced backstops).
#[derive(Debug, Clone, Copy, PartialEq)]
enum HeldExitKind {
    /// Bid recovered to breakeven+safety - exit at a profit (or flat).
    Breakeven,
    /// Time-decayed controlled exit *below* breakeven: the position aged
    /// without recovering, so the acceptable price has slid down toward the
    /// stop floor. A small, deliberate loss taken early instead of riding to
    /// the hard stop. Only reachable with `HoldExitConfig::decay_to_stop`.
    DecayedTarget,
    /// The holding venue became the rich side of the cross-venue book (its bid
    /// clears a real edge over the cheapest other venue's ask, net of fees), so
    /// the inventory is consumed into that elevated bid. Only reachable with
    /// `HoldExitConfig::reverse_arb_netting`.
    ReverseArb,
    /// Hard stop-loss tripped (bid fell past the floor) - forced exit at market.
    StopLoss,
    /// Max hold age elapsed - forced exit at market to free locked capital.
    MaxAge,
    /// A resting post-only sell parked at the grid's wall target filled. The
    /// exit was paid the maker rate instead of paying the taker rate. Only
    /// reachable with `HoldExitConfig::stablecoin_maker_exit`.
    MakerTarget,
}

impl HeldExitKind {
    /// Forced exits (backstops) must get the *whole* remaining position out;
    /// laddering something you're trying to cut would defeat the backstop.
    fn is_forced(self) -> bool {
        matches!(self, Self::StopLoss | Self::MaxAge)
    }

    /// Plain-language note recorded on the activity row so the operator can see
    /// exactly why and how each held position was resolved.
    fn note(self) -> &'static str {
        match self {
            Self::Breakeven => {
                "Deferred resell of held position - both legs filled on the same venue at or above breakeven."
            }
            Self::DecayedTarget => {
                "Time-decayed exit of held position - it aged without recovering, so it was sold at a small controlled loss before reaching the hard stop (hold_decay_to_stop)."
            }
            Self::ReverseArb => {
                "Reverse-arb netting exit - the holding venue became the rich side of the book, so the held inventory was sold into that elevated bid (hold_reverse_arb_netting)."
            }
            Self::StopLoss => {
                "Forced exit of held position (stop-loss: bid fell below the price paid) - sold at market, loss realized to cut the position."
            }
            Self::MaxAge => {
                "Forced exit of held position (max hold age reached) - sold at market to free locked capital; any loss realized."
            }
            Self::MakerTarget => {
                "Maker exit of held position - a post-only sell rested at the grid's wall target and was hit, so the exit was paid the maker rate instead of paying the taker rate (stablecoin_maker_exit)."
            }
        }
    }
}

/// The concrete action a resell scan decided to take on one held position.
struct HeldExitPlan {
    kind: HeldExitKind,
    sell_limit: Decimal,
    /// Quantity to sell on this fire - the whole position, or one ladder
    /// tranche of it for a voluntary exit when laddering is enabled.
    quantity: Decimal,
}

pub struct ExecutionEngine {
    exchanges: HashMap<ExchangeId, Arc<dyn Venue>>,
    max_concurrency: usize,
    risk: Arc<RiskController>,
    /// Decision from `risk::evaluate_live_mode`. The engine is built once
    /// per profile run; the decision is captured at startup so a
    /// configuration change requires a profile restart (which is what the
    /// dashboard does on save anyway).
    live_mode: LiveModeDecision,
    /// When `true`, a rejected sell leg after a confirmed buy returns
    /// `BuyOnlyHeld` instead of triggering the hedge - see
    /// `ExecutionConfig::hold_on_failed_sell` for the full tradeoff.
    hold_on_failed_sell: bool,
    /// When `true`, held positions are monitored by a background resell
    /// loop that fires an IOC sell on the holding venue as soon as the
    /// price has recovered enough to cover both fees (no loss).
    auto_resell_held_breakeven: bool,
    /// Additional safety margin (in bps) the deferred sell requires
    /// *above* pure breakeven before firing. Default 0 - exact breakeven
    /// is enough. Raise this if you want each held position to also
    /// recover a small positive edge before exiting.
    breakeven_safety_bps: Decimal,
    /// When `true`, the pre-trade quote re-check covers both venues so a
    /// half-fill can't even start. When `false`, only the buy venue is
    /// checked (legacy).
    prevent_half_fills: bool,
    /// Global maximum held positions across the profile. When reached, the
    /// hold branch falls back to hedging so one pair cannot consume every
    /// capital slot. 0 disables the cap.
    max_held_positions: usize,
    /// Force-exit a held position at market once it's been held this long
    /// (seconds), even at a loss, to free locked capital and bound
    /// directional exposure. 0 disables the age bound. See
    /// `ExecutionConfig::max_hold_secs`.
    max_hold_secs: u64,
    /// Force-exit a held position at market if the venue's bid drops this
    /// many bps below the price paid - the stop-loss that cuts a held
    /// loser instead of riding it down. 0 disables. See
    /// `ExecutionConfig::hold_stop_loss_bps`.
    hold_stop_loss_bps: Decimal,
    /// Optional advanced exit strategies for unprofitable held positions -
    /// time-decaying target, volatility-aware stop, reverse-arb netting,
    /// laddered exits. Default (all off) reproduces the original
    /// breakeven-or-backstop behaviour. See `config::HoldExitConfig`.
    hold_exit: crate::config::HoldExitConfig,
    /// How long a resting maker order may sit on the book before the maker
    /// path cancels it and abandons the opportunity (ms). Only consulted by
    /// `execute_maker`.
    maker_resting_ttl_ms: u64,
    /// Hysteresis buffer (bps) on the maker edge re-check: the hedge touch
    /// must fail to clear the fill price + fees by this margin before the
    /// resting order is abandoned. Stops a single adverse tick from cancelling
    /// a marginal maker order before it can fill. See
    /// `ExecutionConfig::maker_edge_exit_buffer_bps`.
    maker_edge_exit_buffer_bps: Decimal,
    /// Consecutive "edge gone" polls required before cancelling a resting
    /// maker order - absorbs a transient hedge-feed tick that recovers next
    /// poll. See `ExecutionConfig::maker_edge_exit_grace_polls`.
    maker_edge_exit_grace_polls: u32,
    /// Ticks the maker repost leans inside the touch (mirrors the aggregator's
    /// initial post) so a repriced order keeps the same queue priority. See
    /// `ExecutionConfig::maker_improve_ticks`.
    maker_improve_ticks: u32,
    /// Repricing threshold (ticks): when the maker touch runs this far past a
    /// resting order, cancel the remainder and repost at the fresh touch. `0`
    /// disables. See `ExecutionConfig::maker_reprice_ticks`.
    maker_reprice_ticks: u32,
    held_positions: Arc<std::sync::Mutex<Vec<HeldPosition>>>,
    /// Woken by `wake_resell` (poked from the market-data loop on every
    /// quote) so the deferred-resell loop re-scans held positions the instant
    /// a favourable bid appears, instead of waiting for its fallback timer.
    resell_wake: Arc<Notify>,
    /// Wakes the durable journal publisher on every inventory mutation so a
    /// confirmed fill is persisted without waiting for the dashboard timer.
    held_journal_wake: Arc<Notify>,
    /// Cheap, lock-free mirror of `held_positions.len()`. Lets `wake_resell`
    /// skip notifying - the common case, nothing held - with a single atomic
    /// load per quote instead of taking the held-positions mutex.
    held_count: Arc<AtomicUsize>,
    /// Markets with a support entry currently resting. Held inventory is
    /// tracked separately; this closes the window before a fill/expiry where
    /// repeated quote ticks could otherwise post the same grid level several
    /// times concurrently.
    active_grid_entries: std::sync::Mutex<HashSet<(Symbol, ExchangeId)>>,
    /// Last time each (route, gate reason) refusal was reported. While a halt
    /// is active every tick on every route is refused; reporting each one
    /// would flood the activity log and Postgres with identical rows.
    gate_reported_at: std::sync::Mutex<HashMap<(PathKey, &'static str), Instant>>,
    /// Optional non-custodial on-chain executor. When set, an opportunity
    /// whose *both* legs are whitelisted DEX routers is realized as a single
    /// atomic `executeArbitrage` transaction (buy on A, sell on B, funds back
    /// to the user in one tx) instead of two separate, MEV-exposed legs.
    atomic_arb: Option<Arc<AtomicArbExecutor>>,
    /// See [`crate::config::DelayedExitConfig::stablecoin_require_observed_range`].
    /// Defaults to `true`; `with_grid_range_gate` lowers it.
    require_grid_observed_range: bool,
}

impl ExecutionEngine {
    pub fn new(
        exchanges: Vec<Arc<dyn Venue>>,
        max_concurrency: usize,
        risk: Arc<RiskController>,
        live_mode: LiveModeDecision,
        hold_on_failed_sell: bool,
        auto_resell_held_breakeven: bool,
        breakeven_safety_bps: Decimal,
        prevent_half_fills: bool,
        max_held_positions: usize,
        max_hold_secs: u64,
        hold_stop_loss_bps: Decimal,
        maker_resting_ttl_ms: u64,
        maker_edge_exit_buffer_bps: Decimal,
        maker_edge_exit_grace_polls: u32,
        maker_improve_ticks: u32,
        maker_reprice_ticks: u32,
    ) -> Self {
        let exchanges = exchanges
            .into_iter()
            .map(|exchange| (exchange.id().clone(), exchange))
            .collect();

        Self {
            exchanges,
            max_concurrency,
            risk,
            live_mode,
            hold_on_failed_sell,
            auto_resell_held_breakeven,
            breakeven_safety_bps,
            prevent_half_fills,
            max_held_positions,
            max_hold_secs,
            hold_stop_loss_bps,
            hold_exit: crate::config::HoldExitConfig::default(),
            maker_resting_ttl_ms,
            maker_edge_exit_buffer_bps,
            maker_edge_exit_grace_polls,
            maker_improve_ticks,
            maker_reprice_ticks,
            held_positions: Arc::new(std::sync::Mutex::new(Vec::new())),
            resell_wake: Arc::new(Notify::new()),
            held_journal_wake: Arc::new(Notify::new()),
            held_count: Arc::new(AtomicUsize::new(0)),
            active_grid_entries: std::sync::Mutex::new(HashSet::new()),
            gate_reported_at: std::sync::Mutex::new(HashMap::new()),
            atomic_arb: None,
            require_grid_observed_range: true,
        }
    }

    /// Allow grid entries whose exit is further away than the pair has recently
    /// travelled. Builder-style (keeps the constructor signature stable); see
    /// [`crate::config::DelayedExitConfig::stablecoin_require_observed_range`]
    /// for when turning this off is the right call.
    pub fn with_grid_range_gate(mut self, required: bool) -> Self {
        self.require_grid_observed_range = required;
        self
    }

    /// Attach a non-custodial atomic on-chain executor. Builder-style so the
    /// (already large) constructor signature stays untouched and the engine
    /// works exactly as before when no executor is configured.
    pub fn with_atomic_arb(mut self, executor: Arc<AtomicArbExecutor>) -> Self {
        self.atomic_arb = Some(executor);
        self
    }

    /// Enable the optional advanced exit strategies for unprofitable held
    /// positions. Builder-style (keeps the constructor signature stable); the
    /// engine behaves exactly as before when left at the default (all off).
    pub fn with_hold_exit_config(mut self, hold_exit: crate::config::HoldExitConfig) -> Self {
        self.hold_exit = hold_exit;
        self
    }

    /// Execute an intentional directional entry. Only the buy IOC is sent;
    /// the confirmed fill is handed to the bounded held-position manager.
    async fn execute_buy_and_hold(
        &self,
        mut opportunity: ArbOpportunity,
    ) -> Result<ExecuteOutcome> {
        if !self.auto_resell_held_breakeven {
            return Ok(ExecuteOutcome::Skipped {
                opportunity,
                reason: "BuyAndHold requires auto_resell_held_breakeven=true".to_string(),
            });
        }
        if self.held_cap_reached(&opportunity.symbol, &opportunity.buy_exchange) {
            return Ok(ExecuteOutcome::Skipped {
                opportunity,
                reason: "held-position cap reached for delayed entry".to_string(),
            });
        }
        if opportunity.detected_at.elapsed() > opportunity.max_quote_age {
            return Ok(ExecuteOutcome::Stale);
        }

        let exchange = self
            .exchanges
            .get(&opportunity.buy_exchange)
            .ok_or_else(|| {
                anyhow!(
                    "missing entry exchange adapter: {}",
                    opportunity.buy_exchange
                )
            })?
            .clone();
        let buy_limit = with_slippage(
            opportunity.buy_price,
            Side::Buy,
            opportunity.slippage_tolerance_bps,
            opportunity.price_scale,
            &opportunity.symbol,
        );
        let Some(fresh) = exchange.latest_quote(&opportunity.symbol) else {
            return Ok(ExecuteOutcome::Stale);
        };
        if fresh.observed_at.elapsed() > opportunity.max_quote_age || fresh.best_ask > buy_limit {
            return Ok(ExecuteOutcome::Stale);
        }

        // Size and economics must survive a real L2 book walk, not merely the
        // displayed best ask. When depth is available, reject partial depth and
        // use the executable VWAP as the entry estimate.
        if let Some(book) = exchange.order_book(&opportunity.symbol, 50).await {
            let fill = crate::fill_sim::simulate_taker_fill(
                &book,
                Side::Buy,
                opportunity.quantity,
                buy_limit,
            );
            if fill.filled_quantity < opportunity.quantity {
                return Ok(ExecuteOutcome::Skipped {
                    opportunity,
                    reason: "insufficient live L2 depth within delayed-entry limit".to_string(),
                });
            }
            opportunity.buy_price = fill.avg_price;
        }

        let (_, quote_asset) = opportunity
            .symbol
            .0
            .split_once('/')
            .ok_or_else(|| anyhow!("invalid canonical symbol {}", opportunity.symbol))?;
        let required_quote = opportunity.quantity
            * buy_limit
            * (Decimal::ONE + opportunity.buy_fee_bps / dec!(10_000));
        require_free_balance(&exchange, quote_asset, required_quote)
            .await
            .with_context(|| {
                format!(
                    "entry venue {} is not funded for {}",
                    opportunity.buy_exchange, quote_asset
                )
            })?;

        match exchange
            .place_order(OrderRequest {
                symbol: opportunity.symbol.clone(),
                side: Side::Buy,
                quantity: opportunity.quantity,
                limit_price: buy_limit,
            })
            .await
        {
            Ok(buy) if buy.quantity > Decimal::ZERO && buy.quantity <= opportunity.quantity => {
                Ok(ExecuteOutcome::Held {
                    opportunity,
                    buy,
                    reason: "intentional buy-now/sell-later entry".to_string(),
                })
            }
            Ok(buy) => Ok(ExecuteOutcome::Skipped {
                opportunity,
                reason: format!(
                    "delayed-entry IOC returned invalid filled quantity {}",
                    buy.quantity
                ),
            }),
            Err(error) if is_iocs_zero_fill_miss(&error.to_string()) => {
                Ok(ExecuteOutcome::Skipped {
                    opportunity,
                    reason: error.to_string(),
                })
            }
            Err(error) => Err(error),
        }
    }

    /// Post the stablecoin entry passively one tick in front of a verified L2
    /// buy wall. Once filled, the normal durable held-position journal owns
    /// the inventory and exits it immediately before the selected sell wall.
    async fn execute_stablecoin_grid(
        &self,
        mut opportunity: ArbOpportunity,
        grid_levels: usize,
        wall_multiple: Decimal,
        min_wall_notional: Decimal,
        resting_ttl_secs: u64,
        max_entry_discount_bps: Decimal,
        min_net_edge_bps: Decimal,
        observed_range_bps: Decimal,
    ) -> Result<ExecuteOutcome> {
        let active_key = (opportunity.symbol.clone(), opportunity.buy_exchange.clone());
        let inserted = self
            .active_grid_entries
            .lock()
            .map_err(|_| anyhow!("active stablecoin-grid entries mutex poisoned"))?
            .insert(active_key.clone());
        if !inserted {
            return Ok(ExecuteOutcome::Skipped {
                opportunity,
                reason: "a stablecoin support order is already resting for this market".to_string(),
            });
        }
        let _active_entry = ActiveGridEntryGuard {
            active: &self.active_grid_entries,
            key: active_key,
        };
        if !self.auto_resell_held_breakeven {
            return Ok(ExecuteOutcome::Skipped {
                opportunity,
                reason: "stablecoin grid requires auto_resell_held_breakeven=true".to_string(),
            });
        }
        if self.held_cap_reached(&opportunity.symbol, &opportunity.buy_exchange) {
            return Ok(ExecuteOutcome::Skipped {
                opportunity,
                reason: "held-position cap reached for stablecoin grid".to_string(),
            });
        }
        let occupied_buckets = self
            .held_positions
            .lock()
            .map(|positions| {
                positions
                    .iter()
                    .filter(|position| {
                        position.strategy == HeldStrategy::StablecoinRepeg
                            && position.symbol == opportunity.symbol
                            && position.venue == opportunity.buy_exchange
                    })
                    .count()
            })
            .unwrap_or(grid_levels);
        if occupied_buckets >= grid_levels.clamp(2, 4) {
            return Ok(ExecuteOutcome::Skipped {
                opportunity,
                reason: "all stablecoin grid capital buckets are occupied".to_string(),
            });
        }
        let exchange = self
            .exchanges
            .get(&opportunity.buy_exchange)
            .ok_or_else(|| {
                anyhow!(
                    "missing grid exchange adapter: {}",
                    opportunity.buy_exchange
                )
            })?
            .clone();
        // The grid prices its support and resistance walls out of live L2, so
        // a venue with no depth endpoint cannot run it - not today, not at any
        // price. Say so as a fault rather than emitting no-fill rows forever:
        // an operator reading "no trade, the market moved" has no way to learn
        // that nothing was ever going to happen here.
        if !exchange.supports_order_book() {
            error!(
                exchange = %opportunity.buy_exchange,
                symbol = %opportunity.symbol,
                "stablecoin grid is configured on a venue with no L2 depth endpoint; \
                 this pair can never trade here until the adapter gains one"
            );
            let reason = format!(
                "{MISCONFIGURED_SKIP_PREFIX} the {} adapter has no L2 order-book endpoint, \
                 and the stablecoin grid prices its walls from live depth. This pair can \
                 never trade on {}, whatever the market does - move it to a venue with \
                 depth support or remove it",
                opportunity.buy_exchange, opportunity.buy_exchange,
            );
            return Ok(ExecuteOutcome::Skipped {
                opportunity,
                reason,
            });
        }
        let Some(book) = exchange.order_book(&opportunity.symbol, 50).await else {
            return Ok(ExecuteOutcome::Skipped {
                opportunity,
                reason: "stablecoin grid could not read live L2 depth this tick \
                         (the venue's depth request failed); retrying on the next signal"
                    .to_string(),
            });
        };
        let tick = Decimal::new(1, opportunity.price_scale);
        let round_trip_cost_bps = exchange.fees().maker_bps.max(Decimal::ZERO)
            + exchange.fees().taker_bps.max(Decimal::ZERO)
            + self.breakeven_safety_bps
            + opportunity.slippage_tolerance_bps;
        let gates = crate::stablecoin_grid::LiveGridGates {
            tick,
            wall_multiple,
            min_wall_notional,
            // What this bucket is about to trade, so the wall bar can be judged
            // against the order rather than against an absolute figure that
            // belongs to whichever venue it was first written for. See
            // `stablecoin_grid::effective_wall_floor`.
            order_notional: opportunity.quantity * opportunity.sell_price.max(Decimal::ZERO),
            entry_reference: opportunity.sell_price,
            max_entry_discount_bps,
            min_round_trip_edge_bps: round_trip_cost_bps + min_net_edge_bps,
            // Aim at the best resistance this pair has actually reached, not
            // the first one that clears fees.
            max_reachable_move_bps: if self.require_grid_observed_range {
                observed_range_bps
            } else {
                Decimal::ZERO
            },
        };
        // Step past the walls this symbol already holds inventory at, so each
        // bucket takes a distinct support instead of stacking on the best one.
        let prices = match crate::stablecoin_grid::select_live_grid_prices(
            &book,
            &gates,
            occupied_buckets,
        ) {
            Ok(prices) => prices,
            // Carries the measured book through to the dashboard. "No wall pair"
            // on its own cannot tell a book too thin to ever hold a wall from one
            // whose walls simply don't span the round trip, and those need
            // different answers from the operator.
            Err(rejection) => {
                return Ok(ExecuteOutcome::Skipped {
                    opportunity,
                    reason: format!("stablecoin grid entry: {rejection}"),
                });
            }
        };
        // The wall selector proved the book's *geometry* - a support and a
        // resistance far enough apart to cover the round trip. Geometry is not
        // movement. A pair can hold walls 26 bps apart while its price travels 5
        // bps a day, and a grid entered against those walls is bought at the
        // support and never reaches the resistance: the "buy low" half of the
        // trade executes and the "sell high" half never comes. That is not a
        // thin profit, it is stranded inventory, and it is the failure this
        // strategy is most prone to because a still market is exactly what makes
        // the walls look so clean.
        //
        // This is checked *before* the order is posted. It used to be a warning
        // attached to the fill, which named the problem accurately but only
        // after the money was committed - a post-mortem on every position it
        // described. Requiring the pair to have actually travelled as far as the
        // exit needs is the difference between a grid that profits from
        // volatility and one that merely accumulates during the absence of it.
        let required_move_bps =
            ((prices.exit_price / prices.entry_price) - Decimal::ONE) * dec!(10_000);
        if self.require_grid_observed_range && required_move_bps > observed_range_bps {
            return Ok(ExecuteOutcome::Skipped {
                opportunity,
                reason: format!(
                    "stablecoin grid entry: the exit needs a {} bps rise but this pair has only \
                     travelled {} bps recently - the walls are further apart than the market \
                     moves, so this would buy the support and never reach the resistance",
                    required_move_bps.round_dp(2),
                    observed_range_bps.round_dp(2),
                ),
            });
        }
        let required_quote = opportunity.quantity
            * prices.entry_price
            * (Decimal::ONE + exchange.fees().maker_bps.max(Decimal::ZERO) / dec!(10_000));
        let (_, quote_asset) = opportunity
            .symbol
            .0
            .split_once('/')
            .ok_or_else(|| anyhow!("invalid canonical symbol {}", opportunity.symbol))?;
        require_free_balance(&exchange, quote_asset, required_quote).await?;

        let resting = match exchange
            .place_resting_order(OrderRequest {
                symbol: opportunity.symbol.clone(),
                side: Side::Buy,
                quantity: opportunity.quantity,
                limit_price: prices.entry_price,
            })
            .await
        {
            Ok(ack) => ack,
            Err(error) => {
                return Ok(ExecuteOutcome::Skipped {
                    opportunity,
                    reason: format!("stablecoin support order not posted: {error}"),
                });
            }
        };

        let started = std::time::Instant::now();
        let ttl = Duration::from_secs(resting_ttl_secs.max(1));
        let mut final_state = OrderState {
            lifecycle: OrderLifecycle::Open,
            filled_quantity: Decimal::ZERO,
            avg_price: Decimal::ZERO,
        };
        while started.elapsed() < ttl {
            tokio::time::sleep(Duration::from_millis(500)).await;
            final_state = exchange
                .poll_order(&opportunity.symbol, &resting.order_id)
                .await?;
            if final_state.lifecycle != OrderLifecycle::Open {
                break;
            }
        }
        if final_state.lifecycle == OrderLifecycle::Open {
            exchange
                .cancel_resting_order(&opportunity.symbol, &resting.order_id)
                .await?;
            // Capture a fill that raced with cancellation.
            final_state = exchange
                .poll_order(&opportunity.symbol, &resting.order_id)
                .await
                .unwrap_or(final_state);
        }
        if final_state.filled_quantity <= Decimal::ZERO {
            return Ok(ExecuteOutcome::Skipped {
                opportunity,
                reason: "stablecoin support order expired without a fill".to_string(),
            });
        }

        opportunity.buy_price = prices.entry_price;
        opportunity.sell_price = prices.exit_price;
        opportunity.buy_fee_bps = exchange.fees().maker_bps;
        opportunity.sell_fee_bps = exchange.fees().taker_bps;
        opportunity.gross_spread_bps =
            ((prices.exit_price / prices.entry_price) - Decimal::ONE) * dec!(10_000);
        opportunity.net_edge_bps = opportunity.gross_spread_bps - round_trip_cost_bps;
        let buy = OrderAck {
            exchange: opportunity.buy_exchange.clone(),
            symbol: opportunity.symbol.clone(),
            side: Side::Buy,
            quantity: final_state.filled_quantity.min(opportunity.quantity),
            executed_price: if final_state.avg_price > Decimal::ZERO {
                final_state.avg_price
            } else {
                prices.entry_price
            },
        };
        // No range warning here any more: the "walls further apart than the
        // market travels" case is now refused before the order is posted, so a
        // fill that reaches this point has already been shown to be asking for a
        // move the pair has actually made. A warning at this stage could only
        // ever have been a post-mortem.
        Ok(ExecuteOutcome::Held {
            opportunity,
            buy,
            reason: format!(
                "stablecoin grid fill; entry ahead of {} wall, exit ahead of {} wall; \
                 exit needs {} bps and this pair has travelled {} bps recently",
                prices.buy_wall_price,
                prices.sell_wall_price,
                required_move_bps.round_dp(2),
                observed_range_bps.round_dp(2),
            ),
        })
    }

    /// Poke the deferred-resell loop to re-scan held positions immediately.
    /// Called by the market-data loop on each incoming quote so a favourable
    /// bid triggers the no-loss exit on the same tick it appears, rather than
    /// up to one fallback interval later. Gated on a lock-free atomic so the
    /// common case (nothing held) costs a single load and never wakes the loop.
    pub fn wake_resell(&self) {
        if self.held_count.load(Ordering::Relaxed) > 0 {
            self.resell_wake.notify_one();
        }
    }

    /// Returns true when the held queue for this (symbol, venue) is at
    /// or above the configured cap. Caller falls back to hedging when
    /// this is true so inventory can't accumulate unboundedly.
    fn held_cap_reached(&self, _symbol: &Symbol, _venue: &ExchangeId) -> bool {
        if self.max_held_positions == 0 {
            return false; // 0 = cap disabled
        }
        let count = self
            .held_positions
            .lock()
            .map(|guard| guard.len())
            .unwrap_or(0);
        count >= self.max_held_positions
    }

    /// Snapshot of currently-held positions for the dashboard. Each
    /// entry includes the original buy price, the current breakeven
    /// target, and (when available) unrealized P&L in quote currency
    /// based on the venue's latest cached bid - so the operator sees
    /// at a glance how much money the hold strategy is sitting on,
    /// and whether each position is currently green or red.
    pub fn held_positions_snapshot(&self) -> Vec<HeldPositionPublic> {
        let positions = match self.held_positions.lock() {
            Ok(guard) => guard.clone(),
            Err(_) => return Vec::new(),
        };
        positions
            .into_iter()
            .map(|pos| {
                let breakeven = self.breakeven_sell_price(&pos);
                let current_bid = self
                    .exchanges
                    .get(&pos.venue)
                    .and_then(|ex| ex.latest_quote(&pos.symbol))
                    .map(|q| q.best_bid);
                // Unrealized P&L per unit if we sold at current_bid now:
                //   net_per_unit = bid * (1 - fee) - buy_price * (1 + fee)
                // Times quantity for the total.
                let unrealized_pnl_quote = current_bid.map(|bid| {
                    let fee_factor = pos.venue_fee_bps / dec!(10000);
                    let net_per_unit = bid * (Decimal::ONE - fee_factor)
                        - pos.buy_executed_price * (Decimal::ONE + fee_factor);
                    net_per_unit * pos.quantity
                });
                HeldPositionPublic {
                    symbol: pos.symbol.0.clone(),
                    venue: pos.venue.0.clone(),
                    quantity: pos.quantity,
                    buy_executed_price: pos.buy_executed_price,
                    breakeven_sell_price: breakeven,
                    target_exit_price: pos.target_exit_price,
                    strategy: pos.strategy.as_str().to_string(),
                    held_since_ms: pos.held_since_ms,
                    venue_fee_bps: pos.venue_fee_bps,
                    price_scale: pos.price_scale,
                    opportunity_db_id: pos.opportunity_db_id,
                    expected_edge_bps: pos.expected_edge_bps,
                    resting_exit_order_id: pos
                        .resting_exit
                        .as_ref()
                        .map(|resting| resting.order_id.clone()),
                    resting_exit_price: pos.resting_exit.as_ref().map(|resting| resting.price),
                    resting_exit_quantity: pos
                        .resting_exit
                        .as_ref()
                        .map(|resting| resting.quantity),
                    current_bid,
                    unrealized_pnl_quote,
                }
            })
            .collect()
    }

    /// Restore positions persisted by the previous process. Every row is
    /// reconciled against the venue's current free base-asset balance before
    /// it can enter the resell queue, preventing a stale journal row from
    /// causing a blind duplicate sell after restart. The exception is a row
    /// whose maker exit is still working: that inventory is locked in our own
    /// order, so the order itself is the reconciliation.
    pub async fn restore_held_positions(&self, rows: Vec<HeldPositionPublic>) -> usize {
        let mut restored = Vec::new();
        let mut remaining_balances: HashMap<(ExchangeId, String), Decimal> = HashMap::new();
        for row in rows {
            if row.quantity <= Decimal::ZERO || row.buy_executed_price <= Decimal::ZERO {
                continue;
            }
            let venue = ExchangeId::new(row.venue.clone());
            let symbol = Symbol::new(row.symbol.clone());
            let Some(exchange) = self.exchanges.get(&venue) else {
                continue;
            };
            let Some((base_asset, _)) = symbol.0.split_once('/') else {
                continue;
            };
            // A journaled maker exit may still be working. Adopt it before the
            // balance check: its inventory is locked in the order rather than
            // free, so reconciling against `free` alone would drop a position
            // that is very much still ours and leave the sell unattended.
            let adopted = match row.resting_exit_order_id.as_deref() {
                Some(order_id) if !order_id.is_empty() => {
                    match exchange.poll_order(&symbol, order_id).await {
                        Ok(state) if state.lifecycle == OrderLifecycle::Open => Some(RestingExit {
                            order_id: order_id.to_string(),
                            price: row.resting_exit_price.unwrap_or(row.target_exit_price),
                            quantity: row.resting_exit_quantity.unwrap_or(row.quantity),
                        }),
                        // Closed while we were down. Whatever it did to the
                        // inventory is already reflected in the balance, so
                        // fall through to the normal reconciliation.
                        Ok(_) => None,
                        Err(error) => {
                            warn!(%symbol, %venue, ?error,
                                "could not poll journaled maker exit; treating it as gone");
                            None
                        }
                    }
                }
                _ => None,
            };
            if let Some(resting) = adopted {
                info!(%symbol, %venue, order_id = %resting.order_id,
                    "adopted a maker exit that was still working across the restart");
                restored.push(held_position_from_row(&row, symbol, venue, Some(resting)));
                continue;
            }
            let balance_key = (venue.clone(), base_asset.to_ascii_uppercase());
            if !remaining_balances.contains_key(&balance_key) {
                let available = exchange
                    .balances()
                    .await
                    .ok()
                    .and_then(|balances| {
                        balances
                            .into_iter()
                            .find(|balance| balance.asset.eq_ignore_ascii_case(base_asset))
                            .map(|balance| balance.free)
                    })
                    .unwrap_or(Decimal::ZERO);
                remaining_balances.insert(balance_key.clone(), available);
            }
            let available = remaining_balances
                .get(&balance_key)
                .copied()
                .unwrap_or(Decimal::ZERO);
            if available < row.quantity {
                warn!(%symbol, %venue, required = %row.quantity, %available,
                    "held-position journal row not restored: reconciled inventory is insufficient");
                continue;
            }
            if let Some(remaining) = remaining_balances.get_mut(&balance_key) {
                *remaining -= row.quantity;
            }
            restored.push(held_position_from_row(&row, symbol, venue, None));
        }
        let count = restored.len();
        if count > 0 {
            if let Ok(mut guard) = self.held_positions.lock() {
                guard.extend(restored);
                self.held_count.store(guard.len(), Ordering::Relaxed);
            }
            self.resell_wake.notify_one();
        }
        count
    }

    /// Compute the per-unit sell price the asset must reach (on the
    /// holding venue) before the deferred resell is profitable. We need
    /// `Y x (1 - fee) >= X x (1 + fee)` where `X = buy_executed_price`
    /// and `fee = venue_fee_bps/10000`. Plus a configurable safety
    /// margin to leave a sliver of upside after the round-trip.
    fn breakeven_sell_price(&self, pos: &HeldPosition) -> Decimal {
        let fee_factor = pos.venue_fee_bps / dec!(10000);
        let safety_factor = self.breakeven_safety_bps / dec!(10000);
        let numerator = Decimal::ONE + fee_factor + safety_factor;
        let denominator = Decimal::ONE - fee_factor;
        if denominator <= Decimal::ZERO {
            // Fees >= 100% is nonsensical but guard against div-by-zero.
            return pos.buy_executed_price * dec!(2);
        }
        let breakeven = pos.buy_executed_price * numerator / denominator;
        if pos.strategy == HeldStrategy::StablecoinRepeg {
            breakeven.max(pos.target_exit_price)
        } else {
            breakeven
        }
    }

    /// Decide whether (and how) to exit a held position on this scan, given the
    /// holding venue's fresh bid. Returns `None` to keep waiting. Thin wrapper:
    /// it computes the breakeven target and the one input that needs live
    /// cross-venue books (the reverse-arb edge), then defers the pure
    /// price/age/ladder decision to [`plan_held_exit`] (unit-tested directly).
    fn decide_held_exit(&self, pos: &HeldPosition, fresh_bid: Decimal) -> Option<HeldExitPlan> {
        let breakeven = self.breakeven_sell_price(pos);

        // Reverse-arb netting input: would selling our inventory into the holding
        // venue's bid beat re-buying at the cheapest other venue's ask, net of a
        // round-trip fee? Only computed when the strategy is on.
        let reverse_edge = self.hold_exit.reverse_arb_netting && {
            let fee = pos.venue_fee_bps / dec!(10000);
            self.exchanges
                .iter()
                .filter(|(id, _)| **id != pos.venue)
                .filter_map(|(_, ex)| ex.latest_quote(&pos.symbol))
                .map(|q| q.best_ask)
                .filter(|ask| *ask > Decimal::ZERO)
                .any(|other_ask| {
                    fresh_bid * (Decimal::ONE - fee) > other_ask * (Decimal::ONE + fee)
                })
        };

        // `max_hold_secs` is a *volatile* mean-reversion backstop: an alt that
        // hasn't come back within the horizon probably isn't going to, so free
        // the capital. Grid inventory is the opposite case - a dollar-pegged
        // asset waiting for a resistance the pair revisits on its own schedule,
        // which is measured in days, not the volatile hour. It gets its own
        // horizon rather than none at all: see `stablecoin_max_hold_secs` for
        // why an unbounded wait is its own failure mode.
        let age_horizon = if pos.strategy == HeldStrategy::StablecoinRepeg {
            self.hold_exit.stablecoin_max_hold_secs
        } else {
            self.max_hold_secs
        };
        plan_held_exit(
            &pos.symbol,
            pos.buy_executed_price,
            breakeven,
            fresh_bid,
            pos.quantity,
            pos.held_at.elapsed().as_secs(),
            age_horizon,
            self.hold_stop_loss_bps,
            &self.hold_exit,
            reverse_edge,
        )
    }

    /// Post, poll, and retire the resting maker exit for one held position.
    ///
    /// Returns [`MakerExitOutcome::NotApplicable`] whenever the caller should
    /// fall through to the ordinary taker exit - the strategy is off, this is
    /// not grid inventory, the maker budget is spent, a backstop is forcing an
    /// exit, or the venue refused the passive price because the bid is already
    /// there (in which case taking it is exactly right).
    async fn service_maker_exit(
        &self,
        pos: &HeldPosition,
        index: usize,
        forced: bool,
        feedback_tx: &mpsc::Sender<ExecutionFeedback>,
    ) -> MakerExitOutcome {
        // An order already on the venue must be serviced even if the strategy
        // was switched off since it was posted; otherwise it would be orphaned.
        let eligible =
            self.hold_exit.stablecoin_maker_exit && pos.strategy == HeldStrategy::StablecoinRepeg;
        let Some(exchange) = self.exchanges.get(&pos.venue).cloned() else {
            return MakerExitOutcome::NotApplicable;
        };
        let budget_spent = pos.held_at.elapsed()
            >= Duration::from_secs(self.hold_exit.stablecoin_maker_exit_max_age_secs.max(1));

        if let Some(resting) = pos.resting_exit.clone() {
            let state = match exchange.poll_order(&pos.symbol, &resting.order_id).await {
                Ok(state) => state,
                Err(error) => {
                    warn!(symbol = %pos.symbol, venue = %pos.venue, ?error,
                        "could not poll resting maker exit; leaving it working");
                    return MakerExitOutcome::Working;
                }
            };
            let still_open = state.lifecycle == OrderLifecycle::Open;
            let give_up = forced || budget_spent || !eligible;
            if still_open && !give_up {
                return MakerExitOutcome::Working;
            }
            // Either it closed on its own, or we need the inventory back to
            // take the bid. Cancel first, then re-poll so a fill that raced
            // the cancellation is still booked rather than lost.
            let state = if still_open {
                if let Err(error) = exchange
                    .cancel_resting_order(&pos.symbol, &resting.order_id)
                    .await
                {
                    // Still working and we could not pull it: do not fall
                    // through to a taker sell, that would sell inventory the
                    // resting order still has committed.
                    warn!(symbol = %pos.symbol, venue = %pos.venue, ?error,
                        "could not cancel resting maker exit; retrying next scan");
                    return MakerExitOutcome::Working;
                }
                exchange
                    .poll_order(&pos.symbol, &resting.order_id)
                    .await
                    .unwrap_or(state)
            } else {
                state
            };

            self.clear_resting_exit(pos, index);
            if state.filled_quantity > Decimal::ZERO {
                let sold = state.filled_quantity.min(pos.quantity);
                let price = if state.avg_price > Decimal::ZERO {
                    state.avg_price
                } else {
                    resting.price
                };
                info!(symbol = %pos.symbol, venue = %pos.venue, qty = %sold, exit_price = %price,
                    "held position resold by resting maker exit");
                // Grid entries record the maker rate as their venue fee, so
                // both legs of this round trip are charged at the maker rate -
                // which is the entire reason to rest the exit.
                self.settle_held_sale(
                    pos,
                    index,
                    sold,
                    price,
                    HeldExitKind::MakerTarget,
                    pos.venue_fee_bps,
                    price,
                    feedback_tx,
                );
                if sold >= pos.quantity {
                    return MakerExitOutcome::Resolved;
                }
            }
            // Nothing filled, or a remainder is left: let this scan continue
            // into the taker path if something has tripped.
            return MakerExitOutcome::NotApplicable;
        }

        if !eligible || forced || budget_spent {
            return MakerExitOutcome::NotApplicable;
        }
        // The grid's own wall target, floored at fee-adjusted breakeven.
        let target = self.breakeven_sell_price(pos).round_dp_with_strategy(
            pos.price_scale,
            rust_decimal::RoundingStrategy::AwayFromZero,
        );
        if target <= Decimal::ZERO {
            return MakerExitOutcome::NotApplicable;
        }
        match exchange
            .place_resting_order(OrderRequest {
                symbol: pos.symbol.clone(),
                side: Side::Sell,
                quantity: pos.quantity,
                limit_price: target,
            })
            .await
        {
            Ok(ack) => {
                info!(symbol = %pos.symbol, venue = %pos.venue, price = %target,
                    "rested a maker exit for held position at its wall target");
                self.set_resting_exit(
                    pos,
                    index,
                    RestingExit {
                        order_id: ack.order_id,
                        price: target,
                        quantity: pos.quantity,
                    },
                );
                MakerExitOutcome::Working
            }
            // Post-only rejected means the price would cross, i.e. the bid is
            // already at or through the target. There is nothing to wait for.
            Err(error) => {
                info!(symbol = %pos.symbol, venue = %pos.venue, %error,
                    "maker exit would cross the book; taking the bid instead");
                MakerExitOutcome::NotApplicable
            }
        }
    }

    /// Attach a freshly posted resting exit to the queued position, matching it
    /// the same way [`Self::settle_held_sale`] does.
    fn set_resting_exit(&self, pos: &HeldPosition, index: usize, resting: RestingExit) {
        self.update_held(pos, index, |entry| {
            entry.resting_exit = Some(resting.clone())
        });
    }

    fn clear_resting_exit(&self, pos: &HeldPosition, index: usize) {
        self.update_held(pos, index, |entry| entry.resting_exit = None);
    }

    fn update_held(&self, pos: &HeldPosition, index: usize, apply: impl Fn(&mut HeldPosition)) {
        if let Ok(mut guard) = self.held_positions.lock() {
            let found = guard
                .iter()
                .position(|p| {
                    p.symbol == pos.symbol
                        && p.venue == pos.venue
                        && p.quantity == pos.quantity
                        && p.buy_executed_price == pos.buy_executed_price
                })
                .or_else(|| (guard.len() > index).then_some(index));
            if let Some(idx) = found {
                apply(&mut guard[idx]);
            }
        }
        self.held_journal_wake.notify_one();
    }

    /// Book a (partial) sale of a held position: drop or shrink the queue
    /// entry, wake the journal, and report the realized edge. Shared by the
    /// taker exit and the resting maker exit so the two can never disagree
    /// about what a fill means.
    ///
    /// `sell_fee_bps` is passed in rather than read from the position because
    /// the two paths pay different rates - that difference is the whole point
    /// of the maker exit.
    #[allow(clippy::too_many_arguments)]
    fn settle_held_sale(
        &self,
        pos: &HeldPosition,
        index: usize,
        sold_quantity: Decimal,
        sold_price: Decimal,
        kind: HeldExitKind,
        sell_fee_bps: Decimal,
        fresh_bid: Decimal,
        feedback_tx: &mpsc::Sender<ExecutionFeedback>,
    ) {
        // Match the entry by structural equality (symbol/venue/qty/buy price); the
        // snapshot index is a best-effort fallback if a concurrent push shifted
        // things. A partial sale reduces the queued entry to the remainder, keeping
        // its original entry price and age so the stop/decay logic keeps tracking it.
        let remainder = pos.quantity - sold_quantity;
        let min_notional = crate::config::venue_min_notional_quote(&pos.symbol.0);
        let keep_remainder = remainder > Decimal::ZERO && remainder * fresh_bid >= min_notional;
        if let Ok(mut guard) = self.held_positions.lock() {
            let found = guard
                .iter()
                .position(|p| {
                    p.symbol == pos.symbol
                        && p.venue == pos.venue
                        && p.quantity == pos.quantity
                        && p.buy_executed_price == pos.buy_executed_price
                })
                .or_else(|| (guard.len() > index).then_some(index));
            if let Some(idx) = found {
                if keep_remainder {
                    guard[idx].quantity = remainder;
                    // The order that produced this fill is done; the remainder
                    // has to be re-posted (or taken) on a later scan.
                    guard[idx].resting_exit = None;
                } else {
                    guard.remove(idx);
                }
            }
            self.held_count.store(guard.len(), Ordering::Relaxed);
        }
        self.held_journal_wake.notify_one();
        // Realized net edge of this (partial) exit. Both legs ran on the same venue,
        // so net = gross move - buy fee - sell fee. Negative for a decayed / stop /
        // max-age exit.
        let gross_edge_bps =
            ((sold_price - pos.buy_executed_price) / pos.buy_executed_price) * dec!(10000);
        let realized_edge_bps = gross_edge_bps - pos.venue_fee_bps - sell_fee_bps;
        // The buy was released from the risk controller when it went into the
        // hold queue, so this sale's P&L would otherwise never reach the daily
        // loss limit, the drawdown halt or the loss streak.
        self.risk.record_realized(
            pos.buy_executed_price * sold_quantity * realized_edge_bps / dec!(10000),
        );
        let status = if realized_edge_bps >= Decimal::ZERO {
            ExecutionStatus::Success
        } else {
            ExecutionStatus::BuyOnlyHedged
        };
        let _ = feedback_tx.try_send(ExecutionFeedback {
            path: PathKey {
                symbol: pos.symbol.clone(),
                buy_exchange: pos.venue.clone(),
                sell_exchange: pos.venue.clone(),
            },
            status,
            realized_edge_bps: Some(realized_edge_bps),
            trade: TradeDetails {
                opportunity_id: pos.opportunity_db_id,
                buy_price: pos.buy_executed_price,
                sell_price: sold_price,
                buy_executed_price: Some(pos.buy_executed_price),
                sell_executed_price: Some(sold_price),
                quantity: sold_quantity,
                expected_edge_bps: pos.expected_edge_bps,
                buy_fee_bps: pos.venue_fee_bps,
                sell_fee_bps,
                failure_reason: Some(kind.note().to_string()),
            },
        });
    }

    fn record_held(&self, pos: HeldPosition) {
        if let Ok(mut guard) = self.held_positions.lock() {
            guard.push(pos);
            self.held_count.store(guard.len(), Ordering::Relaxed);
        }
        // The just-bought asset may already be above breakeven; check it now
        // instead of waiting for the next external quote to wake the loop.
        self.resell_wake.notify_one();
        self.held_journal_wake.notify_one();
    }

    pub async fn wait_held_journal_change(&self) {
        self.held_journal_wake.notified().await;
    }

    /// Background loop: scan held positions every 2s, fire a deferred
    /// IOC sell against the holding venue's top-of-book as soon as the
    /// market price covers buy + 2*fees (no loss). On successful resell
    /// the position is removed from the queue; otherwise it stays for
    /// the next iteration.
    async fn run_resell_loop(self: Arc<Self>, feedback_tx: mpsc::Sender<ExecutionFeedback>) {
        // Wake on every quote update (via wake_resell) so a favourable bid is acted
        // on the instant it appears. The timer is only a safety net: it retries IOC
        // misses and covers periods where quotes are sparse.
        const FALLBACK: Duration = Duration::from_secs(2);
        loop {
            tokio::select! {
                // `Notify::notify_one` stores a permit if no waiter is parked,
                // so a wake fired while we were scanning below is not lost - the
                // next `notified()` returns immediately.
                _ = self.resell_wake.notified() => {}
                _ = tokio::time::sleep(FALLBACK) => {}
            }
            // Snapshot the held list under the mutex, then iterate
            // outside the lock so the lock isn't held across awaits.
            let snapshot = match self.held_positions.lock() {
                Ok(guard) => guard.clone(),
                Err(_) => continue,
            };
            for (index, pos) in snapshot.iter().enumerate() {
                let exchange = match self.exchanges.get(&pos.venue) {
                    Some(ex) => ex.clone(),
                    None => continue,
                };
                let fresh_bid = match exchange.latest_quote(&pos.symbol) {
                    Some(quote) => quote.best_bid,
                    None => continue,
                };
                let plan = self.decide_held_exit(pos, fresh_bid);

                // The maker exit works *ahead* of the bid, so it has to run
                // before the "has anything tripped" question: waiting for
                // `decide_held_exit` to say yes would mean the bid already
                // reached the target and there was nothing left to be paid for
                // resting. A forced backstop still wins - it cancels the order
                // and falls through to taking the bid below.
                let forced = plan
                    .as_ref()
                    .map(|plan| plan.kind.is_forced())
                    .unwrap_or(false);
                match self
                    .service_maker_exit(pos, index, forced, &feedback_tx)
                    .await
                {
                    MakerExitOutcome::Working => continue,
                    MakerExitOutcome::Resolved => continue,
                    MakerExitOutcome::NotApplicable => {}
                }

                let plan = match plan {
                    Some(plan) => plan,
                    None => continue, // nothing tripped - keep holding
                };

                if let Some(book) = exchange.order_book(&pos.symbol, 50).await {
                    let depth_fill = crate::fill_sim::simulate_taker_fill(
                        &book,
                        Side::Sell,
                        plan.quantity,
                        plan.sell_limit,
                    );
                    if depth_fill.filled_quantity < plan.quantity {
                        // Never turn a planned full exit into an accidental
                        // partial merely because L1 looked deep enough.
                        continue;
                    }
                }

                let order = OrderRequest {
                    symbol: pos.symbol.clone(),
                    side: Side::Sell,
                    quantity: plan.quantity,
                    limit_price: plan.sell_limit,
                };
                match exchange.place_order(order).await {
                    Ok(ack) => {
                        info!(
                            symbol = %pos.symbol,
                            venue = %pos.venue,
                            qty = %ack.quantity,
                            resell_price = %ack.executed_price,
                            buy_price = %pos.buy_executed_price,
                            exit = ?plan.kind,
                            "held position resold"
                        );
                        self.settle_held_sale(
                            pos,
                            index,
                            ack.quantity,
                            ack.executed_price,
                            plan.kind,
                            pos.venue_fee_bps,
                            fresh_bid,
                            &feedback_tx,
                        );
                    }
                    Err(error) => {
                        // Resell IOC missed: the venue's bid may have dipped between the cache read
                        // and the order arrival. Leave the position queued for the next tick.
                        warn!(
                            symbol = %pos.symbol,
                            venue = %pos.venue,
                            ?error,
                            "deferred resell IOC didn't fill; will retry next tick"
                        );
                    }
                }
            }
        }
    }

    pub async fn run(
        self: Arc<Self>,
        mut rx: mpsc::Receiver<ArbOpportunity>,
        feedback_tx: mpsc::Sender<ExecutionFeedback>,
    ) {
        // Held-position resell loop, only when hold and auto-resell are both on. It's
        // never shut down explicitly; the task dies with the runtime.
        if self.auto_resell_held_breakeven {
            let resell_self = Arc::clone(&self);
            let resell_tx = feedback_tx.clone();
            tokio::spawn(async move { resell_self.run_resell_loop(resell_tx).await });
        }

        let mut in_flight = JoinSet::new();
        let mut input_closed = false;

        loop {
            tokio::select! {
                Some(joined) = in_flight.join_next(), if !in_flight.is_empty() => {
                    match joined {
                        Ok(outcome) => self.handle_execution_outcome(outcome, &feedback_tx),
                        Err(error) => warn!(?error, "execution task crashed"),
                    }
                }
                maybe_opportunity = rx.recv(), if !input_closed => {
                    match maybe_opportunity {
                        Some(opportunity) => {
                            if in_flight.len() >= self.max_concurrency {
                                continue;
                            }

                            // Live-mode and risk gates are checked *before*
                            // we spawn the execution task so we never even
                            // call place_order on a rejected opportunity.
                            if let Some(rejection) = self.gate(&opportunity) {
                                self.report_gate(rejection, &opportunity, &feedback_tx);
                                continue;
                            }

                            let reservation = match self
                                .risk
                                .try_reserve_with(&opportunity, self.held_exposure())
                            {
                                Ok(reservation) => reservation,
                                Err(rejection) => {
                                    self.report_gate(
                                        Gate::Risk(rejection),
                                        &opportunity,
                                        &feedback_tx,
                                    );
                                    continue;
                                }
                            };

                            let engine = self.clone();
                            in_flight.spawn(async move {
                                let result = engine.execute(opportunity.clone()).await;
                                ExecutionOutcome {
                                    opportunity,
                                    reservation,
                                    result,
                                }
                            });
                        }
                        None => input_closed = true,
                    }
                }
                else => {
                    if input_closed && in_flight.is_empty() {
                        break;
                    }
                }
            }
        }
    }

    /// Returns `Some(_)` if execution must be skipped before reservation. We
    /// only check operator-level gates here (kill switch, live-mode block);
    /// per-trade limits run in `risk.try_reserve`.
    fn gate(&self, _opportunity: &ArbOpportunity) -> Option<Gate> {
        if self.risk.config().kill_switch {
            return Some(Gate::Risk(RiskRejection::KillSwitch));
        }

        if let LiveModeDecision::Blocked(reason) = self.live_mode {
            return Some(Gate::Live(reason));
        }

        None
    }

    /// Emit a refusal at most once per route and reason per
    /// [`GATE_REPORT_INTERVAL`]. The risk controller still counts every one.
    fn report_gate(
        &self,
        gate: Gate,
        opportunity: &ArbOpportunity,
        feedback_tx: &mpsc::Sender<ExecutionFeedback>,
    ) {
        let key = (path_key(opportunity), gate.reason());
        let now = Instant::now();
        if let Ok(mut reported) = self.gate_reported_at.lock() {
            if reported
                .get(&key)
                .is_some_and(|at| now.duration_since(*at) < GATE_REPORT_INTERVAL)
            {
                return;
            }
            reported.retain(|_, at| now.duration_since(*at) < GATE_REPORT_INTERVAL);
            reported.insert(key, now);
        }
        gate.emit_feedback(opportunity, feedback_tx);
    }

    /// Held inventory at its entry cost, by symbol and by the venue holding
    /// it, for the risk controller's exposure caps.
    fn held_exposure(&self) -> HeldExposure {
        let mut exposure = HeldExposure::default();
        if self.held_count.load(Ordering::Relaxed) == 0 {
            return exposure;
        }
        if let Ok(guard) = self.held_positions.lock() {
            for pos in guard.iter() {
                exposure.add(
                    &pos.symbol,
                    &pos.venue,
                    pos.quantity * pos.buy_executed_price,
                );
            }
        }
        exposure
    }

    /// Risk limits, their utilization, and any active halt, for the dashboard.
    pub fn risk_snapshot(&self) -> RiskSnapshot {
        self.risk.snapshot()
    }

    fn handle_execution_outcome(
        &self,
        outcome: ExecutionOutcome,
        feedback_tx: &mpsc::Sender<ExecutionFeedback>,
    ) {
        let feedback = match outcome.result {
            Ok(ExecuteOutcome::Report(report)) => {
                let trade = TradeDetails {
                    opportunity_id: report.opportunity.db_id,
                    buy_price: report.opportunity.buy_price,
                    sell_price: report.opportunity.sell_price,
                    buy_executed_price: Some(report.buy.executed_price),
                    sell_executed_price: Some(report.sell.executed_price),
                    // A venue can only acknowledge an actual filled amount.
                    // Never book the requested size when the paired fills say
                    // otherwise.
                    quantity: report.buy.quantity.min(report.sell.quantity),
                    expected_edge_bps: report.opportunity.net_edge_bps,
                    buy_fee_bps: report.opportunity.buy_fee_bps,
                    sell_fee_bps: report.opportunity.sell_fee_bps,
                    failure_reason: report.failure_reason.clone(),
                };
                let feedback = ExecutionFeedback {
                    path: path_key(&report.opportunity),
                    status: report.status,
                    realized_edge_bps: Some(report.realized_edge_bps),
                    trade,
                };
                info!(
                    symbol = %report.opportunity.symbol,
                    buy_exchange = %report.buy.exchange,
                    sell_exchange = %report.sell.exchange,
                    qty = %report.buy.quantity.min(report.sell.quantity),
                    realized_edge_bps = %report.realized_edge_bps,
                    status = ?report.status,
                    "executed arbitrage leg pair"
                );
                feedback
            }
            Ok(ExecuteOutcome::Stale) => {
                // Pre-flight abort. This synthetic feedback exists only to release the risk
                // reservation; nothing is emitted onto feedback_tx, so the scorer and
                // dashboard never see this opportunity.
                let neutral = ExecutionFeedback {
                    path: path_key(&outcome.opportunity),
                    status: ExecutionStatus::Failed,
                    realized_edge_bps: None,
                    trade: TradeDetails {
                        opportunity_id: outcome.opportunity.db_id,
                        buy_price: outcome.opportunity.buy_price,
                        sell_price: outcome.opportunity.sell_price,
                        buy_executed_price: None,
                        sell_executed_price: None,
                        quantity: outcome.opportunity.quantity,
                        expected_edge_bps: outcome.opportunity.net_edge_bps,
                        buy_fee_bps: outcome.opportunity.buy_fee_bps,
                        sell_fee_bps: outcome.opportunity.sell_fee_bps,
                        failure_reason: None,
                    },
                };
                self.risk.record_outcome(outcome.reservation, &neutral);
                return;
            }
            Ok(ExecuteOutcome::Skipped {
                opportunity,
                reason,
            }) => {
                // Real IOC miss (Canceled/Expired): placed, didn't cross, no position opened.
                // Shown in the activity log and counted toward the route's *fill rate* -
                // never its success rate, since nothing was risked. See
                // OpportunityScorer::record and scoring::passes_path_gate.
                let feedback = ExecutionFeedback {
                    path: path_key(&opportunity),
                    status: ExecutionStatus::Skipped,
                    realized_edge_bps: None,
                    trade: TradeDetails {
                        opportunity_id: opportunity.db_id,
                        buy_price: opportunity.buy_price,
                        sell_price: opportunity.sell_price,
                        buy_executed_price: None,
                        sell_executed_price: None,
                        quantity: opportunity.quantity,
                        expected_edge_bps: opportunity.net_edge_bps,
                        buy_fee_bps: opportunity.buy_fee_bps,
                        sell_fee_bps: opportunity.sell_fee_bps,
                        failure_reason: Some(reason),
                    },
                };
                self.risk.record_outcome(outcome.reservation, &feedback);
                let _ = feedback_tx.try_send(feedback);
                return;
            }
            Ok(ExecuteOutcome::Held {
                opportunity,
                buy,
                reason,
            }) => {
                // Opt-in hold strategy: buy filled, sell missed, inventory kept on the buy
                // venue. With auto_resell_held_breakeven on, the resell loop fires an IOC
                // once the bid covers buy+2*fees; otherwise it sits until an opposite-
                // direction opportunity consumes it.
                info!(
                    symbol = %opportunity.symbol,
                    buy_exchange = %opportunity.buy_exchange,
                    buy_price = %buy.executed_price,
                    quantity = %buy.quantity,
                    auto_resell = self.auto_resell_held_breakeven,
                    "holding bought asset (opt-in hold strategy)"
                );
                if self.auto_resell_held_breakeven {
                    let strategy = match opportunity.plan {
                        ExecutionPlan::StablecoinRepeg { .. } => HeldStrategy::StablecoinRepeg,
                        ExecutionPlan::BuyAndHold => HeldStrategy::VolatileMeanReversion,
                        _ => HeldStrategy::FailedSellRecovery,
                    };
                    self.record_held(HeldPosition {
                        symbol: opportunity.symbol.clone(),
                        venue: opportunity.buy_exchange.clone(),
                        quantity: buy.quantity,
                        buy_executed_price: buy.executed_price,
                        venue_fee_bps: opportunity.buy_fee_bps,
                        price_scale: opportunity.price_scale,
                        opportunity_db_id: opportunity.db_id,
                        expected_edge_bps: opportunity.net_edge_bps,
                        target_exit_price: opportunity.sell_price,
                        strategy,
                        held_since_ms: chrono::Utc::now().timestamp_millis(),
                        held_at: std::time::Instant::now(),
                        resting_exit: None,
                    });
                }
                let feedback = ExecutionFeedback {
                    path: path_key(&opportunity),
                    status: ExecutionStatus::BuyOnlyHeld,
                    realized_edge_bps: None,
                    trade: TradeDetails {
                        opportunity_id: opportunity.db_id,
                        buy_price: opportunity.buy_price,
                        sell_price: opportunity.sell_price,
                        buy_executed_price: Some(buy.executed_price),
                        sell_executed_price: None,
                        quantity: buy.quantity,
                        expected_edge_bps: opportunity.net_edge_bps,
                        buy_fee_bps: opportunity.buy_fee_bps,
                        sell_fee_bps: opportunity.sell_fee_bps,
                        failure_reason: Some(reason),
                    },
                };
                self.risk.record_outcome(outcome.reservation, &feedback);
                let _ = feedback_tx.try_send(feedback);
                return;
            }
            Err(error) => {
                // Sequential execution means a top-level error here is the buy leg's
                // rejection. Surface the venue message (MIN_NOTIONAL, insufficient balance,
                // LOT_SIZE) so the operator can see why.
                let reason = error.to_string();
                let trade = TradeDetails {
                    opportunity_id: outcome.opportunity.db_id,
                    buy_price: outcome.opportunity.buy_price,
                    sell_price: outcome.opportunity.sell_price,
                    buy_executed_price: None,
                    sell_executed_price: None,
                    quantity: outcome.opportunity.quantity,
                    expected_edge_bps: outcome.opportunity.net_edge_bps,
                    buy_fee_bps: outcome.opportunity.buy_fee_bps,
                    sell_fee_bps: outcome.opportunity.sell_fee_bps,
                    failure_reason: Some(reason),
                };
                warn!(?error, "failed to execute arbitrage pair");
                ExecutionFeedback {
                    path: path_key(&outcome.opportunity),
                    status: ExecutionStatus::Failed,
                    realized_edge_bps: None,
                    trade,
                }
            }
        };

        self.risk.record_outcome(outcome.reservation, &feedback);
        let _ = feedback_tx.try_send(feedback);
    }

    async fn execute(&self, opportunity: ArbOpportunity) -> Result<ExecuteOutcome> {
        if matches!(&opportunity.plan, ExecutionPlan::BuyAndHold) {
            return self.execute_buy_and_hold(opportunity).await;
        }
        if let ExecutionPlan::StablecoinRepeg {
            grid_levels,
            wall_multiple,
            min_wall_notional,
            resting_ttl_secs,
            max_entry_discount_bps,
            min_net_edge_bps,
            observed_range_bps,
            ..
        } = &opportunity.plan
        {
            return self
                .execute_stablecoin_grid(
                    opportunity.clone(),
                    *grid_levels,
                    *wall_multiple,
                    *min_wall_notional,
                    *resting_ttl_secs,
                    *max_entry_discount_bps,
                    *min_net_edge_bps,
                    *observed_range_bps,
                )
                .await;
        }
        // Maker-then-hedge opportunities take a completely different path:
        // rest a post-only order, poll it, then hedge the fill. Dispatch
        // before any of the taker-specific pre-flight below.
        if let ExecutionPlan::MakerThenHedge {
            maker_leg,
            maker_price,
        } = &opportunity.plan
        {
            let (maker_leg, maker_price) = (*maker_leg, *maker_price);
            return self
                .execute_maker(opportunity, maker_leg, maker_price)
                .await;
        }

        // Triangular cycles run three sequential IOCs on one venue, each leg
        // sized from the prior leg's actual fill. Dispatch before the 2-leg
        // taker pre-flight below.
        if let ExecutionPlan::Triangular { venue, legs } = &opportunity.plan {
            let venue = venue.clone();
            let legs = legs.clone();
            return self.execute_triangular(opportunity, venue, legs).await;
        }

        // Opportunities can sit in the executor queue long enough that their price
        // data is no longer marketable. An IOC against stale prices is a guaranteed
        // reject, so abort cleanly instead of booking a real failure.
        let age = opportunity.detected_at.elapsed();
        if age > opportunity.max_quote_age {
            warn!(
                symbol = %opportunity.symbol,
                buy_exchange = %opportunity.buy_exchange,
                sell_exchange = %opportunity.sell_exchange,
                age_ms = age.as_millis() as u64,
                max_quote_age_ms = opportunity.max_quote_age.as_millis() as u64,
                "skipping stale opportunity at execution time"
            );
            return Ok(ExecuteOutcome::Stale);
        }

        // Non-custodial atomic on-chain path: when both legs are whitelisted DEX
        // routers, realize the arb in one transaction through ArbitrageExecutor.
        // No half-fill or MEV-sandwich window. Falls through to the two-leg path
        // for anything it can't build (e.g. a Curve leg).
        if let Some(executor) = &self.atomic_arb {
            if executor.handles_pair(&opportunity.buy_exchange.0, &opportunity.sell_exchange.0) {
                return self
                    .execute_atomic_onchain(Arc::clone(executor), opportunity)
                    .await;
            }
        }

        let buy_exchange = self
            .exchanges
            .get(&opportunity.buy_exchange)
            .ok_or_else(|| anyhow!("missing buy exchange adapter: {}", opportunity.buy_exchange))?
            .clone();
        let sell_exchange = self
            .exchanges
            .get(&opportunity.sell_exchange)
            .ok_or_else(|| {
                anyhow!(
                    "missing sell exchange adapter: {}",
                    opportunity.sell_exchange
                )
            })?
            .clone();

        let buy_limit = with_slippage(
            opportunity.buy_price,
            Side::Buy,
            opportunity.slippage_tolerance_bps,
            opportunity.price_scale,
            &opportunity.symbol,
        );

        // Pre-compute the sell leg's limit alongside the buy so we can
        // re-check both venues' books in one go before committing to the
        // buy. This is the half-fill prevention check - see below.
        let sell_limit = with_slippage(
            opportunity.sell_price,
            Side::Sell,
            opportunity.slippage_tolerance_bps,
            opportunity.price_scale,
            &opportunity.symbol,
        );

        // Pre-trade quote re-check on BOTH venues. Committing the buy when the sell
        // book is already gone produces exactly the half-fill the operator is trying
        // to prevent. Reads the in-memory quote cache, so no extra REST round-trip on
        // the hot path.
        if let Some(fresh) = buy_exchange.latest_quote(&opportunity.symbol) {
            if fresh.best_ask > buy_limit {
                warn!(
                    symbol = %opportunity.symbol,
                    venue = %opportunity.buy_exchange,
                    quoted_ask = %opportunity.buy_price,
                    fresh_ask = %fresh.best_ask,
                    limit = %buy_limit,
                    "buy book moved past slippage cushion since detection; skip"
                );
                return Ok(ExecuteOutcome::Stale);
            }
        }
        // Symmetric sell-venue check (prevent_half_fills opt-in): confirm the sell
        // venue's bid still covers our planned limit before committing the buy. When
        // disabled only the buy venue is re-checked and half-fills fall through to
        // the hedge or hold path.
        if self.prevent_half_fills {
            if let Some(fresh) = sell_exchange.latest_quote(&opportunity.symbol) {
                if fresh.best_bid < sell_limit {
                    warn!(
                        symbol = %opportunity.symbol,
                        venue = %opportunity.sell_exchange,
                        quoted_bid = %opportunity.sell_price,
                        fresh_bid = %fresh.best_bid,
                        limit = %sell_limit,
                        "sell book moved past slippage cushion since detection; skip to prevent half-fill"
                    );
                    return Ok(ExecuteOutcome::Stale);
                }
            }

            // Instant cross-venue arbitrage requires quote funds on the buy
            // venue and base inventory already present on the sell venue.
            let (base_asset, quote_asset) = opportunity
                .symbol
                .0
                .split_once('/')
                .ok_or_else(|| anyhow!("invalid canonical symbol {}", opportunity.symbol))?;
            let buy_required = opportunity.quantity
                * buy_limit
                * (Decimal::ONE + opportunity.buy_fee_bps / dec!(10_000));
            let (buy_funds, sell_inventory) = tokio::join!(
                require_free_balance(&buy_exchange, quote_asset, buy_required),
                require_free_balance(&sell_exchange, base_asset, opportunity.quantity),
            );
            buy_funds.with_context(|| {
                format!(
                    "buy venue {} is not prefunded for {}",
                    opportunity.buy_exchange, quote_asset
                )
            })?;
            sell_inventory.with_context(|| {
                format!(
                    "sell venue {} is not prefunded for {}",
                    opportunity.sell_exchange, base_asset
                )
            })?;
        }

        let buy_order = OrderRequest {
            symbol: opportunity.symbol.clone(),
            side: Side::Buy,
            quantity: opportunity.quantity,
            // Cross slightly into the book so the IOC still fills if the ask
            // ticks up between detection and arrival. Without this cushion an
            // exact-best-ask limit gets rejected on any adverse move.
            limit_price: buy_limit,
        };

        let sell_order = OrderRequest {
            symbol: opportunity.symbol.clone(),
            side: Side::Sell,
            quantity: opportunity.quantity,
            limit_price: sell_limit,
        };

        // A cross-venue arbitrage submits both pre-validated IOC legs at once. Waiting for the
        // buy acknowledgement before even sending the sell makes paper mode charge one full
        // venue RTT to the buy *and then another* to the sell. That is neither how a real arb
        // is routed nor how the replay models it: each venue receives its order independently
        // and the exposure is the slower leg's latency, not the sum of both latencies.
        let (buy_result, sell_result) = tokio::join!(
            buy_exchange.place_order(buy_order),
            sell_exchange.place_order(sell_order),
        );

        let (buy, sell, status, failure_reason) = match (buy_result, sell_result) {
            (Ok(buy), Ok(sell)) if buy.quantity == sell.quantity => {
                (buy, sell, ExecutionStatus::Success, None)
            }
            (Ok(buy), Ok(sell)) if buy.quantity > sell.quantity => {
                // Both IOCs can acknowledge positive but unequal partials. The
                // old success path booked the pair and silently retained the
                // excess long. Flatten exactly that difference before reporting.
                let residual = OrderAck {
                    quantity: buy.quantity - sell.quantity,
                    ..buy.clone()
                };
                let hedge = self
                    .hedge_failed_leg(
                        &buy_exchange,
                        &residual,
                        Side::Sell,
                        opportunity.price_scale,
                        &opportunity.symbol,
                    )
                    .await?;
                return Err(anyhow!(
                    "concurrent IOC legs filled unequal quantities (buy={}, sell={}); excess buy {} was flattened on {} at {}. Three-leg execution is flat but cannot be represented as a two-leg report",
                    buy.quantity,
                    sell.quantity,
                    hedge.quantity,
                    hedge.exchange,
                    hedge.executed_price,
                ));
            }
            (Ok(buy), Ok(sell)) => {
                let residual = OrderAck {
                    quantity: sell.quantity - buy.quantity,
                    ..sell.clone()
                };
                let hedge = self
                    .hedge_failed_leg(
                        &sell_exchange,
                        &residual,
                        Side::Buy,
                        opportunity.price_scale,
                        &opportunity.symbol,
                    )
                    .await?;
                return Err(anyhow!(
                    "concurrent IOC legs filled unequal quantities (buy={}, sell={}); excess sell {} was flattened on {} at {}. Three-leg execution is flat but cannot be represented as a two-leg report",
                    buy.quantity,
                    sell.quantity,
                    hedge.quantity,
                    hedge.exchange,
                    hedge.executed_price,
                ));
            }
            (Ok(buy), Err(error)) => {
                // Capture the rejection message plus a balance snapshot taken right after,
                // so it reflects the state the venue was looking at when it said no.
                let snapshot = dual_balance_snapshot(
                    &buy_exchange,
                    &sell_exchange,
                    &opportunity.symbol,
                    &opportunity.buy_exchange,
                    &opportunity.sell_exchange,
                )
                .await;
                let reason = format!("{error}{snapshot}");

                // Opt-in hold strategy: rather than hedging the buy at a worse price and
                // realizing the loss, keep the asset and wait for an opposite-direction
                // opportunity to consume it. Trades a certain hedge loss for directional
                // risk. Only on a clean Canceled/Expired miss, never on a venue rejection.
                if self.hold_on_failed_sell && is_iocs_zero_fill_miss(&reason) {
                    // Cap held inventory per (symbol, venue); past the cap fall through to
                    // hedging so accumulated holds can't drain the balance needed for new
                    // trades. Repeated half-fills also suggest the market isn't recovering.
                    if self.held_cap_reached(&opportunity.symbol, &opportunity.buy_exchange) {
                        warn!(
                            symbol = %opportunity.symbol,
                            buy_exchange = %opportunity.buy_exchange,
                            cap = self.max_held_positions,
                            "held position cap reached; falling back to hedge"
                        );
                    } else {
                        warn!(
                            symbol = %opportunity.symbol,
                            buy_exchange = %opportunity.buy_exchange,
                            sell_exchange = %opportunity.sell_exchange,
                            buy_price = %buy.executed_price,
                            "sell leg missed; holding bought asset (opt-in hold strategy)"
                        );
                        return Ok(ExecuteOutcome::Held {
                            opportunity,
                            buy,
                            reason,
                        });
                    }
                }

                let hedged = self
                    .hedge_failed_leg(
                        &buy_exchange,
                        &buy,
                        Side::Sell,
                        opportunity.price_scale,
                        &opportunity.symbol,
                    )
                    .await?;
                (buy, hedged, ExecutionStatus::BuyOnlyHedged, Some(reason))
            }
            (Err(error), Ok(sell)) => {
                // The sell was already in flight when the buy missed. Unlike the long side we
                // cannot park a short position in the hold queue, so immediately buy it back on
                // the venue where it filled. This is the unavoidable concurrent-IOC leg risk,
                // now surfaced as SellOnlyHedged instead of being hidden by serial submission.
                let snapshot = dual_balance_snapshot(
                    &buy_exchange,
                    &sell_exchange,
                    &opportunity.symbol,
                    &opportunity.buy_exchange,
                    &opportunity.sell_exchange,
                )
                .await;
                let reason =
                    format!("buy leg missed while concurrent sell filled: {error}{snapshot}");
                let hedged = self
                    .hedge_failed_leg(
                        &sell_exchange,
                        &sell,
                        Side::Buy,
                        opportunity.price_scale,
                        &opportunity.symbol,
                    )
                    .await?;
                (hedged, sell, ExecutionStatus::SellOnlyHedged, Some(reason))
            }
            (Err(buy_error), Err(sell_error)) => {
                let buy_reason = buy_error.to_string();
                let sell_reason = sell_error.to_string();
                if buy_reason.starts_with("STUCK_NEW: ") || sell_reason.starts_with("STUCK_NEW: ") {
                    return Ok(ExecuteOutcome::Stale);
                }
                if is_iocs_zero_fill_miss(&buy_reason) && is_iocs_zero_fill_miss(&sell_reason) {
                    return Ok(ExecuteOutcome::Skipped {
                        opportunity,
                        reason: format!(
                            "both concurrent IOC legs missed: buy={buy_reason} | sell={sell_reason}"
                        ),
                    });
                }
                let snapshot = dual_balance_snapshot(
                    &buy_exchange,
                    &sell_exchange,
                    &opportunity.symbol,
                    &opportunity.buy_exchange,
                    &opportunity.sell_exchange,
                )
                .await;
                return Err(anyhow!(
                    "both concurrent IOC legs failed: buy={buy_reason} | sell={sell_reason}{snapshot}"
                ));
            }
        };
        // Net of fees. The gross spread overstates profit because every fill pays a
        // taker fee on top of (buy) / out of (sell) the reported executed_price.
        // Subtracting both legs here is what makes the recorded edge, and the P&L
        // derived from it in risk::realized_usd, match reality.
        let gross_edge_bps = ((sell.executed_price - buy.executed_price) / buy.executed_price)
            * rust_decimal_macros::dec!(10000);
        // A compensating hedge executes on the venue that filled first, so both legs in that
        // outcome pay that venue's taker fee. Using the original cross-venue fee pair here
        // would under/overstate the cost of the emergency flatten.
        let (realized_buy_fee_bps, realized_sell_fee_bps) = match status {
            ExecutionStatus::Success => (opportunity.buy_fee_bps, opportunity.sell_fee_bps),
            ExecutionStatus::BuyOnlyHedged => (opportunity.buy_fee_bps, opportunity.buy_fee_bps),
            ExecutionStatus::SellOnlyHedged => (opportunity.sell_fee_bps, opportunity.sell_fee_bps),
            _ => unreachable!("reports only contain completed or hedged executions"),
        };
        // Gas is a realized cost of the trade, not merely an input to the
        // decision to take it. Leaving it out here is what let every completed
        // on-chain trade book a profit that ignored what landing the swap cost -
        // and this number is what the dashboard, the daily-loss budget and the
        // route scorer all consume. A hedged outcome still pays it: the legs
        // moved either way.
        let realized_edge_bps = gross_edge_bps
            - realized_buy_fee_bps
            - realized_sell_fee_bps
            - opportunity.gas_cost_bps;

        Ok(ExecuteOutcome::Report(ExecutionReport {
            opportunity,
            buy,
            sell,
            realized_edge_bps,
            status,
            failure_reason,
        }))
    }

    /// Realize an opportunity as a single atomic on-chain arbitrage through
    /// the non-custodial `ArbitrageExecutor` contract. Builds the buy->sell
    /// cycle, requires at least half the expected net edge as on-chain
    /// `minProfit` (the contract reverts - with zero loss to the user - if it
    /// isn't met), submits it via the operator key, and waits for the receipt.
    async fn execute_atomic_onchain(
        &self,
        executor: Arc<AtomicArbExecutor>,
        opportunity: ArbOpportunity,
    ) -> Result<ExecuteOutcome> {
        use rust_decimal::prelude::{FromPrimitive, ToPrimitive};

        let symbol_str = opportunity.symbol.0.clone();
        let mut parts = symbol_str.split('/');
        let (base, quote) = match (parts.next(), parts.next()) {
            (Some(b), Some(q)) if !b.is_empty() && !q.is_empty() => (b.to_string(), q.to_string()),
            _ => {
                return Ok(ExecuteOutcome::Skipped {
                    opportunity,
                    reason: format!("atomic arb: unsupported symbol format {symbol_str}"),
                });
            }
        };

        // Quote notional we deploy to buy `base` on the cheaper venue.
        let quote_notional = opportunity.quantity * opportunity.buy_price;
        let (steps, amount_in) = match executor.build_cycle(
            &base,
            &quote,
            &opportunity.buy_exchange.0,
            &opportunity.sell_exchange.0,
            quote_notional,
        ) {
            Ok(built) => built,
            Err(error) => {
                // Couldn't lower to a cycle (Curve leg, unknown token, ...).
                // Nothing risked - skip the atomic path cleanly.
                return Ok(ExecuteOutcome::Skipped {
                    opportunity,
                    reason: format!("atomic arb: cannot build cycle: {error}"),
                });
            }
        };

        // The aggregator already charged gas against net_edge_bps, so a positive net
        // edge means expected profit covers gas. Demanding half that edge as
        // minProfit leaves slippage headroom while refusing a gas-losing fill.
        let half_edge = (opportunity.net_edge_bps / dec!(2)).max(Decimal::ZERO);
        let amount_in_dec = Decimal::from_u128(amount_in).unwrap_or(Decimal::ZERO);
        let min_profit = (amount_in_dec * half_edge / dec!(10000))
            .floor()
            .to_u128()
            .unwrap_or(0)
            .max(1);

        match executor.execute_cycle(&steps, amount_in, min_profit).await {
            Ok(exec) => {
                info!(
                    symbol = %opportunity.symbol,
                    buy = %opportunity.buy_exchange,
                    sell = %opportunity.sell_exchange,
                    tx = %exec.tx_hash,
                    amount_in_units = exec.amount_in_units,
                    min_profit_units = exec.min_profit_units,
                    "atomic on-chain arbitrage confirmed"
                );
                let buy = OrderAck {
                    exchange: opportunity.buy_exchange.clone(),
                    symbol: opportunity.symbol.clone(),
                    side: Side::Buy,
                    quantity: opportunity.quantity,
                    executed_price: opportunity.buy_price,
                };
                let sell = OrderAck {
                    exchange: opportunity.sell_exchange.clone(),
                    symbol: opportunity.symbol.clone(),
                    side: Side::Sell,
                    quantity: opportunity.quantity,
                    executed_price: opportunity.sell_price,
                };
                let realized_edge_bps = opportunity.net_edge_bps;
                Ok(ExecuteOutcome::Report(ExecutionReport {
                    opportunity,
                    buy,
                    sell,
                    realized_edge_bps,
                    status: ExecutionStatus::Success,
                    failure_reason: None,
                }))
            }
            Err(error) => {
                // A revert or miss means the edge evaporated before the tx
                // mined. User funds are untouched and no position was opened -
                // "market moved", not a failure.
                warn!(
                    symbol = %opportunity.symbol,
                    error = %error,
                    "atomic on-chain arbitrage did not execute"
                );
                Ok(ExecuteOutcome::Skipped {
                    opportunity,
                    reason: format!("atomic arb not executed: {error}"),
                })
            }
        }
    }

    /// Maker-then-hedge execution. Rests a post-only order on one venue,
    /// polls it until it fills (or the cross-venue edge evaporates / a TTL
    /// expires), then immediately hedges the filled quantity as an
    /// aggressive taker on the opposite venue. Because the resting leg pays
    /// the maker fee (often ~0 or a rebate), the round-trip clears fees on
    /// spreads far tighter than the taker path can - which is the whole
    /// point for stablecoins.
    ///
    /// `maker_leg` says which side rests:
    /// - `Buy`  -> rest a bid on `buy_exchange`; hedge a taker SELL on
    ///   `sell_exchange`. A hedge miss leaves a *long* we hand to the held /
    ///   resell machinery (identical to a taker half-fill).
    /// - `Sell` -> rest an ask on `sell_exchange`; hedge a taker BUY on
    ///   `buy_exchange`. A hedge miss leaves a *short*, which the resell loop
    ///   can't flatten, so we surface it as a loud failure. Aggressive
    ///   crossing makes that path near-unreachable on liquid stable books.
    async fn execute_maker(
        &self,
        opportunity: ArbOpportunity,
        maker_leg: Side,
        maker_price: Decimal,
    ) -> Result<ExecuteOutcome> {
        if opportunity.detected_at.elapsed() > opportunity.max_quote_age {
            return Ok(ExecuteOutcome::Stale);
        }

        // Resolve which venue rests the maker order and which takes the hedge.
        let (maker_id, hedge_id, hedge_side, hedge_ref_price) = match maker_leg {
            Side::Buy => (
                &opportunity.buy_exchange,
                &opportunity.sell_exchange,
                Side::Sell,
                opportunity.sell_price,
            ),
            Side::Sell => (
                &opportunity.sell_exchange,
                &opportunity.buy_exchange,
                Side::Buy,
                opportunity.buy_price,
            ),
        };

        let maker_exchange = self
            .exchanges
            .get(maker_id)
            .ok_or_else(|| anyhow!("missing maker exchange adapter: {maker_id}"))?
            .clone();
        let hedge_exchange = self
            .exchanges
            .get(hedge_id)
            .ok_or_else(|| anyhow!("missing hedge exchange adapter: {hedge_id}"))?
            .clone();

        let maker_fee_factor = maker_exchange.fees().maker_bps / dec!(10000);
        let hedge_fee_factor = hedge_exchange.fees().taker_bps / dec!(10000);
        let maker_price = round_maker_price(
            maker_price,
            maker_leg,
            opportunity.price_scale,
            &opportunity.symbol,
        );

        // Do not place a passive order against a stale or already-invalid book.
        // The maker path used to bypass the two-sided preflight used by taker
        // execution, which meant a cached hedge touch could authorize a naked fill.
        let (maker_quote, hedge_quote) = match (
            fresh_quote(
                &maker_exchange,
                &opportunity.symbol,
                opportunity.max_quote_age,
            ),
            fresh_quote(
                &hedge_exchange,
                &opportunity.symbol,
                opportunity.max_quote_age,
            ),
        ) {
            (Some(maker_quote), Some(hedge_quote)) => (maker_quote, hedge_quote),
            _ => return Ok(ExecuteOutcome::Stale),
        };
        let post_would_cross = match maker_leg {
            Side::Buy => maker_price >= maker_quote.best_ask,
            Side::Sell => maker_price <= maker_quote.best_bid,
        };
        if post_would_cross
            || !maker_hedge_clears_edge(
                maker_leg,
                maker_price,
                hedge_touch(maker_leg, &hedge_quote),
                maker_fee_factor,
                hedge_fee_factor,
                Decimal::ZERO,
            )
        {
            return Ok(ExecuteOutcome::Stale);
        }

        // Post the resting post-only order. A rejection here means the price
        // would cross (no longer passive) or a filter failed - no position
        // opened, so it's a clean skip, not a failure.
        let mut resting = match maker_exchange
            .place_resting_order(OrderRequest {
                symbol: opportunity.symbol.clone(),
                side: maker_leg,
                quantity: opportunity.quantity,
                limit_price: maker_price,
            })
            .await
        {
            Ok(ack) => ack,
            Err(error) => {
                return Ok(ExecuteOutcome::Skipped {
                    opportunity,
                    reason: format!("maker order not posted (post-only rejected): {error}"),
                });
            }
        };

        // Poll until filled / edge gone / TTL. Fills are cumulative because repricing
        // retires one resting order and posts another: the live order contributes
        // cur_filled at cur_avg, cum_* carry every order we already cancelled.
        let ttl = Duration::from_millis(self.maker_resting_ttl_ms);
        let started = std::time::Instant::now();
        let mut ticker = tokio::time::interval(Duration::from_millis(200));
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut resting_price = maker_price;
        let mut cum_filled = Decimal::ZERO;
        let mut cum_notional = Decimal::ZERO;
        let mut cur_filled = Decimal::ZERO;
        let mut cur_avg = maker_price;
        // Recomputed from `cum_*`/`cur_*` on every poll and after the loop; the
        // initial value is a placeholder that's always overwritten before use.
        #[allow(unused_assignments)]
        let mut filled_qty = Decimal::ZERO;
        let mut avg_fill_price = maker_price;
        // The maker fill and taker hedge have different fee schedules.  Keep
        // them separate: adding bps to a raw spread is only an approximation,
        // and (more importantly) it is easy to accidentally substitute the
        // two *taker* rates here and reject a 0-maker/rebate route.
        // Hysteresis on the edge re-check. The buffer lets the edge dip this far
        // negative before it counts as gone; the grace count requires it to stay gone
        // for N consecutive polls. Without both, a single sub-bp tick cancels a
        // marginal order before any flow can hit it.
        let edge_exit_buffer = self.maker_edge_exit_buffer_bps / dec!(10000);
        let mut edge_gone_streak: u32 = 0;
        // Repricing setup. `tick` is one price increment at this symbol's
        // scale; the chase threshold and queue-priority lean are derived from
        // it inside `maker_reprice_target`.
        let tick = Decimal::new(1, opportunity.price_scale);
        // Backstop on repost churn independent of TTL/cadence.
        let mut reprices: u32 = 0;
        const MAX_REPRICES: u32 = 32;
        // Whether `resting` still points at a live order that needs the
        // post-loop cancel + final reconcile. Cleared when a reprice path has
        // already cancelled and fully accounted the last order.
        let mut live = true;

        loop {
            ticker.tick().await;
            match maker_exchange
                .poll_order(&opportunity.symbol, &resting.order_id)
                .await
            {
                Ok(state) => {
                    if state.filled_quantity > cur_filled {
                        cur_filled = state.filled_quantity;
                        if state.avg_price > Decimal::ZERO {
                            cur_avg = state.avg_price;
                        }
                    }
                    filled_qty = cum_filled + cur_filled;
                    avg_fill_price = if filled_qty > Decimal::ZERO {
                        (cum_notional + cur_filled * cur_avg) / filled_qty
                    } else {
                        resting_price
                    };
                    match state.lifecycle {
                        // Fully filled, or the venue removed it (canceled /
                        // expired) - either way stop polling and hedge what
                        // filled (possibly zero).
                        OrderLifecycle::Filled | OrderLifecycle::Closed => break,
                        OrderLifecycle::Open if cur_filled > Decimal::ZERO => {
                            // A partial is real inventory. Stop exposing the growing
                            // remainder and hedge the confirmed fill immediately.
                            let final_state = self
                                .cancel_and_reconcile_maker_order(
                                    &maker_exchange,
                                    &opportunity.symbol,
                                    &resting.order_id,
                                )
                                .await?;
                            cur_filled = final_state.filled_quantity;
                            if final_state.avg_price > Decimal::ZERO {
                                cur_avg = final_state.avg_price;
                            }
                            live = false;
                            break;
                        }
                        OrderLifecycle::Open => {}
                    }
                }
                Err(error) => {
                    // Can't read the order's state; don't gamble on a silent
                    // fill - cancel and stop, then reconcile the final count
                    // below.
                    warn!(
                        symbol = %opportunity.symbol,
                        venue = %maker_id,
                        order_id = %resting.order_id,
                        ?error,
                        "maker order poll failed; cancelling and reconciling"
                    );
                    break;
                }
            }

            // One snapshot of the hedge touch per poll, shared by the edge re-check and
            // the reprice decision so both read the same price.
            let hedge_quote = fresh_quote(
                &hedge_exchange,
                &opportunity.symbol,
                opportunity.max_quote_age,
            );

            // If the hedge venue's touch has moved so that hedging at our maker fill no
            // longer clears, stop waiting. Skip cleanly if nothing filled, else flatten.
            if let Some(fresh) = &hedge_quote {
                // The buffer relaxes each threshold by edge_exit_buffer so a sub-bp adverse
                // tick doesn't read as gone. Gauge against resting_price before any fill,
                // against the realized average once filling starts.
                let basis = if filled_qty > Decimal::ZERO {
                    avg_fill_price
                } else {
                    resting_price
                };
                let tick_gone = !maker_hedge_clears_edge(
                    maker_leg,
                    basis,
                    hedge_touch(maker_leg, fresh),
                    maker_fee_factor,
                    hedge_fee_factor,
                    // Preserve the configured hysteresis, but apply it to
                    // the actual fee-inclusive cash flows.
                    -edge_exit_buffer,
                );
                // Require the edge to read gone for `grace_polls` consecutive
                // polls before acting; a recovering tick resets the streak.
                if tick_gone {
                    edge_gone_streak += 1;
                } else {
                    edge_gone_streak = 0;
                }
                let edge_gone = edge_gone_streak >= self.maker_edge_exit_grace_polls.max(1);
                if edge_gone {
                    if filled_qty <= Decimal::ZERO {
                        let final_state = self
                            .cancel_and_reconcile_maker_order(
                                &maker_exchange,
                                &opportunity.symbol,
                                &resting.order_id,
                            )
                            .await?;
                        cur_filled = final_state.filled_quantity;
                        if final_state.avg_price > Decimal::ZERO {
                            cur_avg = final_state.avg_price;
                        }
                        live = false;
                    }
                    break;
                }
            }

            if started.elapsed() >= ttl {
                break;
            }

            // Order-chasing: if the maker venue's touch ran away from our resting price
            // we're stranded behind the queue, so cancel the remainder and repost at the
            // fresh touch. Gated on the churn cap, a move of at least reprice_threshold,
            // an edge that still clears, and a remainder worth reposting.
            if self.maker_reprice_ticks > 0 && reprices < MAX_REPRICES {
                if let (Some(maker_q), Some(hedge_q)) = (
                    fresh_quote(
                        &maker_exchange,
                        &opportunity.symbol,
                        opportunity.max_quote_age,
                    ),
                    hedge_quote.as_ref(),
                ) {
                    // Pure decision: chase only when the touch has run past us
                    // and the edge still clears at the fresh price.
                    if let Some(new_price) = maker_reprice_target(
                        maker_leg,
                        maker_q.best_bid,
                        maker_q.best_ask,
                        hedge_q.best_bid,
                        hedge_q.best_ask,
                        resting_price,
                        tick,
                        self.maker_improve_ticks,
                        self.maker_reprice_ticks,
                        maker_fee_factor,
                        hedge_fee_factor,
                    ) {
                        // Retire the current order and fold its fills in.
                        let s = self
                            .cancel_and_reconcile_maker_order(
                                &maker_exchange,
                                &opportunity.symbol,
                                &resting.order_id,
                            )
                            .await?;
                        if s.filled_quantity > cur_filled {
                            cur_filled = s.filled_quantity;
                            if s.avg_price > Decimal::ZERO {
                                cur_avg = s.avg_price;
                            }
                        }
                        cum_filled += cur_filled;
                        cum_notional += cur_filled * cur_avg;
                        // This order is now fully accounted for in `cum_*`;
                        // reset the live tallies so nothing is double-counted
                        // by a repost or the post-loop teardown.
                        cur_filled = Decimal::ZERO;
                        cur_avg = new_price;
                        let remaining = opportunity.quantity - cum_filled;
                        if remaining <= Decimal::ZERO {
                            // Whole size filled across the chase - no live order
                            // left to tear down.
                            live = false;
                            break;
                        }
                        // Repost the remainder at the fresh price. A rejection
                        // (filter/min-notional/would-cross) just stops the
                        // chase - we hedge whatever filled so far.
                        match maker_exchange
                            .place_resting_order(OrderRequest {
                                symbol: opportunity.symbol.clone(),
                                side: maker_leg,
                                quantity: remaining,
                                limit_price: new_price,
                            })
                            .await
                        {
                            Ok(ack) => {
                                resting = ack;
                                resting_price = new_price;
                                edge_gone_streak = 0;
                                reprices += 1;
                            }
                            Err(error) => {
                                warn!(
                                    symbol = %opportunity.symbol,
                                    venue = %maker_id,
                                    ?error,
                                    "maker repost rejected; stopping chase and hedging fills"
                                );
                                // The old order is already cancelled+folded.
                                live = false;
                                break;
                            }
                        }
                    }
                }
            }
        }

        // Cancel any unfilled remainder and reconcile the live order's final count, a
        // fill can land in the same instant we cancel. If a reprice already cancelled
        // the last order (live == false) everything is in cum_* already.
        if live {
            let final_state = self
                .cancel_and_reconcile_maker_order(
                    &maker_exchange,
                    &opportunity.symbol,
                    &resting.order_id,
                )
                .await?;
            if final_state.filled_quantity > cur_filled {
                cur_filled = final_state.filled_quantity;
                if final_state.avg_price > Decimal::ZERO {
                    cur_avg = final_state.avg_price;
                }
            }
        }
        filled_qty = cum_filled + cur_filled;
        avg_fill_price = if filled_qty > Decimal::ZERO {
            (cum_notional + cur_filled * cur_avg) / filled_qty
        } else {
            avg_fill_price
        };

        if filled_qty <= Decimal::ZERO {
            return Ok(ExecuteOutcome::Skipped {
                opportunity,
                reason: "maker resting order expired with no fill".to_string(),
            });
        }

        let maker_ack = OrderAck {
            exchange: maker_id.clone(),
            symbol: opportunity.symbol.clone(),
            side: maker_leg,
            quantity: filled_qty,
            executed_price: avg_fill_price,
        };

        // Hedge the filled quantity aggressively (cross the book) - once the
        // maker leg fills we hold one-sided inventory and must flatten now,
        // so we can't risk a passive IOC that might miss.
        // A maker order can rest for seconds.  Do not submit its hedge using
        // the detection-time touch: use the newest cached top of book and
        // retain the detection price only as a fallback if the feed is absent.
        let hedge_guard = maker_hedge_breakeven_price(
            maker_leg,
            avg_fill_price,
            maker_fee_factor,
            hedge_fee_factor,
        );
        let hedge_price = clamp_hedge_to_maker_guard(
            aggressive_hedge_price(
                fresh_quote(
                    &hedge_exchange,
                    &opportunity.symbol,
                    opportunity.max_quote_age,
                )
                .map(|quote| hedge_touch(maker_leg, &quote))
                .unwrap_or(hedge_ref_price),
                hedge_side,
                opportunity.price_scale,
                &opportunity.symbol,
            ),
            hedge_side,
            hedge_guard,
        );
        let hedge_result = self
            .hedge_maker_fill(
                &hedge_exchange,
                &opportunity.symbol,
                hedge_side,
                filled_qty,
                hedge_price,
                opportunity.price_scale,
                hedge_guard,
            )
            .await;

        match hedge_result {
            MakerHedgeResult::Complete(hedge_ack) => {
                // Reframe into the (buy, sell) ordering the report expects.
                let (buy_ack, sell_ack) = match maker_leg {
                    Side::Buy => (maker_ack, hedge_ack),
                    Side::Sell => (hedge_ack, maker_ack),
                };
                // Net of fees, with the right rate per leg: the resting leg pays
                // the maker fee (often ~0 or a rebate - the whole reason this
                // path clears tighter spreads), the hedge leg pays the taker fee.
                let buy_fee = buy_ack.executed_price
                    * (Decimal::ONE
                        + buy_exchange_fee(maker_leg, maker_fee_factor, hedge_fee_factor));
                let sell_proceeds = sell_ack.executed_price
                    * (Decimal::ONE
                        - sell_exchange_fee(maker_leg, maker_fee_factor, hedge_fee_factor));
                // Net of gas: on the CEX↔DEX route the hedge leg is an on-chain
                // swap, so the fee-adjusted price ratio alone overstates what
                // the round trip actually returned.
                let realized_edge_bps = ((sell_proceeds / buy_fee) - Decimal::ONE) * dec!(10000)
                    - opportunity.gas_cost_bps;
                info!(
                    symbol = %opportunity.symbol,
                    maker_venue = %maker_id,
                    hedge_venue = %hedge_id,
                    maker_leg = ?maker_leg,
                    qty = %filled_qty,
                    realized_edge_bps = %realized_edge_bps,
                    "maker leg filled and hedged"
                );
                Ok(ExecuteOutcome::Report(ExecutionReport {
                    opportunity,
                    buy: buy_ack,
                    sell: sell_ack,
                    realized_edge_bps,
                    status: ExecutionStatus::Success,
                    failure_reason: None,
                }))
            }
            MakerHedgeResult::Partial { hedged, reason } => match maker_leg {
                // Long inventory on the maker (buy) venue goes to the held / resell path just
                // like a taker half-fill. Past the held cap, report the miss instead.
                Side::Buy => {
                    let residual = maker_ack.quantity - hedged.quantity;
                    if residual <= Decimal::ZERO {
                        return Err(anyhow!(
                            "CRITICAL: maker hedge reconciliation returned no residual but was not complete: {reason}"
                        ));
                    }
                    if self.held_cap_reached(&opportunity.symbol, maker_id) {
                        let snapshot = balance_snapshot_for(&maker_exchange, &opportunity.symbol)
                            .await
                            .unwrap_or_else(|| "unavailable".to_string());
                        return Err(anyhow!(
                            "maker-buy filled on {maker_id} but taker-sell hedge was incomplete ({}/{}) and held cap reached: {reason} | {snapshot}",
                            hedged.quantity,
                            maker_ack.quantity,
                        ));
                    }
                    Ok(ExecuteOutcome::Held {
                        opportunity,
                        buy: OrderAck {
                            quantity: residual,
                            ..maker_ack
                        },
                        reason: format!(
                            "maker-buy filled; taker-sell hedge covered {}/{} and {} remains held: {reason}",
                            hedged.quantity,
                            hedged.quantity + residual,
                            residual,
                        ),
                    })
                }
                // Short inventory: the resell loop only flattens longs, so we
                // can't auto-recover. Surface loudly for operator action.
                Side::Sell => {
                    let snapshot = balance_snapshot_for(&hedge_exchange, &opportunity.symbol)
                        .await
                        .unwrap_or_else(|| "unavailable".to_string());
                    Err(anyhow!(
                        "CRITICAL: maker-sell filled on {maker_id} but taker-buy hedge covered only {}/{} - short inventory is NOT auto-flattened: {reason} | hedge venue ({hedge_id}): {snapshot}",
                        hedged.quantity,
                        maker_ack.quantity,
                    ))
                }
            },
        }
    }

    /// Single-venue triangular execution: three sequential IOCs, each sized
    /// from the prior leg's *actual* fill (the partial-fill cascade). On a
    /// mid-cycle miss, the missed leg is retried once aggressively; if it still
    /// misses, whatever non-base inventory we're holding is unwound back to the
    /// base asset by reversing the prior legs (bounded to <=2 hops). If the
    /// unwind itself can't flatten, the position is surfaced as a loud failure
    /// for operator intervention.
    async fn execute_triangular(
        &self,
        opportunity: ArbOpportunity,
        venue_id: ExchangeId,
        legs: [crate::domain::TriangularLeg; 3],
    ) -> Result<ExecuteOutcome> {
        if opportunity.detected_at.elapsed() > opportunity.max_quote_age {
            return Ok(ExecuteOutcome::Stale);
        }
        let venue = self
            .exchanges
            .get(&venue_id)
            .ok_or_else(|| anyhow!("missing triangular venue adapter: {venue_id}"))?
            .clone();
        let price_scale = opportunity.price_scale;
        let slippage = opportunity.slippage_tolerance_bps;

        // --- Leg 1: fire with the pre-sized quantity. ---
        let leg0 = &legs[0];
        let leg0_limit = with_slippage(
            leg0.limit_price,
            leg0.side,
            slippage,
            price_scale,
            &leg0.symbol,
        );
        let leg0_ack = match venue
            .place_order(OrderRequest {
                symbol: leg0.symbol.clone(),
                side: leg0.side,
                quantity: opportunity.quantity,
                limit_price: leg0_limit,
            })
            .await
        {
            Ok(ack) => ack,
            Err(error) => {
                let msg = error.to_string();
                if msg.starts_with("STUCK_NEW: ") {
                    return Ok(ExecuteOutcome::Stale);
                }
                // Leg 1 miss is a clean no-position skip (nothing acquired yet).
                if is_iocs_zero_fill_miss(&msg) {
                    return Ok(ExecuteOutcome::Skipped {
                        opportunity,
                        reason: msg,
                    });
                }
                return Err(anyhow!("triangular leg1 ({}) failed: {error}", leg0.symbol));
            }
        };

        let base_in = triangular_leg_input_base(&leg0.symbol, leg0.side, &leg0_ack)
            .ok_or_else(|| anyhow!("triangular leg1 symbol not a pair: {}", leg0.symbol))?;
        let (mut held_asset, mut held_amount) =
            triangular_leg_output(&leg0.symbol, leg0.side, &leg0_ack)
                .ok_or_else(|| anyhow!("triangular leg1 symbol not a pair: {}", leg0.symbol))?;
        let mut acks: Vec<OrderAck> = vec![leg0_ack.clone()];

        // --- Legs 2 & 3: size from the running inventory. ---
        for i in 1..3 {
            let leg = &legs[i];
            let raw_qty = triangular_leg_order_qty(
                &leg.symbol,
                leg.side,
                &held_asset,
                held_amount,
                leg.limit_price,
            );
            let qty = raw_qty
                .map(|q| round_qty_down(q, &leg.symbol))
                .unwrap_or_default();
            if qty <= Decimal::ZERO {
                let reason = format!(
                    "triangular leg{} ({}) un-sizable from held {} {}",
                    i + 1,
                    leg.symbol,
                    held_amount,
                    held_asset
                );
                return self
                    .triangular_unwind(
                        &venue,
                        opportunity,
                        &legs,
                        i,
                        &held_asset,
                        held_amount,
                        leg0_ack,
                        reason,
                    )
                    .await;
            }
            let limit = with_slippage(
                leg.limit_price,
                leg.side,
                slippage,
                price_scale,
                &leg.symbol,
            );
            let ack = match venue
                .place_order(OrderRequest {
                    symbol: leg.symbol.clone(),
                    side: leg.side,
                    quantity: qty,
                    limit_price: limit,
                })
                .await
            {
                Ok(ack) => ack,
                Err(_) => {
                    // Retry once, crossing deeper, before giving up on the leg.
                    let aggressive =
                        aggressive_hedge_price(leg.limit_price, leg.side, price_scale, &leg.symbol);
                    match venue
                        .place_order(OrderRequest {
                            symbol: leg.symbol.clone(),
                            side: leg.side,
                            quantity: qty,
                            limit_price: aggressive,
                        })
                        .await
                    {
                        Ok(ack) => ack,
                        Err(error) => {
                            let reason = format!(
                                "triangular leg{} ({}) missed even aggressively: {error}",
                                i + 1,
                                leg.symbol
                            );
                            return self
                                .triangular_unwind(
                                    &venue,
                                    opportunity,
                                    &legs,
                                    i,
                                    &held_asset,
                                    held_amount,
                                    leg0_ack,
                                    reason,
                                )
                                .await;
                        }
                    }
                }
            };
            let (next_asset, next_amount) = triangular_leg_output(&leg.symbol, leg.side, &ack)
                .ok_or_else(|| {
                    anyhow!("triangular leg{} symbol not a pair: {}", i + 1, leg.symbol)
                })?;
            held_asset = next_asset;
            held_amount = next_amount;
            acks.push(ack);
        }

        // All three legs filled - the cycle closed back to the base asset. The
        // raw cycle return is gross; each of the three legs paid a taker fee, so
        // subtract 3*taker to get the edge actually realized.
        let gross_edge_bps = if base_in > Decimal::ZERO {
            ((held_amount / base_in) - Decimal::ONE) * dec!(10000)
        } else {
            Decimal::ZERO
        };
        let realized_edge_bps = gross_edge_bps - dec!(3) * venue.fees().taker_bps;
        let leg2_ack = acks[2].clone();
        Ok(ExecuteOutcome::Report(ExecutionReport {
            opportunity,
            buy: leg0_ack,
            sell: leg2_ack,
            realized_edge_bps,
            status: ExecutionStatus::Success,
            failure_reason: None,
        }))
    }

    /// Flatten a stuck triangular position by reversing the already-filled legs
    /// (from `failed_leg - 1` down to leg 0) with aggressive IOCs, returning to
    /// the base asset. Reports the unwound cycle as `BuyOnlyHedged` (the edge
    /// was lost). If a reverse leg can't fill, the position is left and surfaced
    /// as a hard error so the operator is alerted.
    #[allow(clippy::too_many_arguments)]
    async fn triangular_unwind(
        &self,
        venue: &Arc<dyn Venue>,
        opportunity: ArbOpportunity,
        legs: &[crate::domain::TriangularLeg; 3],
        failed_leg: usize,
        held_asset: &str,
        held_amount: Decimal,
        leg0_ack: OrderAck,
        reason: String,
    ) -> Result<ExecuteOutcome> {
        let price_scale = opportunity.price_scale;
        let mut cur_asset = held_asset.to_string();
        let mut cur_amount = held_amount;

        for j in (0..failed_leg).rev() {
            let leg = &legs[j];
            // Reverse the leg: opposite side, crossing aggressively to flatten.
            let rev_side = match leg.side {
                Side::Buy => Side::Sell,
                Side::Sell => Side::Buy,
            };
            let qty = triangular_leg_order_qty(
                &leg.symbol,
                rev_side,
                &cur_asset,
                cur_amount,
                leg.limit_price,
            )
            .map(|q| round_qty_down(q, &leg.symbol))
            .unwrap_or_default();
            if qty <= Decimal::ZERO {
                return Err(anyhow!(
                    "{reason}; unwind of leg{} ({}) un-sizable - STUCK holding {} {} on {}",
                    j + 1,
                    leg.symbol,
                    cur_amount,
                    cur_asset,
                    opportunity.buy_exchange
                ));
            }
            let limit = aggressive_hedge_price(leg.limit_price, rev_side, price_scale, &leg.symbol);
            match venue
                .place_order(OrderRequest {
                    symbol: leg.symbol.clone(),
                    side: rev_side,
                    quantity: qty,
                    limit_price: limit,
                })
                .await
            {
                Ok(ack) => {
                    let (next_asset, next_amount) =
                        triangular_leg_output(&leg.symbol, rev_side, &ack).ok_or_else(|| {
                            anyhow!(
                                "triangular unwind leg{} symbol not a pair: {}",
                                j + 1,
                                leg.symbol
                            )
                        })?;
                    cur_asset = next_asset;
                    cur_amount = next_amount;
                }
                Err(error) => {
                    return Err(anyhow!(
                        "{reason}; unwind of leg{} ({}) failed: {error} - STUCK holding {} {} on {}",
                        j + 1,
                        leg.symbol,
                        cur_amount,
                        cur_asset,
                        opportunity.buy_exchange
                    ));
                }
            }
        }

        // Flattened back to base (or close to it). Report the lost-edge unwind.
        warn!(
            symbol = %opportunity.symbol,
            venue = %opportunity.buy_exchange,
            failed_leg = failed_leg + 1,
            "triangular cycle unwound to base after a mid-cycle miss (edge lost)"
        );
        let leg0_clone = leg0_ack.clone();
        Ok(ExecuteOutcome::Report(ExecutionReport {
            opportunity,
            buy: leg0_ack,
            sell: leg0_clone,
            realized_edge_bps: Decimal::ZERO,
            status: ExecutionStatus::BuyOnlyHedged,
            failure_reason: Some(reason),
        }))
    }

    async fn hedge_failed_leg(
        &self,
        exchange: &Arc<dyn Venue>,
        filled: &OrderAck,
        hedge_side: Side,
        price_scale: u32,
        symbol: &Symbol,
    ) -> Result<OrderAck> {
        // The family-scaled cross (see aggressive_hedge_price) can produce a price
        // with many decimals, so it MUST be rounded to the venue's tickSize like any
        // primary order. Otherwise Binance rejects with -1111 and we're left holding
        // directional inventory we can't flatten.
        let hedge_price =
            aggressive_hedge_price(filled.executed_price, hedge_side, price_scale, symbol);
        match self
            .hedge_maker_fill(
                exchange,
                &filled.symbol,
                hedge_side,
                filled.quantity,
                hedge_price,
                price_scale,
                Decimal::ZERO,
            )
            .await
        {
            MakerHedgeResult::Complete(ack) => Ok(ack),
            MakerHedgeResult::Partial { hedged, reason } => Err(anyhow!(
                "CRITICAL: emergency hedge covered only {}/{}: {reason}",
                hedged.quantity,
                filled.quantity,
            )),
        }
    }

    /// A cancel acknowledgement alone is not proof that a maker order can no
    /// longer fill. Reconcile to a terminal state before we repost, classify a
    /// skip, or submit the hedge. Otherwise a transient cancel failure can
    /// leave two live maker orders or create inventory after a "skipped" run.
    async fn cancel_and_reconcile_maker_order(
        &self,
        exchange: &Arc<dyn Venue>,
        symbol: &Symbol,
        order_id: &str,
    ) -> Result<OrderState> {
        const ATTEMPTS: usize = 5;
        for attempt in 1..=ATTEMPTS {
            if let Err(error) = exchange.cancel_resting_order(symbol, order_id).await {
                warn!(%symbol, %order_id, attempt, ?error, "maker cancel failed; reconciling before proceeding");
            }
            match exchange.poll_order(symbol, order_id).await {
                Ok(state) if state.lifecycle != OrderLifecycle::Open => {
                    return Ok(state);
                }
                Ok(_) => {
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
                Err(error) => {
                    warn!(%symbol, %order_id, attempt, ?error, "maker state reconciliation failed");
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
            }
        }
        Err(anyhow!(
            "CRITICAL: could not confirm maker order {order_id} is closed; refusing to repost or hedge against uncertain exposure"
        ))
    }

    /// IOC acknowledgements may contain a positive *partial* fill. Keep
    /// submitting only the unhedged remainder and never report success unless
    /// the maker fill is fully offset.
    async fn hedge_maker_fill(
        &self,
        exchange: &Arc<dyn Venue>,
        symbol: &Symbol,
        side: Side,
        quantity: Decimal,
        first_price: Decimal,
        price_scale: u32,
        price_guard: Decimal,
    ) -> MakerHedgeResult {
        const ATTEMPTS: usize = 3;
        let mut hedged = Decimal::ZERO;
        let mut notional = Decimal::ZERO;
        let mut price = first_price;
        for attempt in 1..=ATTEMPTS {
            let remaining = quantity - hedged;
            if remaining <= Decimal::ZERO {
                break;
            }
            match exchange
                .place_order(OrderRequest {
                    symbol: symbol.clone(),
                    side,
                    quantity: remaining,
                    limit_price: price,
                })
                .await
            {
                Ok(ack) => {
                    if ack.quantity <= Decimal::ZERO || ack.quantity > remaining {
                        return MakerHedgeResult::Partial {
                            hedged: OrderAck {
                                exchange: ack.exchange,
                                symbol: symbol.clone(),
                                side,
                                quantity: hedged,
                                executed_price: if hedged > Decimal::ZERO {
                                    notional / hedged
                                } else {
                                    Decimal::ZERO
                                },
                            },
                            reason: format!(
                                "invalid hedge acknowledgement quantity {} for remaining {}",
                                ack.quantity, remaining
                            ),
                        };
                    }
                    hedged += ack.quantity;
                    notional += ack.quantity * ack.executed_price;
                    if hedged >= quantity {
                        return MakerHedgeResult::Complete(OrderAck {
                            exchange: ack.exchange,
                            symbol: symbol.clone(),
                            side,
                            quantity: hedged,
                            executed_price: notional / hedged,
                        });
                    }
                    let touch = fresh_quote(exchange, symbol, Duration::from_secs(2))
                        .map(|quote| hedge_touch_for_side(side, &quote))
                        .unwrap_or(ack.executed_price);
                    price = clamp_hedge_to_maker_guard(
                        aggressive_hedge_price(touch, side, price_scale, symbol),
                        side,
                        price_guard,
                    );
                    warn!(%symbol, attempt, filled = %hedged, target = %quantity, "maker hedge partially filled; retrying residual immediately");
                }
                Err(error) => {
                    return MakerHedgeResult::Partial {
                        hedged: OrderAck {
                            exchange: exchange.id().clone(),
                            symbol: symbol.clone(),
                            side,
                            quantity: hedged,
                            executed_price: if hedged > Decimal::ZERO {
                                notional / hedged
                            } else {
                                Decimal::ZERO
                            },
                        },
                        reason: format!(
                            "hedge filled {hedged}/{quantity} before retry {attempt} failed: {error}"
                        ),
                    };
                }
            }
        }
        MakerHedgeResult::Partial {
            hedged: OrderAck {
                exchange: exchange.id().clone(),
                symbol: symbol.clone(),
                side,
                quantity: hedged,
                executed_price: if hedged > Decimal::ZERO {
                    notional / hedged
                } else {
                    Decimal::ZERO
                },
            },
            reason: format!(
                "hedge remained partial after {ATTEMPTS} IOC attempts: hedged {hedged}/{quantity}"
            ),
        }
    }
}

/// Removes the per-market working-order marker on every return path, including
/// exchange errors and task cancellation.
struct ActiveGridEntryGuard<'a> {
    active: &'a std::sync::Mutex<HashSet<(Symbol, ExchangeId)>>,
    key: (Symbol, ExchangeId),
}

impl Drop for ActiveGridEntryGuard<'_> {
    fn drop(&mut self) {
        if let Ok(mut active) = self.active.lock() {
            active.remove(&self.key);
        }
    }
}

enum MakerHedgeResult {
    Complete(OrderAck),
    Partial { hedged: OrderAck, reason: String },
}

struct ExecutionOutcome {
    opportunity: ArbOpportunity,
    reservation: Reservation,
    result: Result<ExecuteOutcome>,
}

/// Output of `execute()`. Distinguishes a real attempt (with a report) from
/// (a) a clean pre-flight abort (`Stale`, no feedback emitted at all),
/// (b) a real attempt that didn't fill because the IOC didn't cross
/// (`Skipped`, visible in the activity log but not counted as a failure),
/// and (c) a half-fill where we opted to hold the bought asset rather
/// than hedge (`Held`, also visible but not counted as a failure).
enum ExecuteOutcome {
    Report(ExecutionReport),
    Stale,
    Skipped {
        opportunity: ArbOpportunity,
        reason: String,
    },
    Held {
        opportunity: ArbOpportunity,
        buy: OrderAck,
        reason: String,
    },
}

/// True when an error string looks like a real IOC zero-fill miss (order
/// placed and accepted by the venue, IOC didn't cross before
/// Canceled/Expired). Used to reclassify these from Failed to Skipped so
/// the dashboard tells the operator "market moved" instead of "bot broke".
fn is_iocs_zero_fill_miss(msg: &str) -> bool {
    msg.contains("status=Canceled") || msg.contains("status=Expired")
}

/// Reason an opportunity was rejected before reaching the place_order call.
/// Carries the right context to shape the feedback record so dashboards can
/// distinguish "the bot couldn't place this" (Failed) from "the bot
/// deliberately didn't place this" (rejected).
enum Gate {
    Live(&'static str),
    Risk(RiskRejection),
}

/// See [`ExecutionEngine::report_gate`].
const GATE_REPORT_INTERVAL: Duration = Duration::from_secs(30);

impl Gate {
    fn reason(&self) -> &'static str {
        match self {
            Gate::Live(reason) => reason,
            Gate::Risk(rejection) => rejection.as_str(),
        }
    }

    fn emit_feedback(
        self,
        opportunity: &ArbOpportunity,
        feedback_tx: &mpsc::Sender<ExecutionFeedback>,
    ) {
        let reason = self.reason();
        warn!(
            symbol = %opportunity.symbol,
            buy_exchange = %opportunity.buy_exchange,
            sell_exchange = %opportunity.sell_exchange,
            reason,
            "rejected opportunity before execution"
        );
        let trade = TradeDetails {
            opportunity_id: opportunity.db_id,
            buy_price: opportunity.buy_price,
            sell_price: opportunity.sell_price,
            buy_executed_price: None,
            sell_executed_price: None,
            quantity: opportunity.quantity,
            expected_edge_bps: opportunity.net_edge_bps,
            buy_fee_bps: opportunity.buy_fee_bps,
            sell_fee_bps: opportunity.sell_fee_bps,
            // Tagged so scoring and the attempt counters skip it: nothing was
            // placed, so the route was never tested. See `is_risk_gate_rejection`.
            failure_reason: Some(format!("{RISK_GATE_PREFIX} {reason}")),
        };
        let _ = feedback_tx.try_send(ExecutionFeedback {
            path: path_key(opportunity),
            status: ExecutionStatus::Failed,
            realized_edge_bps: None,
            trade,
        });
    }
}

/// Decide whether a resting maker order should be repriced (chased) and to
/// what price. Returns `Some(new_price)` when the maker venue's touch has run
/// at least `reprice_ticks` past `resting_price` (the book left us stranded
/// behind the queue) AND hedging at the fresh price still clears both fees;
/// `None` otherwise. The new price leans `improve_ticks` back inside the touch
/// for queue priority and is capped so it can never cross the maker venue's own
/// spread (which post-only would reject). Pure so the price math + guards can
/// be unit-tested without the async order lifecycle.
#[allow(clippy::too_many_arguments)]
fn maker_reprice_target(
    maker_leg: Side,
    maker_bid: Decimal,
    maker_ask: Decimal,
    hedge_bid: Decimal,
    hedge_ask: Decimal,
    resting_price: Decimal,
    tick: Decimal,
    improve_ticks: u32,
    reprice_ticks: u32,
    maker_fee_factor: Decimal,
    hedge_fee_factor: Decimal,
) -> Option<Decimal> {
    if reprice_ticks == 0 {
        return None;
    }
    let improve = tick * Decimal::from(improve_ticks);
    let threshold = tick * Decimal::from(reprice_ticks);
    match maker_leg {
        // A resting buy chases the bid up; never reaching the maker ask.
        Side::Buy => {
            let p = (maker_bid + improve).min(maker_ask - tick).max(maker_bid);
            let chase = p >= resting_price + threshold;
            let edge_ok = maker_hedge_clears_edge(
                maker_leg,
                p,
                hedge_bid,
                maker_fee_factor,
                hedge_fee_factor,
                Decimal::ZERO,
            );
            (chase && edge_ok).then_some(p)
        }
        // A resting sell chases the ask down; never reaching the maker bid.
        Side::Sell => {
            let p = (maker_ask - improve).max(maker_bid + tick).min(maker_ask);
            let chase = p <= resting_price - threshold;
            let edge_ok = maker_hedge_clears_edge(
                maker_leg,
                p,
                hedge_ask,
                maker_fee_factor,
                hedge_fee_factor,
                Decimal::ZERO,
            );
            (chase && edge_ok).then_some(p)
        }
    }
}

/// Return the hedge-side touch relevant to a maker order.
fn hedge_touch(maker_leg: Side, quote: &crate::domain::Quote) -> Decimal {
    match maker_leg {
        Side::Buy => quote.best_bid,
        Side::Sell => quote.best_ask,
    }
}

/// Whether a maker fill plus its taker hedge reaches `required_edge_factor`.
///
/// Uses actual cash flows rather than an additive-bps approximation: a buy
/// costs `price * (1 + fee)` and a sell pays `price * (1 - fee)`.
fn maker_hedge_clears_edge(
    maker_leg: Side,
    maker_price: Decimal,
    hedge_price: Decimal,
    maker_fee_factor: Decimal,
    hedge_fee_factor: Decimal,
    required_edge_factor: Decimal,
) -> bool {
    if maker_price <= Decimal::ZERO || hedge_price <= Decimal::ZERO {
        return false;
    }
    match maker_leg {
        Side::Buy => {
            hedge_price * (Decimal::ONE - hedge_fee_factor)
                >= maker_price
                    * (Decimal::ONE + maker_fee_factor)
                    * (Decimal::ONE + required_edge_factor)
        }
        Side::Sell => {
            maker_price * (Decimal::ONE - maker_fee_factor)
                >= hedge_price
                    * (Decimal::ONE + hedge_fee_factor)
                    * (Decimal::ONE + required_edge_factor)
        }
    }
}

/// Worst acceptable hedge price for a maker fill. This is deliberately a
/// break-even guard rather than a generic slippage amount: once inventory is
/// acquired, an IOC must not turn an already-validated maker edge into a
/// guaranteed loss merely because the generic crossing cushion is wide.
fn maker_hedge_breakeven_price(
    maker_leg: Side,
    maker_price: Decimal,
    maker_fee_factor: Decimal,
    hedge_fee_factor: Decimal,
) -> Decimal {
    match maker_leg {
        Side::Buy => {
            let denominator = Decimal::ONE - hedge_fee_factor;
            if denominator <= Decimal::ZERO {
                Decimal::ZERO
            } else {
                maker_price * (Decimal::ONE + maker_fee_factor) / denominator
            }
        }
        Side::Sell => {
            let denominator = Decimal::ONE + hedge_fee_factor;
            if denominator <= Decimal::ZERO {
                Decimal::ZERO
            } else {
                maker_price * (Decimal::ONE - maker_fee_factor) / denominator
            }
        }
    }
}

fn clamp_hedge_to_maker_guard(price: Decimal, hedge_side: Side, guard: Decimal) -> Decimal {
    if guard <= Decimal::ZERO {
        return price;
    }
    match hedge_side {
        // Selling the maker-bought asset below this loses money.
        Side::Sell => price.max(guard),
        // Buying back a maker sale above this loses money.
        Side::Buy => price.min(guard),
    }
}

/// Map the maker/hedge rates back to the canonical buy/sell report order.
fn buy_exchange_fee(
    maker_leg: Side,
    maker_fee_factor: Decimal,
    hedge_fee_factor: Decimal,
) -> Decimal {
    match maker_leg {
        Side::Buy => maker_fee_factor,
        Side::Sell => hedge_fee_factor,
    }
}

fn sell_exchange_fee(
    maker_leg: Side,
    maker_fee_factor: Decimal,
    hedge_fee_factor: Decimal,
) -> Decimal {
    match maker_leg {
        Side::Buy => hedge_fee_factor,
        Side::Sell => maker_fee_factor,
    }
}

fn aggressive_hedge_price(
    price: Decimal,
    side: Side,
    price_scale: u32,
    symbol: &Symbol,
) -> Decimal {
    use rust_decimal::RoundingStrategy;
    // How far to cross scales with the symbol's liquidity family (3x its cushion
    // floor, clamped to [10, 50] bps) rather than a flat 50. On a tight stable or
    // major book 50 bps is several times the whole spread, a giveaway on every
    // stranded-leg flatten.
    let cross_bps =
        (crate::config::min_slippage_cushion_bps(&symbol.0) * dec!(3)).clamp(dec!(10), dec!(50));
    let cross_factor = cross_bps / dec!(10_000);
    let unrounded = match side {
        Side::Buy => price * (Decimal::ONE + cross_factor),
        Side::Sell => price * (Decimal::ONE - cross_factor),
    };
    // Same rounding rationale as `with_slippage`. Direction: a hedge BUY
    // rounds UP (we want to cross higher), a hedge SELL rounds DOWN.
    let strategy = match side {
        Side::Buy => RoundingStrategy::ToPositiveInfinity,
        Side::Sell => RoundingStrategy::ToNegativeInfinity,
    };
    let effective_scale = price_scale.min(crate::config::venue_max_price_scale(&symbol.0));
    unrounded.round_dp_with_strategy(effective_scale, strategy)
}

/// Maker prices must be valid ticks too. Round away from crossing the book:
/// bids down and asks up. This is deliberately different from an aggressive
/// IOC, whose rounding goes toward execution.
fn round_maker_price(price: Decimal, side: Side, price_scale: u32, symbol: &Symbol) -> Decimal {
    use rust_decimal::RoundingStrategy;
    let scale = price_scale.min(crate::config::venue_max_price_scale(&symbol.0));
    let strategy = match side {
        Side::Buy => RoundingStrategy::ToNegativeInfinity,
        Side::Sell => RoundingStrategy::ToPositiveInfinity,
    };
    price.round_dp_with_strategy(scale, strategy)
}

/// Cached quotes are useful only while they are fresh. The maker path can rest
/// for seconds, so accepting an old hedge quote turns its edge guard into a
/// false guarantee.
fn fresh_quote(
    exchange: &Arc<dyn Venue>,
    symbol: &Symbol,
    max_age: Duration,
) -> Option<crate::domain::Quote> {
    let quote = exchange.latest_quote(symbol)?;
    (quote.observed_at.elapsed() <= max_age
        && quote.best_bid > Decimal::ZERO
        && quote.best_ask > Decimal::ZERO
        && quote.best_bid < quote.best_ask)
        .then_some(quote)
}

fn hedge_touch_for_side(side: Side, quote: &crate::domain::Quote) -> Decimal {
    match side {
        Side::Buy => quote.best_ask,
        Side::Sell => quote.best_bid,
    }
}

/// Best-effort balance snapshot for a single venue. Used to enrich failure
/// messages so the operator can immediately tell whether an order rejection
/// was caused by missing inventory. Returns `None` on timeout/error so
/// callers can fall back to the raw venue error message alone.
async fn balance_snapshot_for(exchange: &Arc<dyn Venue>, symbol: &Symbol) -> Option<String> {
    let balances = timeout(Duration::from_millis(500), exchange.balances())
        .await
        .ok()?
        .ok()?;
    let (base, quote) = symbol.0.split_once('/')?;
    let lookup = |asset: &str| -> String {
        balances
            .iter()
            .find(|b| b.asset.eq_ignore_ascii_case(asset))
            .map(|b| format!("{asset}={}", b.free))
            .unwrap_or_else(|| format!("{asset}=0"))
    };
    Some(format!("{}, {}", lookup(base), lookup(quote)))
}

/// Concurrently snapshot balances on both legs' venues and format them as
/// a single suffix appended to a failure message. The snapshot is taken
/// *after* the rejection so the values reflect the state the venue was
/// looking at when it rejected.
/// Fail-closed prefunding check used before any order that could otherwise
/// create one-sided exposure.
async fn require_free_balance(
    exchange: &Arc<dyn Venue>,
    asset: &str,
    required: Decimal,
) -> Result<()> {
    let balances = timeout(Duration::from_millis(750), exchange.balances())
        .await
        .map_err(|_| anyhow!("balance check timed out"))??;
    let free = balances
        .iter()
        .find(|balance| balance.asset.eq_ignore_ascii_case(asset))
        .map(|balance| balance.free)
        .unwrap_or(Decimal::ZERO);
    anyhow::ensure!(
        free >= required,
        "insufficient {asset} balance: required {required}, free {free}"
    );
    Ok(())
}

async fn dual_balance_snapshot(
    buy: &Arc<dyn Venue>,
    sell: &Arc<dyn Venue>,
    symbol: &Symbol,
    buy_id: &ExchangeId,
    sell_id: &ExchangeId,
) -> String {
    let (buy_snap, sell_snap) = tokio::join!(
        balance_snapshot_for(buy, symbol),
        balance_snapshot_for(sell, symbol),
    );
    let buy_part = buy_snap.unwrap_or_else(|| "unavailable".to_string());
    let sell_part = sell_snap.unwrap_or_else(|| "unavailable".to_string());
    format!(" | Buy venue ({buy_id}): {buy_part} | Sell venue ({sell_id}): {sell_part}")
}

/// Shifts the limit price into the book by `bps` so the IOC order still
/// crosses if the quote moves a few ticks against us before the order lands,
/// then rounds to the venue's tick precision. Buy legs price up and round
/// up; sell legs price down and round down - directional rounding keeps the
/// cushion intact instead of eroding it back toward the quoted top-of-book.
/// Without the rounding step, slippage multiplication produces fractional
/// prices that violate Binance's PRICE_FILTER (`-1111: too much precision`).
fn with_slippage(
    price: Decimal,
    side: Side,
    bps: Decimal,
    price_scale: u32,
    symbol: &Symbol,
) -> Decimal {
    use rust_decimal::RoundingStrategy;
    let unrounded = if bps <= Decimal::ZERO {
        price
    } else {
        let factor = bps / dec!(10000);
        match side {
            Side::Buy => price * (Decimal::ONE + factor),
            Side::Sell => price * (Decimal::ONE - factor),
        }
    };
    let strategy = match side {
        Side::Buy => RoundingStrategy::ToPositiveInfinity,
        Side::Sell => RoundingStrategy::ToNegativeInfinity,
    };
    // Defensive cap: a stale bot profile can carry a price_scale higher than the
    // venue accepts for this symbol, which Binance rejects with -1111 even after
    // rounding.
    let effective_scale = price_scale.min(crate::config::venue_max_price_scale(&symbol.0));
    unrounded.round_dp_with_strategy(effective_scale, strategy)
}

fn path_key(opportunity: &ArbOpportunity) -> PathKey {
    PathKey {
        symbol: opportunity.symbol.clone(),
        buy_exchange: opportunity.buy_exchange.clone(),
        sell_exchange: opportunity.sell_exchange.clone(),
    }
}

/// Split a pair symbol `"ETH/BTC"` into `(base, quote)` = `("ETH","BTC")`.
fn triangular_split(symbol: &Symbol) -> Option<(String, String)> {
    let raw = &symbol.0;
    let idx = raw.find('/')?;
    let base = raw[..idx].to_string();
    let quote = raw[idx + 1..].to_string();
    if base.is_empty() || quote.is_empty() {
        return None;
    }
    Some((base, quote))
}

/// `(output_asset, output_amount)` a triangular leg produces after it fills:
/// a Buy on B/Q yields B (the filled base qty); a Sell on B/Q yields Q
/// (filled qty x fill price).
fn triangular_leg_output(symbol: &Symbol, side: Side, ack: &OrderAck) -> Option<(String, Decimal)> {
    let (base, quote) = triangular_split(symbol)?;
    Some(match side {
        Side::Buy => (base, ack.quantity),
        Side::Sell => (quote, ack.quantity * ack.executed_price),
    })
}

/// The base-asset amount a leg *consumes* as input - used to size leg 1's input
/// for the realized cycle-edge calc. A Buy on B/Q spends Q (qty x price); a
/// Sell on B/Q spends B (qty).
fn triangular_leg_input_base(symbol: &Symbol, side: Side, ack: &OrderAck) -> Option<Decimal> {
    triangular_split(symbol)?;
    Some(match side {
        Side::Buy => ack.quantity * ack.executed_price,
        Side::Sell => ack.quantity,
    })
}

/// Order quantity (in the pair's base units) for a leg given the asset/amount
/// currently held. `None` when the held asset isn't what the leg must spend.
fn triangular_leg_order_qty(
    symbol: &Symbol,
    side: Side,
    held_asset: &str,
    held_amount: Decimal,
    price: Decimal,
) -> Option<Decimal> {
    let (base, quote) = triangular_split(symbol)?;
    match side {
        Side::Buy => {
            if held_asset != quote || price <= Decimal::ZERO {
                return None;
            }
            Some(held_amount / price)
        }
        Side::Sell => {
            if held_asset != base {
                return None;
            }
            Some(held_amount)
        }
    }
}

/// Pure core of the held-position exit decision: given the position's prices,
/// age, and the `HoldExitConfig`, decide whether to exit, at what limit, and
/// for how much. Side-effect-free and book-free (the one live-book input,
/// `reverse_edge`, is precomputed by the caller) so it can be unit-tested
/// exhaustively. With every `HoldExitConfig` flag off it reduces exactly to the
/// original behaviour: exit at breakeven, else only when the flat stop-loss or
/// max-hold-age backstop trips.
#[allow(clippy::too_many_arguments)]
fn plan_held_exit(
    symbol: &Symbol,
    buy_price: Decimal,
    breakeven: Decimal,
    fresh_bid: Decimal,
    quantity: Decimal,
    held_secs: u64,
    max_hold_secs: u64,
    flat_stop_bps: Decimal,
    hold_exit: &crate::config::HoldExitConfig,
    reverse_edge: bool,
) -> Option<HeldExitPlan> {
    use rust_decimal::RoundingStrategy;
    let price_scale = crate::config::venue_max_price_scale(&symbol.0);

    // Effective stop distance: family-aware when enabled, else the flat
    // configured value. A 0 distance disables the stop entirely.
    let stop_bps = if hold_exit.volatility_aware_stop {
        crate::config::hold_stop_loss_bps_for(&symbol.0)
    } else {
        flat_stop_bps
    };
    let stop_floor = if stop_bps > Decimal::ZERO {
        Some(buy_price * (Decimal::ONE - stop_bps / dec!(10000)))
    } else {
        None
    };

    // Time-decayed target: slide breakeven -> stop floor as the position ages
    // over `max_hold_secs`. Only active when enabled *and* there's an age
    // horizon. Whole-second resolution keeps the math integer-deterministic.
    let decayed_target = if hold_exit.decay_to_stop && max_hold_secs > 0 {
        let frac = (Decimal::from(held_secs) / Decimal::from(max_hold_secs)).min(Decimal::ONE);
        let floor = stop_floor.unwrap_or(breakeven);
        Some(breakeven - (breakeven - floor) * frac)
    } else {
        None
    };

    // Pick the exit, best outcome first. Voluntary exits (the first three) only
    // fire at/above their price floors; the two backstops fire on adverse
    // price / elapsed time.
    let kind = if fresh_bid >= breakeven {
        HeldExitKind::Breakeven
    } else if decayed_target.is_some_and(|t| fresh_bid >= t) {
        HeldExitKind::DecayedTarget
    } else if reverse_edge && stop_floor.map_or(true, |f| fresh_bid > f) {
        // Netting may exit below breakeven, but never below the hard stop -
        // the stop's job is to bound the loss regardless.
        HeldExitKind::ReverseArb
    } else if stop_floor.is_some_and(|f| fresh_bid <= f) {
        HeldExitKind::StopLoss
    } else if max_hold_secs > 0 && held_secs >= max_hold_secs {
        HeldExitKind::MaxAge
    } else {
        return None; // nothing tripped - keep holding
    };

    // A breakeven exit prices the IOC at breakeven (rounded up) so a bid that
    // ticks down on arrival simply doesn't fill. Every other exit has to get out,
    // so it prices a few bps under the live bid (rounded down).
    let sell_limit = if kind == HeldExitKind::Breakeven {
        breakeven.round_dp_with_strategy(price_scale, RoundingStrategy::ToPositiveInfinity)
    } else {
        (fresh_bid * (Decimal::ONE - dec!(5) / dec!(10000)))
            .round_dp_with_strategy(price_scale, RoundingStrategy::ToNegativeInfinity)
    };

    // Forced exits dump the whole remainder; voluntary exits may sell one ladder
    // tranche. Never strand a remainder below the venue's minimum order value, so
    // a tranche that would leave dust sells the whole position.
    let sell_quantity = if kind.is_forced() || hold_exit.ladder_tranches <= 1 {
        quantity
    } else {
        let qscale = crate::config::venue_max_quantity_scale(&symbol.0);
        let tranche = (quantity / Decimal::from(hold_exit.ladder_tranches))
            .round_dp_with_strategy(qscale, RoundingStrategy::ToZero);
        let remainder = quantity - tranche;
        let min_notional = crate::config::venue_min_notional_quote(&symbol.0);
        if tranche <= Decimal::ZERO || remainder * fresh_bid < min_notional {
            quantity
        } else {
            tranche
        }
    };

    Some(HeldExitPlan {
        kind,
        sell_limit,
        quantity: sell_quantity,
    })
}

/// Round an order quantity DOWN to the venue family's max quantity scale, so a
/// division-derived size can't be rejected for excess precision.
fn round_qty_down(qty: Decimal, symbol: &Symbol) -> Decimal {
    use rust_decimal::RoundingStrategy;
    let scale = crate::config::venue_max_quantity_scale(&symbol.0);
    qty.round_dp_with_strategy(scale, RoundingStrategy::ToZero)
}

#[cfg(test)]
mod slippage_tests {
    use super::*;
    use rust_decimal::Decimal;
    use rust_decimal_macros::dec;
    use std::str::FromStr;

    #[test]
    fn triangular_cascade_sizes_each_leg_from_prior_fill() {
        // Leg 1: Buy BTC/USDT @ 100, filled 0.01 BTC -> hold 0.01 BTC; input 1 USDT.
        let leg1 = OrderAck {
            exchange: ExchangeId::new("binance"),
            symbol: Symbol::new("BTC/USDT"),
            side: Side::Buy,
            quantity: dec!(0.01),
            executed_price: dec!(100),
        };
        let (asset, amount) =
            triangular_leg_output(&Symbol::new("BTC/USDT"), Side::Buy, &leg1).unwrap();
        assert_eq!(asset, "BTC");
        assert_eq!(amount, dec!(0.01));
        assert_eq!(
            triangular_leg_input_base(&Symbol::new("BTC/USDT"), Side::Buy, &leg1).unwrap(),
            dec!(1)
        );

        // Leg 2: Buy ETH/BTC @ 0.05 spending the 0.01 BTC -> order qty = 0.2 ETH.
        let qty2 = triangular_leg_order_qty(
            &Symbol::new("ETH/BTC"),
            Side::Buy,
            &asset,
            amount,
            dec!(0.05),
        )
        .unwrap();
        assert_eq!(qty2, dec!(0.2));

        // Leg 3: Sell ETH/USDT - holding 0.2 ETH, order qty = 0.2 (base units).
        let leg2 = OrderAck {
            exchange: ExchangeId::new("binance"),
            symbol: Symbol::new("ETH/BTC"),
            side: Side::Buy,
            quantity: dec!(0.2),
            executed_price: dec!(0.05),
        };
        let (asset3, amount3) =
            triangular_leg_output(&Symbol::new("ETH/BTC"), Side::Buy, &leg2).unwrap();
        assert_eq!(asset3, "ETH");
        let qty3 = triangular_leg_order_qty(
            &Symbol::new("ETH/USDT"),
            Side::Sell,
            &asset3,
            amount3,
            dec!(5),
        )
        .unwrap();
        assert_eq!(qty3, dec!(0.2));

        // A Sell leg can't be sized when we hold the quote asset, not the base.
        assert!(
            triangular_leg_order_qty(
                &Symbol::new("ETH/USDT"),
                Side::Sell,
                "USDT",
                dec!(1),
                dec!(5)
            )
            .is_none()
        );
    }

    #[test]
    fn buy_rounds_up_to_price_scale_and_stringifies_at_that_scale() {
        // ETH/USDT at $2262.00, 5 bps slippage, tick=0.01 (price_scale=2):
        // 2263.131 rounds up to 2263.14. More than 2 decimal places would trip
        // Binance -1111.
        let result = with_slippage(
            Decimal::from_str("2262.00").unwrap(),
            Side::Buy,
            dec!(5),
            2,
            &Symbol::new("ETH/USDT"),
        );
        let s = result.to_string();
        let decimals = s.split('.').nth(1).map(|d| d.len()).unwrap_or(0);
        assert!(
            decimals <= 2,
            "with_slippage produced {s} ({decimals} decimals) - exceeds price_scale=2"
        );
        assert_eq!(s, "2263.14");
    }

    #[test]
    fn buy_with_subtick_input_still_rounds_to_price_scale() {
        // Some venues quote with sub-tick precision (e.g. 2262.345).
        // Slippage multiplication doesn't change that - rounding does.
        let result = with_slippage(
            Decimal::from_str("2262.345").unwrap(),
            Side::Buy,
            dec!(5),
            2,
            &Symbol::new("ETH/USDT"),
        );
        let s = result.to_string();
        let decimals = s.split('.').nth(1).map(|d| d.len()).unwrap_or(0);
        assert!(decimals <= 2, "got {s} with {decimals} decimals");
    }

    #[test]
    fn sell_rounds_down_to_price_scale() {
        let result = with_slippage(
            Decimal::from_str("2270.00").unwrap(),
            Side::Sell,
            dec!(5),
            2,
            &Symbol::new("ETH/USDT"),
        );
        let s = result.to_string();
        let decimals = s.split('.').nth(1).map(|d| d.len()).unwrap_or(0);
        assert!(decimals <= 2, "got {s} with {decimals} decimals");
    }

    #[test]
    fn zero_bps_still_rounds_to_price_scale() {
        // Even when slippage is 0, the bare price might have more decimals
        // than the venue accepts (a venue quote at 2262.34567 must still be
        // truncated to the venue's tick precision before sending).
        let result = with_slippage(
            Decimal::from_str("2262.34567").unwrap(),
            Side::Buy,
            dec!(0),
            2,
            &Symbol::new("ETH/USDT"),
        );
        let s = result.to_string();
        let decimals = s.split('.').nth(1).map(|d| d.len()).unwrap_or(0);
        assert!(decimals <= 2, "got {s} with {decimals} decimals");
    }

    // --- maker repricing (order-chasing) decision -------------------------

    // Symbol at price_scale 4 -> tick = 0.0001. Fees ~0 to keep the edge guard
    // out of the way unless a test exercises it.
    const TICK: Decimal = dec!(0.0001);

    #[test]
    fn aggressive_hedge_cross_scales_with_liquidity_family() {
        // Stables: 3 bps floor -> 10 bps minimum cross (the old flat 50 bps
        // gave away ~5x a whole stable spread on every forced flatten).
        assert_eq!(
            aggressive_hedge_price(dec!(1.0000), Side::Sell, 4, &Symbol::new("USDC/USDT")),
            dec!(0.9990)
        );
        assert_eq!(
            aggressive_hedge_price(dec!(1.0000), Side::Buy, 4, &Symbol::new("USDC/USDT")),
            dec!(1.0010)
        );
        // Majors: 8 bps floor -> 24 bps cross.
        assert_eq!(
            aggressive_hedge_price(dec!(100000), Side::Sell, 2, &Symbol::new("BTC/USDT")),
            dec!(99760)
        );
        // Thin alts keep the old 50 bps worst case (20 x 3 = 60, clamped).
        assert_eq!(
            aggressive_hedge_price(dec!(10.00), Side::Sell, 2, &Symbol::new("TIA/USDT")),
            dec!(9.95)
        );
    }

    #[test]
    fn maker_price_rounding_stays_passive() {
        let symbol = Symbol::new("USDC/USDT");
        assert_eq!(
            round_maker_price(dec!(1.00009), Side::Buy, 4, &symbol),
            dec!(1.0000)
        );
        assert_eq!(
            round_maker_price(dec!(1.00001), Side::Sell, 4, &symbol),
            dec!(1.0001)
        );
    }

    #[test]
    fn reprice_disabled_never_chases() {
        // reprice_ticks = 0 -> always None even with a big move.
        let out = maker_reprice_target(
            Side::Buy,
            dec!(1.0100), // maker_bid moved way up
            dec!(1.0110),
            dec!(1.0150), // hedge clears easily
            dec!(1.0160),
            dec!(1.0000), // we're resting far below
            TICK,
            1,
            0,
            dec!(0),
            dec!(0),
        );
        assert_eq!(out, None);
    }

    #[test]
    fn reprice_buy_chases_up_when_touch_runs_away() {
        // Touch climbed from our 1.0000 rest to 1.0010; threshold 2 ticks is
        // cleared, edge clears, so we chase to bid + 1 improve tick = 1.0011,
        // capped below the ask (1.0020 - tick = 1.0019).
        let out = maker_reprice_target(
            Side::Buy,
            dec!(1.0010),
            dec!(1.0020),
            dec!(1.0050), // hedge bid clears 1.0011 + fees
            dec!(1.0060),
            dec!(1.0000),
            TICK,
            1,
            2,
            dec!(0),
            dec!(0),
        );
        assert_eq!(out, Some(dec!(1.0011)));
    }

    #[test]
    fn reprice_holds_when_move_below_threshold() {
        // The improvement tick cancels out of p - resting_price, so the chase is gated
        // on the raw touch move. Here the order rests at the improved touch and the
        // bid hasn't moved, so the prospective price is 1 tick from rest: no chase.
        let out = maker_reprice_target(
            Side::Buy,
            dec!(1.0001),
            dec!(1.0011),
            dec!(1.0050),
            dec!(1.0060),
            dec!(1.0002), // resting at the previously-improved touch
            TICK,
            1,
            2,
            dec!(0),
            dec!(0),
        );
        assert_eq!(out, None);
    }

    #[test]
    fn reprice_blocked_when_edge_no_longer_clears() {
        // The maker touch ran up past threshold, but the hedge bid can't cover
        // the new price + fees -> we must NOT chase into a loss.
        let out = maker_reprice_target(
            Side::Buy,
            dec!(1.0010),
            dec!(1.0020),
            dec!(1.0009), // hedge bid below our prospective 1.0011 rest
            dec!(1.0019),
            dec!(1.0000),
            TICK,
            1,
            2,
            dec!(0),
            dec!(0),
        );
        assert_eq!(out, None);
    }

    #[test]
    fn reprice_sell_chases_down_and_respects_fees() {
        // Resting ask at 1.0100; the maker ask dropped to 1.0080. Chase down to
        // ask - 1 improve tick = 1.0079, but only if the hedge buy still comes
        // in under it net of fees.
        let out = maker_reprice_target(
            Side::Sell,
            dec!(1.0070),
            dec!(1.0080),
            dec!(1.0040), // hedge ask well under 1.0079 -> edge holds
            dec!(1.0050),
            dec!(1.0100),
            TICK,
            1,
            2,
            dec!(0),
            dec!(0),
        );
        assert_eq!(out, Some(dec!(1.0079)));
    }

    #[test]
    fn maker_edge_guard_uses_the_real_maker_and_taker_cash_flows() {
        // A 0-maker / 5-bps-taker route breaks even only above 1.00050, not
        // at the raw maker price.  This is the guard used while an order
        // rests, so an apparent spread cannot turn into a fee loss on fill.
        assert!(!maker_hedge_clears_edge(
            Side::Buy,
            dec!(1.00000),
            dec!(1.00050),
            dec!(0),
            dec!(0.0005),
            dec!(0),
        ));
        assert!(maker_hedge_clears_edge(
            Side::Buy,
            dec!(1.00000),
            dec!(1.00051),
            dec!(0),
            dec!(0.0005),
            dec!(0),
        ));
    }

    #[test]
    fn maker_edge_guard_accounts_for_a_maker_rebate() {
        // A rebate lowers the break-even hedge price and must not be thrown
        // away by an additive "two taker fees" approximation.
        assert!(maker_hedge_clears_edge(
            Side::Buy,
            dec!(1.00000),
            dec!(1.00031),
            dec!(-0.0002),
            dec!(0.0005),
            dec!(0),
        ));
    }

    #[test]
    fn reprice_improvement_capped_below_the_ask() {
        // A 5-tick improvement would cross into/over the ask; it's capped at
        // ask - 1 tick so the repost stays a valid post-only maker.
        let out = maker_reprice_target(
            Side::Buy,
            dec!(1.0010),
            dec!(1.0012), // ask only 2 ticks above the bid
            dec!(1.0050),
            dec!(1.0060),
            dec!(1.0000),
            TICK,
            5, // would push to 1.0015 uncapped
            2,
            dec!(0),
            dec!(0),
        );
        // Capped at ask - tick = 1.0011.
        assert_eq!(out, Some(dec!(1.0011)));
    }

    // ---- held-position exit decision (plan_held_exit) ----

    use crate::config::HoldExitConfig;

    // A thin alt: family stop = 30 bps, qty scale = 4. buy=100 -> breakeven 101.
    fn alt() -> Symbol {
        Symbol::new("TIA/USDT")
    }

    #[test]
    fn all_options_off_reduces_to_breakeven_or_backstop() {
        let cfg = HoldExitConfig::default();
        let plan = |bid: Decimal, held: u64| {
            plan_held_exit(
                &alt(),
                dec!(100),
                dec!(101),
                bid,
                dec!(1),
                held,
                0,
                dec!(50),
                &cfg,
                false,
            )
        };
        // Recovered to breakeven -> profitable exit, whole position.
        let p = plan(dec!(101), 0).expect("breakeven exit");
        assert_eq!(p.kind, HeldExitKind::Breakeven);
        assert_eq!(p.quantity, dec!(1));
        // Below breakeven, no stop, no age horizon -> keep holding.
        assert!(plan(dec!(100), 0).is_none());
        // Flat 50 bps stop: floor = 99.5. A bid below it forces the stop exit.
        assert_eq!(plan(dec!(99.4), 0).unwrap().kind, HeldExitKind::StopLoss);
    }

    #[test]
    fn max_age_forces_exit_even_when_underwater() {
        let cfg = HoldExitConfig::default();
        // 10s horizon, held 10s, bid above the stop floor but below breakeven.
        let p = plan_held_exit(
            &alt(),
            dec!(100),
            dec!(101),
            dec!(99.8),
            dec!(1),
            10,
            10,
            dec!(50),
            &cfg,
            false,
        )
        .expect("max-age exit");
        assert_eq!(p.kind, HeldExitKind::MaxAge);
    }

    /// The horizon `decide_held_exit` hands grid inventory. A stablecoin bought
    /// at a support wall is waiting for a resistance the pair revisits on its
    /// own schedule, and an hour is not that schedule — dumping it on the clock
    /// sells into whatever bid exists at minute sixty and calls the difference
    /// a strategy. The stop-loss still bounds the downside, on the pair
    /// genuinely breaking rather than on time passing.
    #[test]
    fn a_zero_horizon_keeps_waiting_where_max_age_would_have_dumped() {
        let cfg = HoldExitConfig::default();
        // Identical to the case above in every respect but the horizon.
        let waiting = plan_held_exit(
            &alt(),
            dec!(100),
            dec!(101),
            dec!(99.8),
            dec!(1),
            10,
            0,
            dec!(50),
            &cfg,
            false,
        );
        assert!(
            waiting.is_none(),
            "grid inventory above its stop must keep waiting for resistance"
        );
        // The stop is untouched by the exemption: a real break still cuts.
        let broken = plan_held_exit(
            &alt(),
            dec!(100),
            dec!(101),
            dec!(99.4),
            dec!(1),
            10,
            0,
            dec!(50),
            &cfg,
            false,
        )
        .expect("a genuine break must still stop out");
        assert_eq!(broken.kind, HeldExitKind::StopLoss);
    }

    #[test]
    fn decay_target_exits_at_controlled_loss_as_it_ages() {
        let cfg = HoldExitConfig {
            decay_to_stop: true,
            ..Default::default()
        };
        // buy=100, breakeven=101, flat stop 50 -> floor 99.5, horizon 100s.
        let plan = |bid: Decimal, held: u64| {
            plan_held_exit(
                &alt(),
                dec!(100),
                dec!(101),
                bid,
                dec!(1),
                held,
                100,
                dec!(50),
                &cfg,
                false,
            )
        };
        // Fresh (held=0): target == breakeven 101, so a 100 bid still waits.
        assert!(plan(dec!(100), 0).is_none());
        // Half-aged: target = 101 - (101-99.5)*0.5 = 100.25.
        assert!(plan(dec!(100.2), 50).is_none()); // just below target
        assert_eq!(
            plan(dec!(100.3), 50).unwrap().kind,
            HeldExitKind::DecayedTarget
        );
        // Fully aged: target == floor 99.5 -> a 99.6 bid exits short of breakeven.
        assert_eq!(
            plan(dec!(99.6), 100).unwrap().kind,
            HeldExitKind::DecayedTarget
        );
    }

    #[test]
    fn volatility_aware_stop_cuts_thin_alts_sooner_than_flat() {
        let flat = HoldExitConfig::default();
        let vol = HoldExitConfig {
            volatility_aware_stop: true,
            ..Default::default()
        };
        // bid 99.6: flat 50bps floor = 99.5 (no stop), family 30bps floor = 99.7
        // (stop trips). Same inputs, different outcome - the whole point.
        let args = |cfg: &HoldExitConfig| {
            plan_held_exit(
                &alt(),
                dec!(100),
                dec!(101),
                dec!(99.6),
                dec!(1),
                0,
                0,
                dec!(50),
                cfg,
                false,
            )
        };
        assert!(
            args(&flat).is_none(),
            "flat 50bps stop should not trip at 99.6"
        );
        assert_eq!(args(&vol).unwrap().kind, HeldExitKind::StopLoss);
    }

    #[test]
    fn reverse_arb_netting_exits_below_breakeven_only_above_the_stop() {
        let cfg = HoldExitConfig {
            reverse_arb_netting: true,
            ..Default::default()
        };
        // Below breakeven, above the flat stop floor (99.5), reverse edge present.
        let p = plan_held_exit(
            &alt(),
            dec!(100),
            dec!(101),
            dec!(100),
            dec!(1),
            0,
            0,
            dec!(50),
            &cfg,
            true,
        )
        .expect("reverse-arb exit");
        assert_eq!(p.kind, HeldExitKind::ReverseArb);
        // Same bid, no reverse edge -> keep holding.
        assert!(
            plan_held_exit(
                &alt(),
                dec!(100),
                dec!(101),
                dec!(100),
                dec!(1),
                0,
                0,
                dec!(50),
                &cfg,
                false
            )
            .is_none()
        );
        // Below the stop floor, the stop wins even with a reverse edge present.
        assert_eq!(
            plan_held_exit(
                &alt(),
                dec!(100),
                dec!(101),
                dec!(99.4),
                dec!(1),
                0,
                0,
                dec!(50),
                &cfg,
                true
            )
            .unwrap()
            .kind,
            HeldExitKind::StopLoss
        );
    }

    #[test]
    fn ladder_sells_a_tranche_on_voluntary_exit_but_dumps_whole_on_backstop() {
        let cfg = HoldExitConfig {
            ladder_tranches: 4,
            ..Default::default()
        };
        // Voluntary breakeven exit of 100 units -> one quarter tranche.
        let p = plan_held_exit(
            &alt(),
            dec!(100),
            dec!(101),
            dec!(101),
            dec!(100),
            0,
            0,
            dec!(50),
            &cfg,
            false,
        )
        .unwrap();
        assert_eq!(p.kind, HeldExitKind::Breakeven);
        assert_eq!(p.quantity, dec!(25));
        // Forced stop exit ignores laddering - dump the whole remainder.
        let s = plan_held_exit(
            &alt(),
            dec!(100),
            dec!(101),
            dec!(99.4),
            dec!(100),
            0,
            0,
            dec!(50),
            &cfg,
            false,
        )
        .unwrap();
        assert_eq!(s.kind, HeldExitKind::StopLoss);
        assert_eq!(s.quantity, dec!(100));
        // Tranche that would strand sub-min-notional dust -> sell the whole lot.
        // qty 0.06 -> tranche 0.015, remainder 0.045 x 101 ~ $4.5 < $5 min -> full.
        let dust = plan_held_exit(
            &alt(),
            dec!(100),
            dec!(101),
            dec!(101),
            dec!(0.06),
            0,
            0,
            dec!(50),
            &cfg,
            false,
        )
        .unwrap();
        assert_eq!(dust.quantity, dec!(0.06));
    }
}

#[cfg(test)]
mod maker_exit_tests {
    use super::*;
    use crate::domain::{Balance, MarketEvent, RestingOrderAck, TradingFees};
    use crate::risk::{RiskConfig, RiskController};
    use async_trait::async_trait;
    use std::sync::Mutex as StdMutex;

    /// Venue that records what the maker exit asked it to do and replays a
    /// scripted order state, so the exit's decisions can be asserted without a
    /// live exchange.
    struct RestingVenue {
        id: ExchangeId,
        fees: TradingFees,
        symbols: Vec<Symbol>,
        /// State `poll_order` returns.
        state: StdMutex<OrderState>,
        /// Set when `place_resting_order` should refuse, as a venue does when
        /// a post-only price would cross the book.
        refuse_post: bool,
        posted: StdMutex<Vec<Decimal>>,
        cancelled: StdMutex<usize>,
        taker_orders: StdMutex<usize>,
    }

    impl RestingVenue {
        fn new(state: OrderState, refuse_post: bool) -> Arc<Self> {
            Arc::new(Self {
                id: ExchangeId::new("venue"),
                fees: TradingFees {
                    maker_bps: Decimal::ZERO,
                    taker_bps: dec!(10),
                },
                symbols: vec![Symbol::new("PYUSD/USDT")],
                state: StdMutex::new(state),
                refuse_post,
                posted: StdMutex::new(Vec::new()),
                cancelled: StdMutex::new(0),
                taker_orders: StdMutex::new(0),
            })
        }
    }

    #[async_trait]
    impl Venue for RestingVenue {
        fn id(&self) -> &ExchangeId {
            &self.id
        }
        fn fees(&self) -> &TradingFees {
            &self.fees
        }
        fn symbols(&self) -> &[Symbol] {
            &self.symbols
        }
        async fn stream_quotes(&self, _tx: mpsc::Sender<MarketEvent>) -> Result<()> {
            Ok(())
        }
        async fn place_order(&self, _order: OrderRequest) -> Result<OrderAck> {
            *self.taker_orders.lock().unwrap() += 1;
            Err(anyhow!("taker path not scripted in this test"))
        }
        async fn balances(&self) -> Result<Vec<Balance>> {
            Ok(vec![])
        }
        async fn place_resting_order(&self, order: OrderRequest) -> Result<RestingOrderAck> {
            if self.refuse_post {
                return Err(anyhow!("post-only would cross the book"));
            }
            self.posted.lock().unwrap().push(order.limit_price);
            Ok(RestingOrderAck {
                exchange: self.id.clone(),
                order_id: "resting-1".to_string(),
            })
        }
        async fn poll_order(&self, _symbol: &Symbol, _order_id: &str) -> Result<OrderState> {
            Ok(self.state.lock().unwrap().clone())
        }
        async fn cancel_resting_order(&self, _symbol: &Symbol, _order_id: &str) -> Result<()> {
            *self.cancelled.lock().unwrap() += 1;
            Ok(())
        }
    }

    fn engine(
        venue: Arc<RestingVenue>,
        hold_exit: crate::config::HoldExitConfig,
    ) -> ExecutionEngine {
        ExecutionEngine::new(
            vec![venue],
            1,
            Arc::new(RiskController::new(RiskConfig::default())),
            LiveModeDecision::AllTestnet,
            true,
            true,
            dec!(2),
            false,
            10,
            3600,
            dec!(100),
            1500,
            Decimal::ZERO,
            2,
            1,
            0,
        )
        .with_hold_exit_config(hold_exit)
    }

    fn grid_position() -> HeldPosition {
        HeldPosition {
            symbol: Symbol::new("PYUSD/USDT"),
            venue: ExchangeId::new("venue"),
            quantity: dec!(100),
            buy_executed_price: dec!(0.9950),
            // Grid entries carry the *maker* rate, so a rested exit charges
            // the maker rate on both legs.
            venue_fee_bps: Decimal::ZERO,
            price_scale: 4,
            opportunity_db_id: None,
            expected_edge_bps: dec!(20),
            target_exit_price: dec!(0.9989),
            strategy: HeldStrategy::StablecoinRepeg,
            held_since_ms: 0,
            held_at: std::time::Instant::now(),
            resting_exit: None,
        }
    }

    fn maker_exit_on() -> crate::config::HoldExitConfig {
        crate::config::HoldExitConfig {
            stablecoin_maker_exit: true,
            stablecoin_maker_exit_max_age_secs: 900,
            ..Default::default()
        }
    }

    fn open() -> OrderState {
        OrderState {
            lifecycle: OrderLifecycle::Open,
            filled_quantity: Decimal::ZERO,
            avg_price: Decimal::ZERO,
        }
    }

    #[tokio::test]
    async fn it_rests_the_exit_at_the_grid_wall_target() {
        let venue = RestingVenue::new(open(), false);
        let engine = engine(Arc::clone(&venue), maker_exit_on());
        let pos = grid_position();
        engine.record_held(pos.clone());
        let (tx, _rx) = mpsc::channel(4);

        let outcome = engine.service_maker_exit(&pos, 0, false, &tx).await;
        assert_eq!(outcome, MakerExitOutcome::Working);
        // The wall target, not the bid.
        assert_eq!(*venue.posted.lock().unwrap(), vec![dec!(0.9989)]);
        assert_eq!(*venue.taker_orders.lock().unwrap(), 0);
        // Journaled, so a restart can adopt it rather than losing the order.
        let snapshot = engine.held_positions_snapshot();
        assert_eq!(
            snapshot[0].resting_exit_order_id.as_deref(),
            Some("resting-1")
        );
    }

    #[tokio::test]
    async fn a_filled_resting_exit_is_booked_at_the_maker_rate() {
        let venue = RestingVenue::new(
            OrderState {
                lifecycle: OrderLifecycle::Filled,
                filled_quantity: dec!(100),
                avg_price: dec!(0.9989),
            },
            false,
        );
        let engine = engine(Arc::clone(&venue), maker_exit_on());
        let mut pos = grid_position();
        pos.resting_exit = Some(RestingExit {
            order_id: "resting-1".to_string(),
            price: dec!(0.9989),
            quantity: dec!(100),
        });
        engine.record_held(pos.clone());
        let (tx, mut rx) = mpsc::channel(4);

        let outcome = engine.service_maker_exit(&pos, 0, false, &tx).await;
        assert_eq!(outcome, MakerExitOutcome::Resolved);
        assert!(engine.held_positions_snapshot().is_empty());
        let feedback = rx.try_recv().expect("a fill should report");
        // 39 bps of gross move, and with a zero maker rate on both legs that
        // is also the realized edge - the point of resting the exit.
        assert!(matches!(feedback.status, ExecutionStatus::Success));
        assert_eq!(feedback.trade.sell_fee_bps, Decimal::ZERO);
        assert!(
            feedback
                .trade
                .failure_reason
                .as_deref()
                .unwrap()
                .contains("held position")
        );
    }

    #[tokio::test]
    async fn a_backstop_cancels_the_resting_exit_and_falls_through_to_taking() {
        let venue = RestingVenue::new(open(), false);
        let engine = engine(Arc::clone(&venue), maker_exit_on());
        let mut pos = grid_position();
        pos.resting_exit = Some(RestingExit {
            order_id: "resting-1".to_string(),
            price: dec!(0.9989),
            quantity: dec!(100),
        });
        engine.record_held(pos.clone());
        let (tx, _rx) = mpsc::channel(4);

        let outcome = engine.service_maker_exit(&pos, 0, true, &tx).await;
        assert_eq!(outcome, MakerExitOutcome::NotApplicable);
        assert_eq!(*venue.cancelled.lock().unwrap(), 1);
        // Inventory is released, so the stop can actually sell it.
        assert!(
            engine.held_positions_snapshot()[0]
                .resting_exit_order_id
                .is_none()
        );
    }

    #[tokio::test]
    async fn the_maker_budget_expiring_returns_the_position_to_the_taker_path() {
        let venue = RestingVenue::new(open(), false);
        let mut config = maker_exit_on();
        config.stablecoin_maker_exit_max_age_secs = 1;
        let engine = engine(Arc::clone(&venue), config);
        let mut pos = grid_position();
        pos.held_at = std::time::Instant::now() - Duration::from_secs(5);
        engine.record_held(pos.clone());
        let (tx, _rx) = mpsc::channel(4);

        let outcome = engine.service_maker_exit(&pos, 0, false, &tx).await;
        assert_eq!(outcome, MakerExitOutcome::NotApplicable);
        assert!(venue.posted.lock().unwrap().is_empty(), "budget was spent");
    }

    #[tokio::test]
    async fn a_post_only_rejection_means_the_bid_is_already_there() {
        let venue = RestingVenue::new(open(), true);
        let engine = engine(Arc::clone(&venue), maker_exit_on());
        let pos = grid_position();
        engine.record_held(pos.clone());
        let (tx, _rx) = mpsc::channel(4);

        // Nothing to wait for: take the bid on this same scan.
        let outcome = engine.service_maker_exit(&pos, 0, false, &tx).await;
        assert_eq!(outcome, MakerExitOutcome::NotApplicable);
    }

    #[tokio::test]
    async fn volatile_inventory_never_rests_an_exit() {
        let venue = RestingVenue::new(open(), false);
        let engine = engine(Arc::clone(&venue), maker_exit_on());
        let mut pos = grid_position();
        pos.strategy = HeldStrategy::VolatileMeanReversion;
        engine.record_held(pos.clone());
        let (tx, _rx) = mpsc::channel(4);

        let outcome = engine.service_maker_exit(&pos, 0, false, &tx).await;
        assert_eq!(outcome, MakerExitOutcome::NotApplicable);
        assert!(venue.posted.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn an_order_left_by_a_disabled_strategy_is_still_retired() {
        // The flag was turned off while an order was working. It must be
        // cancelled, not orphaned on the venue. Stated explicitly rather than
        // leaning on the default, which is now on.
        let venue = RestingVenue::new(open(), false);
        let engine = engine(
            Arc::clone(&venue),
            crate::config::HoldExitConfig {
                stablecoin_maker_exit: false,
                ..crate::config::HoldExitConfig::default()
            },
        );
        let mut pos = grid_position();
        pos.resting_exit = Some(RestingExit {
            order_id: "resting-1".to_string(),
            price: dec!(0.9989),
            quantity: dec!(100),
        });
        engine.record_held(pos.clone());
        let (tx, _rx) = mpsc::channel(4);

        let outcome = engine.service_maker_exit(&pos, 0, false, &tx).await;
        assert_eq!(outcome, MakerExitOutcome::NotApplicable);
        assert_eq!(*venue.cancelled.lock().unwrap(), 1);
    }

    /// Exercise the actual journal boundary: public rows are the serialized
    /// representation written by app.rs, while a fresh engine owns the
    /// reconstructed private position.  In particular, inventory backing a
    /// live maker order is locked (and therefore absent from `free` balances),
    /// so recovery must adopt the order before attempting balance
    /// reconciliation.
    #[tokio::test]
    async fn a_journaled_grid_position_round_trips_across_an_engine_restart() {
        let venue = RestingVenue::new(open(), false);
        let before = engine(Arc::clone(&venue), maker_exit_on());
        let mut position = grid_position();
        position.held_since_ms = 1_723_456_789_000;
        position.resting_exit = Some(RestingExit {
            order_id: "resting-across-restart".to_string(),
            price: dec!(0.9989),
            quantity: dec!(100),
        });
        before.record_held(position);
        let journal_rows = before.held_positions_snapshot();

        // Simulate a process restart: no in-memory state is shared with the
        // new engine; only the journal's public representation crosses over.
        let after = engine(Arc::clone(&venue), maker_exit_on());
        assert_eq!(after.restore_held_positions(journal_rows).await, 1);

        let restored = after.held_positions_snapshot();
        assert_eq!(restored.len(), 1);
        assert_eq!(restored[0].symbol, "PYUSD/USDT");
        assert_eq!(restored[0].venue, "venue");
        assert_eq!(restored[0].quantity, dec!(100));
        assert_eq!(restored[0].buy_executed_price, dec!(0.9950));
        assert_eq!(restored[0].target_exit_price, dec!(0.9989));
        assert_eq!(restored[0].held_since_ms, 1_723_456_789_000);
        assert_eq!(
            restored[0].resting_exit_order_id.as_deref(),
            Some("resting-across-restart")
        );
        assert_eq!(restored[0].resting_exit_price, Some(dec!(0.9989)));
        assert_eq!(restored[0].resting_exit_quantity, Some(dec!(100)));
    }

    /// Unlike the pure `plan_held_exit` tests, this starts with a real engine
    /// configuration and proves the stablecoin-specific horizon is the value
    /// wired into the runtime decision (rather than the volatile one-hour
    /// horizon stored on the engine).
    #[test]
    fn stablecoin_max_hold_reaches_the_runtime_exit_decision() {
        let venue = RestingVenue::new(open(), false);
        let hold_exit = crate::config::HoldExitConfig {
            stablecoin_max_hold_secs: 1,
            ..Default::default()
        };
        let engine = engine(venue, hold_exit);
        let mut position = grid_position();
        position.held_at = std::time::Instant::now() - Duration::from_secs(2);

        let plan = engine
            .decide_held_exit(&position, dec!(0.9970))
            .expect("stablecoin max-hold should force an underwater exit");
        assert_eq!(plan.kind, HeldExitKind::MaxAge);
        assert_eq!(plan.quantity, dec!(100));
    }
}

/// End-to-end round trip for the stablecoin grid, driven by an order book
/// captured from MEXC's live TUSD/USDT market.
///
/// Every other test in this file exercises one decision in isolation. None of
/// them ever ran [`ExecutionEngine::execute_stablecoin_grid`], so nothing proved
/// the pieces compose: that the selector's prices survive into a posted order,
/// that a fill becomes held inventory carrying the right exit target, and that
/// the resell loop then sells it. A strategy that is correct in five places and
/// never completes a cycle is not a working strategy.
#[cfg(test)]
mod grid_round_trip_tests {
    use super::*;
    use crate::domain::{
        Balance, BookLevel, MarketEvent, OrderBookSnapshot, Quote, RestingOrderAck, TradingFees,
    };
    use crate::risk::{RiskConfig, RiskController};
    use async_trait::async_trait;
    use std::sync::Mutex as StdMutex;

    /// Captured from MEXC's TUSD/USDT book. Real depth matters here: the shape
    /// of a genuine stablecoin book - a thin touch backed by very large walls a
    /// few ticks behind it - is exactly what the wall selector keys off, and it
    /// is not what anyone writes by hand.
    const BIDS: &[(&str, &str)] = &[
        ("0.9990", "124238.00"),
        ("0.9989", "1200.00"),
        ("0.9988", "2416.00"),
        ("0.9987", "1337.60"),
        ("0.9986", "110.00"),
        ("0.9985", "102296.70"),
        ("0.9980", "110000.00"),
        ("0.9978", "2553.62"),
        ("0.9977", "110110.00"),
        ("0.9975", "349006.87"),
        ("0.9971", "80.00"),
        ("0.9970", "298720.20"),
        ("0.9966", "80.00"),
        ("0.9965", "46283.64"),
        ("0.9964", "800.00"),
        ("0.9963", "800.00"),
        ("0.9962", "800.00"),
        ("0.9960", "46949.60"),
        ("0.9959", "80.00"),
        ("0.9941", "9.00"),
        ("0.9909", "11203.39"),
        ("0.9907", "13070.62"),
        ("0.9905", "14937.86"),
        ("0.9903", "16805.09"),
        ("0.9901", "18672.32"),
        ("0.9899", "11203.39"),
        ("0.9897", "13070.62"),
        ("0.9895", "14937.86"),
        ("0.9893", "16805.09"),
        ("0.9891", "18672.32"),
        ("0.9571", "2.09"),
        ("0.8978", "158.87"),
        ("0.7198", "169.71"),
        ("0.7000", "773.76"),
        ("0.5200", "1851.74"),
        ("0.3390", "13.29"),
        ("0.3383", "10888.30"),
        ("0.1183", "45644.95"),
        ("0.0011", "10000.00"),
        ("0.0010", "1000.00"),
        ("0.0001", "10100.00"),
    ];
    const ASKS: &[(&str, &str)] = &[
        ("0.9991", "1333.00"),
        ("0.9992", "3318.00"),
        ("0.9993", "7695.00"),
        ("0.9994", "1320.00"),
        ("0.9995", "1320.00"),
        ("0.9999", "3433.10"),
        ("1.0000", "179756.50"),
        ("1.0001", "2500.00"),
        ("1.0002", "941.60"),
        ("1.0004", "2121.30"),
        ("1.0005", "388.80"),
        ("1.0006", "1975.70"),
        ("1.0007", "389.60"),
        ("1.0008", "384.00"),
        ("1.0009", "132.80"),
        ("1.0033", "22.40"),
        ("1.0040", "1550.40"),
        ("1.0047", "22.40"),
        ("1.0049", "25.60"),
        ("1.0100", "88.53"),
        ("1.0106", "103.29"),
        ("1.0112", "118.04"),
        ("1.0118", "98.63"),
        ("1.0124", "147.55"),
        ("1.0130", "88.53"),
        ("1.0136", "103.29"),
        ("1.0142", "118.04"),
        ("1.0148", "132.80"),
        ("1.0154", "147.55"),
        ("1.0188", "47.85"),
        ("1.0388", "47.86"),
        ("1.0696", "35.02"),
        ("1.0906", "35.02"),
        ("1.7965", "4.32"),
        ("1.9400", "5.39"),
        ("56.9730", "0.20"),
        ("79.5130", "0.29"),
        ("749.3650", "1.00"),
        ("942.7563", "0.32"),
        ("967.3450", "1.00"),
        ("1000.0000", "1.00"),
        ("7349.5000", "1.00"),
        ("10000.0000", "1.00"),
        ("64739.0000", "1.00"),
        ("100000.0000", "1.00"),
        ("567342.0000", "1.00"),
        ("1000000.0000", "1.00"),
    ];

    fn levels(raw: &[(&str, &str)]) -> Vec<BookLevel> {
        raw.iter()
            .map(|(price, quantity)| BookLevel {
                price: price.parse().expect("price"),
                quantity: quantity.parse().expect("quantity"),
            })
            .collect()
    }

    /// A venue that actually completes the cycle: it holds the captured book,
    /// fills the resting entry, and records the exit order it is sent.
    struct GridVenue {
        id: ExchangeId,
        fees: TradingFees,
        symbols: Vec<Symbol>,
        /// What `poll_order` reports for the resting entry.
        entry_state: StdMutex<OrderState>,
        /// Drives the exit scan; moved up once the position is held.
        bid: StdMutex<Decimal>,
        posted_bids: StdMutex<Vec<Decimal>>,
        taker_sells: StdMutex<Vec<(Decimal, Decimal)>>,
        /// Whether this adapter has an L2 depth endpoint at all - the real
        /// difference between KuCoin/MEXC and Bybit/Binance in `exchanges/`.
        has_depth: bool,
    }

    impl GridVenue {
        fn new(entry_state: OrderState, bid: Decimal) -> Arc<Self> {
            Arc::new(Self {
                id: ExchangeId::new("mexc"),
                fees: TradingFees {
                    maker_bps: Decimal::ZERO,
                    taker_bps: dec!(5),
                },
                symbols: vec![Symbol::new("TUSD/USDT")],
                entry_state: StdMutex::new(entry_state),
                bid: StdMutex::new(bid),
                posted_bids: StdMutex::new(Vec::new()),
                taker_sells: StdMutex::new(Vec::new()),
                has_depth: true,
            })
        }

        /// An adapter that never got a depth endpoint written for it - the
        /// state KuCoin and MEXC are actually in.
        fn without_depth() -> Arc<Self> {
            Arc::new(Self {
                id: ExchangeId::new("mexc"),
                fees: TradingFees {
                    maker_bps: Decimal::ZERO,
                    taker_bps: dec!(5),
                },
                symbols: vec![Symbol::new("TUSD/USDT")],
                entry_state: StdMutex::new(OrderState {
                    lifecycle: OrderLifecycle::Filled,
                    filled_quantity: dec!(100),
                    avg_price: dec!(0.9986),
                }),
                bid: StdMutex::new(dec!(0.9990)),
                posted_bids: StdMutex::new(Vec::new()),
                taker_sells: StdMutex::new(Vec::new()),
                has_depth: false,
            })
        }
    }

    #[async_trait]
    impl Venue for GridVenue {
        fn id(&self) -> &ExchangeId {
            &self.id
        }
        fn fees(&self) -> &TradingFees {
            &self.fees
        }
        fn symbols(&self) -> &[Symbol] {
            &self.symbols
        }
        async fn stream_quotes(&self, _tx: mpsc::Sender<MarketEvent>) -> Result<()> {
            Ok(())
        }
        fn latest_quote(&self, symbol: &Symbol) -> Option<Quote> {
            let bid = *self.bid.lock().unwrap();
            Some(Quote {
                exchange: self.id.clone(),
                symbol: symbol.clone(),
                best_bid: bid,
                best_ask: bid + dec!(0.0001),
                bid_size: dec!(100000),
                ask_size: dec!(100000),
                observed_at: std::time::Instant::now(),
            })
        }
        fn supports_order_book(&self) -> bool {
            self.has_depth
        }
        async fn order_book(&self, symbol: &Symbol, _depth: u32) -> Option<OrderBookSnapshot> {
            if !self.has_depth {
                return None;
            }
            // The book has to move with the quote. The exit is checked against
            // real depth, not the touch print - `simulate_taker_fill` refuses to
            // turn a planned full exit into an accidental partial - so a test
            // that raised the bid while leaving the captured bids where they
            // were would be modelling a price nobody can actually sell into.
            // Shifting the captured ladder preserves its real shape.
            let shift = *self.bid.lock().unwrap() - levels(BIDS)[0].price;
            let bids = levels(BIDS)
                .into_iter()
                .map(|level| BookLevel {
                    price: level.price + shift,
                    quantity: level.quantity,
                })
                .collect();
            Some(OrderBookSnapshot {
                exchange: self.id.clone(),
                symbol: symbol.clone(),
                bids,
                asks: levels(ASKS),
                observed_at: std::time::Instant::now(),
            })
        }
        async fn balances(&self) -> Result<Vec<Balance>> {
            Ok(vec![Balance {
                asset: "USDT".to_string(),
                free: dec!(100000),
            }])
        }
        async fn place_resting_order(&self, order: OrderRequest) -> Result<RestingOrderAck> {
            self.posted_bids.lock().unwrap().push(order.limit_price);
            Ok(RestingOrderAck {
                exchange: self.id.clone(),
                order_id: "grid-entry-1".to_string(),
            })
        }
        async fn poll_order(&self, _symbol: &Symbol, _order_id: &str) -> Result<OrderState> {
            Ok(self.entry_state.lock().unwrap().clone())
        }
        async fn cancel_resting_order(&self, _symbol: &Symbol, _order_id: &str) -> Result<()> {
            Ok(())
        }
        async fn place_order(&self, order: OrderRequest) -> Result<OrderAck> {
            self.taker_sells
                .lock()
                .unwrap()
                .push((order.limit_price, order.quantity));
            Ok(OrderAck {
                exchange: self.id.clone(),
                symbol: order.symbol,
                side: order.side,
                quantity: order.quantity,
                executed_price: order.limit_price,
            })
        }
    }

    fn engine(venue: Arc<GridVenue>) -> Arc<ExecutionEngine> {
        Arc::new(
            ExecutionEngine::new(
                vec![venue],
                1,
                Arc::new(RiskController::new(RiskConfig::default())),
                LiveModeDecision::AllTestnet,
                true,
                true,
                dec!(2),
                false,
                10,
                3600,
                dec!(100),
                1500,
                Decimal::ZERO,
                2,
                1,
                0,
            )
            // This module covers the taker exit - the position waits for the
            // bid to reach its target. The resting maker exit, which is now the
            // default, has its own tests in `maker_exit_tests`.
            .with_hold_exit_config(crate::config::HoldExitConfig {
                stablecoin_maker_exit: false,
                ..crate::config::HoldExitConfig::default()
            }),
        )
    }

    fn grid_opportunity() -> ArbOpportunity {
        ArbOpportunity {
            symbol: Symbol::new("TUSD/USDT"),
            buy_exchange: ExchangeId::new("mexc"),
            sell_exchange: ExchangeId::new("mexc"),
            buy_price: dec!(0.9990),
            // The aggregator's entry reference: this pair's own recent high.
            sell_price: dec!(1.0000),
            quantity: dec!(100),
            gross_spread_bps: dec!(13),
            net_edge_bps: dec!(3),
            buy_fee_bps: Decimal::ZERO,
            sell_fee_bps: dec!(5),
            gas_cost_bps: Decimal::ZERO,
            slippage_tolerance_bps: dec!(2),
            max_quote_age: Duration::from_secs(5),
            price_scale: 4,
            detected_at: std::time::Instant::now(),
            db_id: None,
            plan: ExecutionPlan::StablecoinRepeg {
                grid_levels: 3,
                wall_multiple: dec!(3),
                min_wall_notional: dec!(10000),
                resting_ttl_secs: 1,
                max_entry_discount_bps: dec!(150),
                min_net_edge_bps: Decimal::ZERO,
                observed_range_bps: dec!(15),
            },
        }
    }

    /// Buy at a real support wall, hold the inventory, sell it at the wall
    /// target. The whole cycle, in the order the bot runs it.
    #[tokio::test]
    async fn it_buys_a_support_holds_the_inventory_and_sells_it_at_the_wall() {
        // The venue fills the resting entry at the price it was posted at.
        let venue = GridVenue::new(
            OrderState {
                lifecycle: OrderLifecycle::Filled,
                filled_quantity: dec!(100),
                avg_price: dec!(0.9986),
            },
            dec!(0.9990),
        );
        let engine = engine(Arc::clone(&venue));

        // --- leg one: the entry ---
        let outcome = engine
            .execute_stablecoin_grid(
                grid_opportunity(),
                3,
                dec!(3),
                dec!(10000),
                1,
                dec!(150),
                Decimal::ZERO,
                dec!(15),
            )
            .await
            .expect("the grid should reach a decision");

        let (opportunity, buy) = match outcome {
            ExecuteOutcome::Held {
                opportunity, buy, ..
            } => (opportunity, buy),
            ExecuteOutcome::Skipped { reason, .. } => {
                panic!("expected a held grid fill, the grid skipped: {reason}")
            }
            _ => panic!("expected a held grid fill, got another outcome"),
        };

        // Posted one tick in front of the 0.9985 wall, which is where the
        // selector said to bid on this exact book.
        let posted = venue.posted_bids.lock().unwrap().clone();
        assert_eq!(posted, vec![dec!(0.9986)], "entry must front the real wall");
        assert_eq!(buy.side, Side::Buy);
        assert_eq!(buy.quantity, dec!(100));
        // The exit target came from the 1.0001 wall, one tick in front of it -
        // the highest resistance on this book that a 15 bps range can reach.
        assert_eq!(opportunity.sell_price, dec!(1.0000));
        assert!(
            opportunity.net_edge_bps > Decimal::ZERO,
            "a booked entry must clear its costs, got {}",
            opportunity.net_edge_bps
        );

        // --- the position is now inventory ---
        engine.record_held(HeldPosition {
            symbol: opportunity.symbol.clone(),
            venue: opportunity.buy_exchange.clone(),
            quantity: buy.quantity,
            buy_executed_price: buy.executed_price,
            venue_fee_bps: opportunity.buy_fee_bps,
            price_scale: opportunity.price_scale,
            opportunity_db_id: None,
            expected_edge_bps: opportunity.net_edge_bps,
            target_exit_price: opportunity.sell_price,
            strategy: HeldStrategy::StablecoinRepeg,
            held_since_ms: 0,
            held_at: std::time::Instant::now(),
            resting_exit: None,
        });

        // --- leg two: the market comes to the target ---
        *venue.bid.lock().unwrap() = dec!(1.0000);
        let (tx, _rx) = mpsc::channel(16);
        let loop_engine = Arc::clone(&engine);
        let handle = tokio::spawn(async move { loop_engine.run_resell_loop(tx).await });

        // The resell loop is woken by `record_held`; give it room to scan.
        let sold = tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                if !venue.taker_sells.lock().unwrap().is_empty() {
                    return venue.taker_sells.lock().unwrap().clone();
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .expect("the grid must sell once the bid reaches its target");
        handle.abort();

        assert_eq!(sold.len(), 1, "exactly one exit order");
        let (limit, quantity) = sold[0];
        assert_eq!(quantity, dec!(100), "the whole position exits");
        assert!(
            limit >= dec!(0.9990),
            "the exit must not sell below what was paid: {limit}"
        );
        // And the inventory is gone, so the bucket is free to trade again.
        assert!(
            engine.held_positions_snapshot().is_empty(),
            "a completed round trip must leave no inventory behind"
        );
    }

    /// The USDTB case, which is the one that loses money quietly. That pair's
    /// book holds walls 26 bps apart while its price has moved under 5 bps a day
    /// for five hundred days, so the selector arms an order whose exit the market
    /// never reaches.
    ///
    /// This used to be allowed with a warning on the row, on the reasoning that
    /// trading a quiet pair was the operator's call. In practice the warning
    /// arrived attached to the fill - a post-mortem on a position already
    /// bought - and a still market is exactly what makes the walls look clean,
    /// so the most attractive-looking entries were the least likely to ever
    /// sell. The judgement call now lives in
    /// `DelayedExitConfig::stablecoin_require_observed_range` (default on),
    /// where it can be made before the capital moves rather than after.
    #[tokio::test]
    async fn an_exit_beyond_what_the_pair_moves_is_refused_before_the_order_is_posted() {
        let venue = GridVenue::new(
            OrderState {
                lifecycle: OrderLifecycle::Filled,
                filled_quantity: dec!(100),
                avg_price: dec!(0.9986),
            },
            dec!(0.9990),
        );
        let engine = engine(Arc::clone(&venue));

        // Same book, same entry - but this pair has only travelled 5 bps, while
        // the wall pair the selector found needs ~13.
        let outcome = engine
            .execute_stablecoin_grid(
                grid_opportunity(),
                3,
                dec!(3),
                dec!(10000),
                1,
                dec!(150),
                Decimal::ZERO,
                dec!(5),
            )
            .await
            .expect("the grid should reach a decision");

        let ExecuteOutcome::Skipped { reason, .. } = outcome else {
            panic!("a pair that never travels as far as the exit must not be bought");
        };
        assert!(
            reason.contains("travelled") && reason.contains("never reach the resistance"),
            "the refusal must name the range shortfall, got: {reason}"
        );
        assert!(
            venue.posted_bids.lock().unwrap().is_empty(),
            "the range check must refuse before any capital is committed"
        );
        // The marker the dashboard uses to attribute resold-from-hold rows must
        // not appear on an entry row.
        assert!(
            !reason.contains("held position"),
            "entry rows must not carry the resold-from-hold marker: {reason}"
        );
    }

    /// What makes this a grid rather than one order re-posted at the same place:
    /// with a bucket already holding inventory, the next entry has to step down
    /// to the next support instead of stacking on the best one.
    ///
    /// The observed range is set wide enough here to admit both buckets. Each
    /// step down asks the market for a *larger* rise than the one above it (same
    /// resistance, lower entry), so the range gate naturally bounds how deep the
    /// ladder can go in a quiet market. That interaction is the subject of
    /// `a_deeper_bucket_is_refused_once_it_outruns_the_range` below; this test
    /// isolates the stepping itself.
    #[tokio::test]
    async fn a_second_bucket_steps_down_to_the_next_support() {
        let venue = GridVenue::new(
            OrderState {
                lifecycle: OrderLifecycle::Filled,
                filled_quantity: dec!(100),
                avg_price: dec!(0.9986),
            },
            dec!(0.9990),
        );
        let engine = engine(Arc::clone(&venue));

        let first = engine
            .execute_stablecoin_grid(
                grid_opportunity(),
                3,
                dec!(3),
                dec!(10000),
                1,
                dec!(150),
                Decimal::ZERO,
                dec!(60),
            )
            .await
            .expect("first bucket");
        let ExecuteOutcome::Held {
            opportunity, buy, ..
        } = first
        else {
            panic!("expected the first bucket to fill");
        };
        engine.record_held(HeldPosition {
            symbol: opportunity.symbol.clone(),
            venue: opportunity.buy_exchange.clone(),
            quantity: buy.quantity,
            buy_executed_price: buy.executed_price,
            venue_fee_bps: opportunity.buy_fee_bps,
            price_scale: opportunity.price_scale,
            opportunity_db_id: None,
            expected_edge_bps: opportunity.net_edge_bps,
            target_exit_price: opportunity.sell_price,
            strategy: HeldStrategy::StablecoinRepeg,
            held_since_ms: 0,
            held_at: std::time::Instant::now(),
            resting_exit: None,
        });

        let _ = engine
            .execute_stablecoin_grid(
                grid_opportunity(),
                3,
                dec!(3),
                dec!(10000),
                1,
                dec!(150),
                Decimal::ZERO,
                dec!(60),
            )
            .await
            .expect("second bucket");

        let posted = venue.posted_bids.lock().unwrap().clone();
        assert_eq!(posted.len(), 2, "two entries were attempted");
        assert!(
            posted[1] < posted[0],
            "the second bucket must bid a lower support, got {posted:?}"
        );
    }

    /// The ladder is bounded by how far the market actually travels: a bucket
    /// whose cheapest profitable exit is further away than this pair has been
    /// must not reach the book at all.
    ///
    /// This is the intended shape of the strategy in a quiet market. It used to
    /// be phrased as "the second bucket outruns the range while the first does
    /// not", which was true when the exit could only be the one distant wall
    /// that cleared a $10k floor - every step down then asked for a strictly
    /// larger rise. Now that near walls are visible, a lower entry can reach a
    /// nearer resistance and ask for *less*, so that framing no longer holds on
    /// this book. The property being protected is the same one; it is the
    /// arithmetic behind it that improved. (The ladder still steps down: see
    /// the bucket-stepping test above.)
    #[tokio::test]
    async fn a_bucket_whose_exit_outruns_the_range_never_reaches_the_book() {
        let venue = GridVenue::new(
            OrderState {
                lifecycle: OrderLifecycle::Filled,
                filled_quantity: dec!(100),
                avg_price: dec!(0.9986),
            },
            dec!(0.9990),
        );
        let engine = engine(Arc::clone(&venue));
        // The top bucket's cheapest profitable exit on this book is ~12 bps
        // away; a pair that has only travelled 5 cannot pay for it.
        let range_bps = dec!(5);

        let outcome = engine
            .execute_stablecoin_grid(
                grid_opportunity(),
                3,
                dec!(3),
                dec!(10000),
                1,
                dec!(150),
                Decimal::ZERO,
                range_bps,
            )
            .await
            .expect("the grid should reach a decision");

        let ExecuteOutcome::Skipped { reason, .. } = outcome else {
            panic!("a bucket that outruns the range must be refused");
        };
        assert!(
            reason.contains("travelled"),
            "the refusal must name the range shortfall, got: {reason}"
        );
        assert!(
            venue.posted_bids.lock().unwrap().is_empty(),
            "nothing may reach the book when the range cannot pay for the exit"
        );
    }

    /// The failure the operator actually hit: a grid configured on a venue
    /// whose adapter has no depth endpoint. Nothing about the market can fix
    /// this, so it must not read as a market outcome.
    #[tokio::test]
    async fn a_venue_with_no_depth_endpoint_says_so_instead_of_reporting_a_missed_fill() {
        let venue = GridVenue::without_depth();
        let engine = engine(Arc::clone(&venue));

        let outcome = engine
            .execute_stablecoin_grid(
                grid_opportunity(),
                3,
                dec!(3),
                dec!(10000),
                1,
                dec!(150),
                Decimal::ZERO,
                dec!(15),
            )
            .await
            .expect("the grid should reach a decision");

        let ExecuteOutcome::Skipped { reason, .. } = outcome else {
            panic!("a venue with no depth must not open a position");
        };
        assert!(
            crate::domain::is_blocking_misconfiguration(&reason),
            "the row has to be marked a wiring fault, got: {reason}"
        );
        assert!(
            reason.contains("never trade"),
            "the operator must be told this is permanent, got: {reason}"
        );
        assert!(
            venue.posted_bids.lock().unwrap().is_empty(),
            "no order may be placed when the strategy cannot run at all"
        );
    }
}
