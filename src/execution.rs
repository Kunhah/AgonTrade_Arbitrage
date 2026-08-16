use crate::domain::{
    ArbOpportunity, ExchangeId, ExecutionFeedback, ExecutionPlan, ExecutionReport, ExecutionStatus,
    OrderAck, OrderLifecycle, OrderRequest, OrderState, PathKey, Side, Symbol, TradeDetails,
};
use crate::exchanges::AtomicArbExecutor;
use crate::risk::{LiveModeDecision, Reservation, RiskController, RiskRejection};
use crate::venue::Venue;
use anyhow::{Context, Result, anyhow};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;
use tokio::sync::Notify;
use tokio::sync::mpsc;
use tokio::task::JoinSet;
use tokio::time::timeout;
use tracing::{info, warn};

/// A position the bot bought but couldn't immediately sell — kept on the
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
    /// Detection-time edge used by the route scorer once the deferred sell
    /// resolves. Without this, later exits look like zero-edge signals.
    expected_edge_bps: Decimal,
    target_exit_price: Decimal,
    strategy: HeldStrategy,
    held_since_ms: i64,
    /// When this position was first held. Drives the `max_hold_secs`
    /// age backstop in the resell loop.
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
        held_at: now.checked_sub(Duration::from_millis(age_ms)).unwrap_or(now),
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
    /// Bid recovered to breakeven+safety — exit at a profit (or flat).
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
    /// Hard stop-loss tripped (bid fell past the floor) — forced exit at market.
    StopLoss,
    /// Max hold age elapsed — forced exit at market to free locked capital.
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
                "Deferred resell of held position — both legs filled on the same venue at or above breakeven."
            }
            Self::DecayedTarget => {
                "Time-decayed exit of held position — it aged without recovering, so it was sold at a small controlled loss before reaching the hard stop (hold_decay_to_stop)."
            }
            Self::ReverseArb => {
                "Reverse-arb netting exit — the holding venue became the rich side of the book, so the held inventory was sold into that elevated bid (hold_reverse_arb_netting)."
            }
            Self::StopLoss => {
                "Forced exit of held position (stop-loss: bid fell below the price paid) — sold at market, loss realized to cut the position."
            }
            Self::MaxAge => {
                "Forced exit of held position (max hold age reached) — sold at market to free locked capital; any loss realized."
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
    /// Quantity to sell on this fire — the whole position, or one ladder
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
    /// `BuyOnlyHeld` instead of triggering the hedge — see
    /// `ExecutionConfig::hold_on_failed_sell` for the full tradeoff.
    hold_on_failed_sell: bool,
    /// When `true`, held positions are monitored by a background resell
    /// loop that fires an IOC sell on the holding venue as soon as the
    /// price has recovered enough to cover both fees (no loss).
    auto_resell_held_breakeven: bool,
    /// Additional safety margin (in bps) the deferred sell requires
    /// *above* pure breakeven before firing. Default 0 — exact breakeven
    /// is enough. Raise this if you want each held position to also
    /// recover a small positive edge before exiting.
    breakeven_safety_bps: Decimal,
    /// When `true`, the pre-trade quote re-check covers both venues so a
    /// half-fill can't even start. When `false`, only the buy venue is
    /// checked (legacy).
    prevent_half_fills: bool,
    /// Max held positions per (symbol, venue). When reached, the hold
    /// branch falls back to hedging so inventory can't accumulate
    /// unboundedly. 0 disables the cap.
    max_held_positions: usize,
    /// Force-exit a held position at market once it has been parked longer
    /// than this many seconds, freeing locked capital. 0 disables (the old
    /// unbounded hold). See `run_resell_loop`'s three-way exit.
    max_hold_secs: u64,
    /// Force-exit a held position at market if the holding venue's bid falls
    /// this many bps below the price we paid — cuts the loser instead of
    /// riding it down. 0 disables.
    hold_stop_loss_bps: Decimal,
    /// Optional advanced exit strategies for unprofitable held positions —
    /// time-decaying target, volatility-aware stop, reverse-arb netting,
    /// laddered exits. Default (all off) reproduces the original
    /// breakeven-or-backstop behaviour. See `config::HoldExitConfig`.
    hold_exit: crate::config::HoldExitConfig,
    /// How long a resting maker order may sit on the book before the maker
    /// path cancels it and abandons the opportunity (ms). Only consulted by
    /// `execute_maker`.
    maker_resting_ttl_ms: u64,
    /// Ticks the maker leg is improved inside the touch when reposting during a
    /// reprice, so a chased order keeps the same queue-priority lean as the
    /// initial post (see `ExecutionConfig::maker_improve_ticks`).
    maker_improve_ticks: u32,
    /// Bps the resting-order edge re-check tolerates dipping negative before it
    /// counts the cross-venue edge as gone (hysteresis buffer).
    maker_edge_exit_buffer_bps: Decimal,
    /// Consecutive "edge gone" polls required before cancelling a resting order.
    maker_edge_exit_grace_polls: u32,
    /// Ticks the maker venue's touch must move past our resting price before we
    /// cancel + repost (order-chasing). 0 = post once.
    maker_reprice_ticks: u32,
    held_positions: Arc<std::sync::Mutex<Vec<HeldPosition>>>,
    /// Woken by `wake_resell` (poked from the market-data loop on every quote)
    /// so the deferred-resell loop re-scans held positions the instant a
    /// favourable bid appears, instead of waiting for its fallback timer.
    resell_wake: Arc<Notify>,
    held_journal_wake: Arc<Notify>,
    /// Cheap, lock-free mirror of `held_positions.len()`. Lets `wake_resell`
    /// skip notifying — the common case, nothing held — with a single atomic
    /// load per quote instead of taking the held-positions mutex.
    held_count: Arc<AtomicUsize>,
    /// Optional non-custodial atomic on-chain executor. When set (via
    /// `with_atomic_arb`), an opportunity whose *both* legs are whitelisted DEX
    /// routers runs as one atomic `ArbitrageExecutor.executeArbitrage` tx
    /// instead of two custodial legs; everything else falls through unchanged.
    /// Only ever fires in live mode (paper/testnet uses the shadow path).
    atomic_arb: Option<Arc<AtomicArbExecutor>>,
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
        maker_improve_ticks: u32,
        maker_edge_exit_buffer_bps: Decimal,
        maker_edge_exit_grace_polls: u32,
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
            maker_improve_ticks,
            maker_edge_exit_buffer_bps,
            maker_edge_exit_grace_polls,
            maker_reprice_ticks,
            held_positions: Arc::new(std::sync::Mutex::new(Vec::new())),
            resell_wake: Arc::new(Notify::new()),
            held_journal_wake: Arc::new(Notify::new()),
            held_count: Arc::new(AtomicUsize::new(0)),
            atomic_arb: None,
        }
    }

    /// Wire a non-custodial atomic on-chain executor. Opportunities whose both
    /// legs are whitelisted DEX routers will then execute as a single atomic tx;
    /// all other opportunities are unaffected. Builder so it's purely additive.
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

    /// Non-custodial atomic on-chain branch. Returns `Some(outcome)` when the
    /// opportunity was handled atomically (submitted, confirmed, or skipped on
    /// revert), or `None` when it should fall through to the normal path —
    /// either no atomic executor is wired, we're not in live mode, or this
    /// opportunity can't be expressed as a whitelisted V2/V3 cycle.
    async fn execute_atomic_onchain(
        &self,
        opportunity: &ArbOpportunity,
    ) -> Result<Option<ExecuteOutcome>> {
        let Some(atomic) = &self.atomic_arb else {
            return Ok(None);
        };
        // Only submit a REAL tx in live mode. In paper/testnet the on-chain
        // venues are shadow-wrapped and the normal path simulates the fill;
        // taking the atomic path there would fire a real tx, so fall through.
        if !matches!(self.live_mode, LiveModeDecision::LiveAllowed) {
            return Ok(None);
        }
        let Some(trade) = atomic.build_trade(opportunity) else {
            return Ok(None);
        };
        info!(
            symbol = %opportunity.symbol,
            buy_exchange = %opportunity.buy_exchange,
            sell_exchange = %opportunity.sell_exchange,
            amount_in = trade.amount_in_units,
            min_profit = trade.min_profit_units,
            "executing non-custodial atomic on-chain arbitrage"
        );
        match atomic.submit(&trade).await {
            Ok(tx_hash) => {
                info!(symbol = %opportunity.symbol, tx = %tx_hash, "atomic arbitrage confirmed");
                // One atomic tx realized both legs. The contract guaranteed the
                // user received principal + at least `minProfit`, so report the
                // detected edge as realized (the on-chain floor is ≥ half of it).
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
                let realized_edge_bps =
                    opportunity.net_edge_bps - opportunity.buy_fee_bps - opportunity.sell_fee_bps;
                Ok(Some(ExecuteOutcome::Report(ExecutionReport {
                    opportunity: opportunity.clone(),
                    buy,
                    sell,
                    realized_edge_bps,
                    status: ExecutionStatus::Success,
                    failure_reason: None,
                })))
            }
            Err(error) => {
                // A revert means the cycle wasn't profitable on-chain: the user
                // kept their funds and the operator only burned gas. Surface as a
                // clean skip (no fill, no loss) rather than a failure.
                warn!(
                    symbol = %opportunity.symbol,
                    ?error,
                    "atomic arbitrage did not execute (revert/timeout); user funds untouched"
                );
                Ok(Some(ExecuteOutcome::Skipped {
                    opportunity: opportunity.clone(),
                    reason: format!("atomic on-chain execution did not fill: {error}"),
                }))
            }
        }
    }

    /// Execute an intentional directional entry. Only the buy IOC is sent;
    /// the confirmed fill is handed to the same bounded held-position manager
    /// used for stranded arb inventory, which owns profit/stop/age exits.
    async fn execute_buy_and_hold(&self, mut opportunity: ArbOpportunity) -> Result<ExecuteOutcome> {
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
            .ok_or_else(|| anyhow!("missing entry exchange adapter: {}", opportunity.buy_exchange))?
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

    /// Returns true when the held queue for this (symbol, venue) is at
    /// or above the configured cap. Caller falls back to hedging when
    /// this is true so inventory can't accumulate unboundedly.
    fn held_cap_reached(&self, _symbol: &Symbol, _venue: &ExchangeId) -> bool {
        if self.max_held_positions == 0 {
            return false; // 0 = cap disabled
        }
        let count = self.held_positions.lock().map(|guard| guard.len()).unwrap_or(0);
        count >= self.max_held_positions
    }

    /// Snapshot of currently-held positions for the dashboard. Each
    /// entry includes the original buy price, the current breakeven
    /// target, and (when available) unrealized P&L in quote currency
    /// based on the venue's latest cached bid — so the operator sees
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

    pub async fn restore_held_positions(&self, rows: Vec<HeldPositionPublic>) -> usize {
        let mut restored = Vec::new();
        let mut remaining_balances: HashMap<(ExchangeId, String), Decimal> = HashMap::new();
        for row in rows {
            if row.quantity <= Decimal::ZERO || row.buy_executed_price <= Decimal::ZERO {
                continue;
            }
            let venue = ExchangeId::new(row.venue.clone());
            let symbol = Symbol::new(row.symbol.clone());
            let Some(exchange) = self.exchanges.get(&venue) else { continue };
            let Some((base_asset, _)) = symbol.0.split_once('/') else { continue };
            // A journaled maker exit may still be working. Adopt it before the
            // balance check: its inventory is locked in the order rather than
            // free, so reconciling against `free` alone would drop a position
            // that is very much still ours and leave the sell unattended.
            let adopted = match row.resting_exit_order_id.as_deref() {
                Some(order_id) if !order_id.is_empty() => {
                    match exchange.poll_order(&symbol, order_id).await {
                        Ok(state) if state.lifecycle == OrderLifecycle::Open => {
                            Some(RestingExit {
                                order_id: order_id.to_string(),
                                price: row.resting_exit_price.unwrap_or(row.target_exit_price),
                                quantity: row.resting_exit_quantity.unwrap_or(row.quantity),
                            })
                        }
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
                    .and_then(|balances| balances.into_iter()
                        .find(|balance| balance.asset.eq_ignore_ascii_case(base_asset))
                        .map(|balance| balance.free))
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
    /// `Y × (1 − fee) ≥ X × (1 + fee)` where `X = buy_executed_price`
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

        // Reverse-arb netting input: is the holding venue the rich side of the
        // cross-venue book right now? I.e. selling our inventory into its bid
        // would clear a real edge over re-buying at the cheapest *other* venue's
        // ask, net of a round-trip fee. Only computed when the strategy is on.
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

        plan_held_exit(
            &pos.symbol,
            pos.buy_executed_price,
            breakeven,
            fresh_bid,
            pos.quantity,
            pos.held_at.elapsed().as_secs(),
            self.max_hold_secs,
            self.hold_stop_loss_bps,
            &self.hold_exit,
            reverse_edge,
        )
    }

    async fn execute_stablecoin_grid(
        &self,
        mut opportunity: ArbOpportunity,
        grid_levels: usize,
        wall_multiple: Decimal,
        min_wall_notional: Decimal,
        resting_ttl_secs: u64,
    ) -> Result<ExecuteOutcome> {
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
            .ok_or_else(|| anyhow!("missing grid exchange adapter: {}", opportunity.buy_exchange))?
            .clone();
        let Some(book) = exchange.order_book(&opportunity.symbol, 50).await else {
            return Ok(ExecuteOutcome::Skipped {
                opportunity,
                reason: "stablecoin grid requires live L2 depth".to_string(),
            });
        };
        let tick = Decimal::new(1, opportunity.price_scale);
        let round_trip_cost_bps = exchange.fees().maker_bps.max(Decimal::ZERO)
            + exchange.fees().taker_bps.max(Decimal::ZERO)
            + self.breakeven_safety_bps
            + opportunity.slippage_tolerance_bps;
        // Step past the walls this symbol already holds inventory at, so each
        // bucket takes a distinct support instead of stacking on the best one.
        let Some(prices) = crate::stablecoin_grid::select_live_grid_prices(
            &book,
            tick,
            wall_multiple,
            min_wall_notional,
            round_trip_cost_bps,
            occupied_buckets,
        ) else {
            return Ok(ExecuteOutcome::Skipped {
                opportunity,
                reason: format!(
                    "no fee-clearing buy/sell wall pair in live L2 for grid level {}",
                    occupied_buckets + 1
                ),
            });
        };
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
        Ok(ExecuteOutcome::Held {
            opportunity,
            buy,
            reason: format!(
                "stablecoin grid fill; entry ahead of {} wall, exit ahead of {} wall",
                prices.buy_wall_price, prices.sell_wall_price
            ),
        })
    }

    /// Poke the deferred-resell loop to re-scan held positions immediately.
    /// Called by the market-data loop on each incoming quote so a favourable
    /// bid triggers the exit on the same tick it appears, rather than up to one
    /// fallback interval later. Gated on a lock-free atomic so the common case
    /// (nothing held) costs a single load and never wakes the loop.
    pub fn wake_resell(&self) {
        if self.held_count.load(Ordering::Relaxed) > 0 {
            self.resell_wake.notify_one();
        }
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
        let eligible = self.hold_exit.stablecoin_maker_exit
            && pos.strategy == HeldStrategy::StablecoinRepeg;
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
        let target = self
            .breakeven_sell_price(pos)
            .round_dp_with_strategy(pos.price_scale, rust_decimal::RoundingStrategy::AwayFromZero);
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
        self.update_held(pos, index, |entry| entry.resting_exit = Some(resting.clone()));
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
    /// market price covers buy + 2·fees (no loss). On successful resell
    /// the position is removed from the queue; otherwise it stays for
    /// the next iteration.
    async fn run_resell_loop(self: Arc<Self>, feedback_tx: mpsc::Sender<ExecutionFeedback>) {
        // Event-driven: wake on every quote update (via `wake_resell`, poked by
        // the market-data loop) so a favourable bid is acted on the instant it
        // appears — not up to `FALLBACK` later. A transient spike worth real
        // money can appear and vanish between two fixed ticks; reacting per
        // quote is what lets the deferred sell capture it. The timer is only a
        // safety net: it retries IOC misses and covers periods where quotes are
        // sparse or the wake signal isn't wired.
        const FALLBACK: Duration = Duration::from_secs(2);
        loop {
            tokio::select! {
                // `Notify::notify_one` stores a permit if no waiter is parked,
                // so a wake fired while we were scanning below is not lost — the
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
                        // Resell IOC missed — leave the position in the
                        // queue for the next tick. This is normal — the
                        // venue's bid may have dipped between the cache
                        // read and the order arrival. Log but don't
                        // bubble up.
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
        // Kick off the held-position resell loop whenever auto-resell is on.
        // It serves both missed-hedge inventory and intentional BuyAndHold
        // entries. We never
        // shut it down explicitly — the task dies with the runtime when
        // the bot exits. The send-channel staying alive is implied by
        // the main loop still holding feedback_tx.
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
                                rejection.emit_feedback(&opportunity, &feedback_tx);
                                continue;
                            }

                            let reservation = match self.risk.try_reserve(&opportunity) {
                                Ok(reservation) => reservation,
                                Err(rejection) => {
                                    Gate::Risk(rejection)
                                        .emit_feedback(&opportunity, &feedback_tx);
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
                    // Record what actually FILLED (the buy ack), not the
                    // requested size — on a partial fill these differ, and the
                    // persisted trade row + realized-PnL notional must reflect
                    // the real traded quantity.
                    quantity: report.buy.quantity,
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
                    qty = %report.opportunity.quantity,
                    realized_edge_bps = %report.realized_edge_bps,
                    status = ?report.status,
                    "executed arbitrage leg pair"
                );
                feedback
            }
            Ok(ExecuteOutcome::Stale) => {
                // Pre-flight abort. Build a synthetic neutral feedback whose
                // only purpose is to release the risk reservation; nothing is
                // emitted onto `feedback_tx`, so the scorer and dashboard
                // never see this opportunity. `realized_usd` returns zero for
                // `Failed`, which keeps daily PnL untouched.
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
                // Real IOC miss (Canceled/Expired): order was placed,
                // didn't cross, no position opened. Visible in the
                // activity log (so the operator sees *why* a candidate
                // didn't trade) and counted toward the route's *fill
                // rate* — never its success rate, since nothing was
                // risked. See `OpportunityScorer::record` and
                // `scoring::passes_path_gate`.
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
                // Opt-in hold strategy: buy filled, sell missed, we
                // chose to hold the inventory on the buy venue. If
                // `auto_resell_held_breakeven` is on, the resell loop
                // will monitor the venue's bid and fire an IOC sell
                // when the price covers buy+2·fees (no loss). When
                // off, the inventory just sits passively until a
                // future opportunity in the opposite direction
                // consumes it via the normal opportunity flow.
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
                // Top-level executor error — by design this is the buy leg's
                // rejection (sequential execution; the sell leg only runs
                // after a confirmed buy). Surface the venue message so the
                // operator can see *why*: MIN_NOTIONAL, insufficient balance,
                // LOT_SIZE, etc.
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

        // Pre-flight staleness check. Opportunities can sit in the executor
        // queue (bounded by `max_concurrency`) long enough that the price
        // data backing them is no longer marketable. Sending an IOC against
        // stale prices is just a guaranteed reject — abort cleanly so it
        // doesn't show up as a real failure in the scorer or the dashboard.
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

        // Non-custodial atomic on-chain path: when an atomic executor is wired
        // and BOTH legs are whitelisted DEX routers, run the whole buy→sell
        // cycle as one `executeArbitrage` tx (user pre-approved + authorized;
        // the operator only pays gas). Anything it can't build — non-DEX legs,
        // Curve legs, paper/testnet mode — returns None and falls through to the
        // existing custodial/CEX path unchanged.
        if let Some(outcome) = self.execute_atomic_onchain(&opportunity).await? {
            return Ok(outcome);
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
        // buy. This is the half-fill prevention check — see below.
        let sell_limit = with_slippage(
            opportunity.sell_price,
            Side::Sell,
            opportunity.slippage_tolerance_bps,
            opportunity.price_scale,
            &opportunity.symbol,
        );

        // Pre-trade quote re-check on BOTH venues. The strategy detected
        // this opportunity some time ago and the book may have moved on
        // either side since. We check the sell venue too — *not just the
        // buy* — because committing the buy when the sell book is
        // already gone produces the half-fill case the operator is
        // trying to prevent: bought asset, can't sell it, must either
        // hedge (loss) or hold (directional risk).
        //
        // Uses the in-memory quote cache populated by each venue's
        // stream (no extra REST round-trip; this runs in-line with
        // place_order on the hot path).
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
        // Symmetric sell-venue check (`prevent_half_fills` opt-in):
        // catch the half-fill case *before* we commit the buy by
        // confirming the sell venue's bid still covers our planned
        // sell limit. When disabled, only the buy venue is re-checked
        // (legacy behaviour) — half-fills then fall through to the
        // hedge or hold path.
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

            // A simultaneous CEX arbitrage is only executable when quote funds
            // exist on the buy venue and base inventory already exists on the
            // sell venue. Check both before either IOC is sent; transferring
            // after detection is far too slow and turns arbitrage into risk.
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

        // Cross-venue IOC legs must be submitted concurrently. Serializing them adds the
        // buy venue's round trip to the sell leg's arrival time, which makes paper trading
        // model two latency windows while a real arb router sends both prepared orders at once.
        let (buy_result, sell_result) = tokio::join!(
            buy_exchange.place_order(buy_order),
            sell_exchange.place_order(sell_order),
        );

        let (buy, sell, status, failure_reason) = match (buy_result, sell_result) {
            (Ok(buy), Ok(sell)) if buy.quantity == sell.quantity => {
                (buy, sell, ExecutionStatus::Success, None)
            }
            (Ok(buy), Ok(sell)) if buy.quantity > sell.quantity => {
                let excess = OrderAck {
                    quantity: buy.quantity - sell.quantity,
                    ..buy.clone()
                };
                let hedge = self
                    .hedge_failed_leg(
                        &buy_exchange,
                        &excess,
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
                let excess = OrderAck {
                    quantity: sell.quantity - buy.quantity,
                    ..sell.clone()
                };
                let hedge = self
                    .hedge_failed_leg(
                        &sell_exchange,
                        &excess,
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
                // Capture the venue's rejection message + a fresh balance
                // snapshot of both venues. The snapshot is taken right
                // after the rejection so it reflects the state the venue
                // was looking at when it said no.
                let snapshot = dual_balance_snapshot(
                    &buy_exchange,
                    &sell_exchange,
                    &opportunity.symbol,
                    &opportunity.buy_exchange,
                    &opportunity.sell_exchange,
                )
                .await;
                let reason = format!("{error}{snapshot}");

                // Opt-in hold strategy: instead of immediately hedging the
                // buy at a worse price (capping and *realizing* the loss),
                // keep the bought asset on the buy venue and wait for a
                // future opportunity in the opposite direction to consume
                // it. Trades the certain hedge loss for directional risk.
                // Only triggers on a clean Canceled/Expired IOC miss —
                // genuine venue rejections (insufficient balance, MIN_NOTIONAL,
                // etc.) still go through the hedge path because the bought
                // asset can't be safely held if the venue is misbehaving.
                if self.hold_on_failed_sell && is_iocs_zero_fill_miss(&reason) {
                    // Cap held inventory per (symbol, venue) — past the
                    // cap, fall through to hedging so accumulated holds
                    // can't drain the balance needed for new trades.
                    // The cap is also a healthy throttle: if many
                    // half-fills are landing in a row, the market
                    // probably isn't recovering and hedging is the
                    // safer call than holding more inventory.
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
                // The sell was already in flight when the buy missed. Shorts cannot use the
                // long-only hold queue, so flatten the filled sell immediately on its venue.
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
        // Net of fees: the gross price spread overstates profit because every
        // fill pays a taker fee that the venue charges on top of (buy) / out of
        // (sell) the reported `executed_price`. Subtracting both legs' fees here
        // is what makes the recorded edge — and the P&L derived from it in
        // `risk::realized_usd` — match reality instead of booking the spread the
        // fees were supposed to eat. Mirrors the backtester's net-P&L math.
        let gross_edge_bps = ((sell.executed_price - buy.executed_price) / buy.executed_price)
            * rust_decimal_macros::dec!(10000);
        let (realized_buy_fee_bps, realized_sell_fee_bps) = match status {
            ExecutionStatus::Success => (opportunity.buy_fee_bps, opportunity.sell_fee_bps),
            ExecutionStatus::BuyOnlyHedged => (opportunity.buy_fee_bps, opportunity.buy_fee_bps),
            ExecutionStatus::SellOnlyHedged => (opportunity.sell_fee_bps, opportunity.sell_fee_bps),
            _ => unreachable!("reports only contain completed or hedged executions"),
        };
        let realized_edge_bps = gross_edge_bps - realized_buy_fee_bps - realized_sell_fee_bps;

        Ok(ExecuteOutcome::Report(ExecutionReport {
            opportunity,
            buy,
            sell,
            realized_edge_bps,
            status,
            failure_reason,
        }))
    }

    /// Maker-then-hedge execution. Rests a post-only order on one venue,
    /// polls it until it fills (or the cross-venue edge evaporates / a TTL
    /// expires), then immediately hedges the filled quantity as an
    /// aggressive taker on the opposite venue. Because the resting leg pays
    /// the maker fee (often ~0 or a rebate), the round-trip clears fees on
    /// spreads far tighter than the taker path can — which is the whole
    /// point for stablecoins.
    ///
    /// `maker_leg` says which side rests:
    /// - `Buy`  → rest a bid on `buy_exchange`; hedge a taker SELL on
    ///   `sell_exchange`. A hedge miss leaves a *long* we hand to the held /
    ///   resell machinery (identical to a taker half-fill).
    /// - `Sell` → rest an ask on `sell_exchange`; hedge a taker BUY on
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
        let would_cross = match maker_leg {
            Side::Buy => maker_price >= maker_quote.best_ask,
            Side::Sell => maker_price <= maker_quote.best_bid,
        };
        if would_cross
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

        // Post the resting post-only order and, while it rests, *chase the
        // book*: if the maker venue's own touch runs `maker_reprice_ticks` past
        // our resting price (and the edge still clears at the improved fresh
        // price), cancel the remainder and repost. Fills are accumulated across
        // every (re)posted sub-order so the final hedge sizes off the
        // notional-weighted average and partial fills survive a reprice.
        let ttl = Duration::from_millis(self.maker_resting_ttl_ms);
        let started = std::time::Instant::now();
        let mut ticker = tokio::time::interval(Duration::from_millis(200));
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let tick = crate::aggregator::tick_size(opportunity.price_scale);
        // Keep the resting maker fee separate from the hedge taker fee. This
        // is essential for stablecoin routes that have a maker rebate or a
        // zero-maker tier: replacing it with two taker fees rejects viable
        // routes before their order can fill.
        let edge_buffer = self.maker_edge_exit_buffer_bps / dec!(10000);
        let grace = self.maker_edge_exit_grace_polls.max(1);

        // Cumulative fills across the original post + every repost.
        let mut filled_qty = Decimal::ZERO;
        let mut cum_notional = Decimal::ZERO;
        let mut current_price = maker_price;
        let mut reposts = 0u32;
        // Hard cap so a pathological chase can't loop unbounded within the TTL.
        const MAX_REPOSTS: u32 = 32;

        'chase: loop {
            let remaining = opportunity.quantity - filled_qty;
            if remaining <= Decimal::ZERO {
                break 'chase;
            }

            // A rejection on the very first post (no inventory yet) is a clean
            // skip; on a repost (we already hold inventory) just stop chasing
            // and hedge what filled.
            let resting = match maker_exchange
                .place_resting_order(OrderRequest {
                    symbol: opportunity.symbol.clone(),
                    side: maker_leg,
                    quantity: remaining,
                    limit_price: current_price,
                })
                .await
            {
                Ok(ack) => ack,
                Err(error) => {
                    if filled_qty > Decimal::ZERO {
                        break 'chase;
                    }
                    return Ok(ExecuteOutcome::Skipped {
                        opportunity,
                        reason: format!("maker order not posted (post-only rejected): {error}"),
                    });
                }
            };

            // Per-sub-order fill tracking + the edge-gone hysteresis streak.
            let mut order_filled = Decimal::ZERO;
            let mut order_avg = current_price;
            let mut edge_gone_streak = 0u32;
            // How this sub-order's poll loop ended: "reprice" (chase to
            // `next_price`), "skip" (edge gone, nothing filled anywhere), or
            // "stop" (filled/closed/TTL/edge-gone-with-inventory → fold + exit).
            let mut action = "stop";
            let mut next_price = current_price;

            loop {
                ticker.tick().await;
                match maker_exchange
                    .poll_order(&opportunity.symbol, &resting.order_id)
                    .await
                {
                    Ok(state) => {
                        if state.filled_quantity > order_filled {
                            order_filled = state.filled_quantity;
                            if state.avg_price > Decimal::ZERO {
                                order_avg = state.avg_price;
                            }
                        }
                        match state.lifecycle {
                            // Fully filled or venue-removed — fold and exit.
                            OrderLifecycle::Filled | OrderLifecycle::Closed => {
                                action = "stop";
                                break;
                            }
                            OrderLifecycle::Open if order_filled > Decimal::ZERO => {
                                // A partial maker fill is real inventory. Stop
                                // exposing the remainder and hedge it now.
                                action = "stop";
                                break;
                            }
                            OrderLifecycle::Open => {}
                        }
                    }
                    Err(error) => {
                        warn!(
                            symbol = %opportunity.symbol,
                            venue = %maker_id,
                            order_id = %resting.order_id,
                            ?error,
                            "maker order poll failed; cancelling and reconciling"
                        );
                        action = "stop";
                        break;
                    }
                }

                // One snapshot of the hedge touch per poll, shared by the edge
                // re-check and the reprice decision below. Both run in the same
                // iteration with no intervening await that reaches the reprice
                // path, so a single read avoids a redundant lock+clone and keeps
                // the two decisions reading the same hedge price.
                let hedge_quote = fresh_quote(
                    &hedge_exchange,
                    &opportunity.symbol,
                    opportunity.max_quote_age,
                );

                // Edge re-check with hysteresis: tolerate a small bps buffer
                // (every maker edge is marginal by construction) and require the
                // edge to read gone for `grace` consecutive polls — a recovering
                // tick resets the streak — before abandoning.
                if let Some(fresh) = &hedge_quote {
                    let edge_gone = !maker_hedge_clears_edge(
                        maker_leg,
                        order_avg,
                        hedge_touch(maker_leg, fresh),
                        maker_fee_factor,
                        hedge_fee_factor,
                        -edge_buffer,
                    );
                    if edge_gone {
                        edge_gone_streak += 1;
                    } else {
                        edge_gone_streak = 0;
                    }
                    if edge_gone_streak >= grace {
                        // Nothing filled on this order *or* any prior one → a
                        // clean skip; otherwise fold and flatten what we hold.
                        action = if filled_qty <= Decimal::ZERO && order_filled <= Decimal::ZERO {
                            "skip"
                        } else {
                            "stop"
                        };
                        break;
                    }
                }

                // Order-chase: if the maker venue's own touch has run
                // `maker_reprice_ticks` past our resting price and the edge still
                // clears at the improved fresh price, repost there.
                if self.maker_reprice_ticks > 0 && reposts < MAX_REPOSTS {
                    if let (Some(maker_fresh), Some(hedge_fresh)) = (
                        fresh_quote(
                            &maker_exchange,
                            &opportunity.symbol,
                            opportunity.max_quote_age,
                        ),
                        hedge_quote.as_ref(),
                    ) {
                        let hedge_ref = match maker_leg {
                            Side::Buy => hedge_fresh.best_bid,
                            Side::Sell => hedge_fresh.best_ask,
                        };
                        if let Some(target) = maker_reprice_target(
                            maker_leg,
                            current_price,
                            maker_fresh.best_bid,
                            maker_fresh.best_ask,
                            hedge_ref,
                            maker_fee_factor,
                            hedge_fee_factor,
                            self.maker_reprice_ticks,
                            self.maker_improve_ticks,
                            tick,
                        ) {
                            next_price = target;
                            action = "reprice";
                            break;
                        }
                    }
                }

                if started.elapsed() >= ttl {
                    action = "stop";
                    break;
                }
            }

            // Cancel any unfilled remainder of this sub-order and reconcile a
            // last-instant fill, then fold its fills into the running totals.
            let final_state = self
                .cancel_and_reconcile_maker_order(
                    &maker_exchange,
                    &opportunity.symbol,
                    &resting.order_id,
                )
                .await?;
            if final_state.filled_quantity > order_filled {
                order_filled = final_state.filled_quantity;
                if final_state.avg_price > Decimal::ZERO {
                    order_avg = final_state.avg_price;
                }
            }
            if order_filled > Decimal::ZERO {
                filled_qty += order_filled;
                cum_notional += order_filled * order_avg;
            }

            match action {
                "reprice" if started.elapsed() < ttl => {
                    current_price = next_price;
                    reposts += 1;
                    continue 'chase;
                }
                "skip" if filled_qty <= Decimal::ZERO => {
                    return Ok(ExecuteOutcome::Skipped {
                        opportunity,
                        reason:
                            "maker resting order cancelled: cross-venue edge evaporated before fill"
                                .to_string(),
                    });
                }
                _ => break 'chase,
            }
        }

        // Notional-weighted average fill price across every sub-order.
        let avg_fill_price = if filled_qty > Decimal::ZERO {
            cum_notional / filled_qty
        } else {
            maker_price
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

        // Hedge the filled quantity aggressively (cross the book) — once the
        // maker leg fills we hold one-sided inventory and must flatten now,
        // so we can't risk a passive IOC that might miss.
        // A resting maker order can fill long after detection. Hedge from the
        // current cached touch, not the stale detection-time price.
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
                // the maker fee (often ~0 or a rebate — the whole reason this
                // path clears tighter spreads), the hedge leg pays the taker fee.
                let buy_cost = buy_ack.executed_price
                    * (Decimal::ONE
                        + buy_exchange_fee(maker_leg, maker_fee_factor, hedge_fee_factor));
                let sell_proceeds = sell_ack.executed_price
                    * (Decimal::ONE
                        - sell_exchange_fee(maker_leg, maker_fee_factor, hedge_fee_factor));
                let realized_edge_bps = ((sell_proceeds / buy_cost) - Decimal::ONE) * dec!(10000);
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
                // Long inventory on the maker (buy) venue: hand it to the
                // held / resell path, exactly like a taker half-fill. Honour
                // the held cap — past it, the loss-free resell can't keep up,
                // so report the miss instead of accumulating inventory.
                Side::Buy => {
                    let residual = maker_ack.quantity - hedged.quantity;
                    if residual <= Decimal::ZERO {
                        return Err(anyhow!(
                            "CRITICAL: maker hedge reconciliation returned no residual: {reason}"
                        ));
                    }
                    if self.held_cap_reached(&opportunity.symbol, maker_id) {
                        let snapshot = balance_snapshot_for(&maker_exchange, &opportunity.symbol)
                            .await
                            .unwrap_or_else(|| "unavailable".to_string());
                        return Err(anyhow!(
                            "maker-buy filled on {maker_id} but taker-sell hedge covered only {}/{} and held cap reached: {reason} | {snapshot}",
                            hedged.quantity,
                            maker_ack.quantity
                        ));
                    }
                    Ok(ExecuteOutcome::Held {
                        opportunity,
                        buy: OrderAck {
                            quantity: residual,
                            ..maker_ack
                        },
                        reason: format!(
                            "maker-buy filled; hedge covered {}/{} and {} remains held: {reason}",
                            hedged.quantity,
                            hedged.quantity + residual,
                            residual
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
                        "CRITICAL: maker-sell filled on {maker_id} but taker-buy hedge covered only {}/{} — short inventory is NOT auto-flattened: {reason} | hedge venue ({hedge_id}): {snapshot}",
                        hedged.quantity,
                        maker_ack.quantity
                    ))
                }
            },
        }
    }

    /// Single-venue triangular execution: three sequential IOCs, each sized
    /// from the prior leg's *actual* fill (the partial-fill cascade). On a
    /// mid-cycle miss, the missed leg is retried once aggressively; if it still
    /// misses, whatever non-base inventory we're holding is unwound back to the
    /// base asset by reversing the prior legs (bounded to ≤2 hops). If the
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
                        base_in,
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
                                    base_in,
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

        // All three legs filled — the cycle closed back to the base asset. The
        // raw cycle return is gross; each of the three legs paid a taker fee, so
        // subtract 3·taker to get the edge actually realized.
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
        base_in: Decimal,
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
                    "{reason}; unwind of leg{} ({}) un-sizable — STUCK holding {} {} on {}",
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
                        "{reason}; unwind of leg{} ({}) failed: {error} — STUCK holding {} {} on {}",
                        j + 1,
                        leg.symbol,
                        cur_amount,
                        cur_asset,
                        opportunity.buy_exchange
                    ));
                }
            }
        }

        // Flattened back to base (or close to it). The round-trip of opening
        // and aggressively reversing the legs ALWAYS loses spread + slippage +
        // fees, so the realized edge is the actual shortfall of base recovered
        // vs base committed — a negative number. Booking `ZERO` here let a real
        // loss escape the daily-loss limit and the dashboard P&L; report the
        // true edge so `risk::realized_usd` sees the loss.
        let realized_edge_bps = if base_in > Decimal::ZERO {
            ((cur_amount / base_in) - Decimal::ONE) * dec!(10000)
        } else {
            Decimal::ZERO
        };
        warn!(
            symbol = %opportunity.symbol,
            venue = %opportunity.buy_exchange,
            failed_leg = failed_leg + 1,
            realized_edge_bps = %realized_edge_bps.round_dp(2),
            "triangular cycle unwound to base after a mid-cycle miss (edge lost)"
        );
        let leg0_clone = leg0_ack.clone();
        Ok(ExecuteOutcome::Report(ExecutionReport {
            opportunity,
            buy: leg0_ack,
            sell: leg0_clone,
            realized_edge_bps,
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
        // Hedge crosses a family-scaled distance into the book to guarantee
        // a fill (see `aggressive_hedge_price`). The
        // multiplication can produce a price with many decimals (e.g.
        // 90.6500 * 0.995 = 90.196750), so the result MUST be rounded to
        // the venue's tickSize the same way primary orders are — otherwise
        // every hedge on Binance is rejected with `-1111: Parameter
        // 'price' has too much precision` and we end up holding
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

    async fn cancel_and_reconcile_maker_order(
        &self,
        exchange: &Arc<dyn Venue>,
        symbol: &Symbol,
        order_id: &str,
    ) -> Result<OrderState> {
        for attempt in 1..=5 {
            if let Err(error) = exchange.cancel_resting_order(symbol, order_id).await {
                warn!(%symbol, %order_id, attempt, ?error, "maker cancel failed; reconciling before proceeding");
            }
            match exchange.poll_order(symbol, order_id).await {
                Ok(state) if state.lifecycle != OrderLifecycle::Open => return Ok(state),
                Ok(_) => tokio::time::sleep(Duration::from_millis(50)).await,
                Err(error) => {
                    warn!(%symbol, %order_id, attempt, ?error, "maker state reconciliation failed");
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
            }
        }
        Err(anyhow!(
            "CRITICAL: could not confirm maker order {order_id} is closed"
        ))
    }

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
        let mut hedged = Decimal::ZERO;
        let mut notional = Decimal::ZERO;
        let mut price = first_price;
        for attempt in 1..=3 {
            let remaining = quantity - hedged;
            match exchange
                .place_order(OrderRequest {
                    symbol: symbol.clone(),
                    side,
                    quantity: remaining,
                    limit_price: price,
                })
                .await
            {
                Ok(ack) if ack.quantity > Decimal::ZERO && ack.quantity <= remaining => {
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
                        .map(|q| hedge_touch_for_side(side, &q))
                        .unwrap_or(ack.executed_price);
                    price = clamp_hedge_to_maker_guard(
                        aggressive_hedge_price(touch, side, price_scale, symbol),
                        side,
                        price_guard,
                    );
                    warn!(%symbol, attempt, filled = %hedged, target = %quantity, "maker hedge partially filled; retrying residual");
                }
                Ok(ack) => {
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
                        reason: format!("invalid hedge acknowledgement quantity {}", ack.quantity),
                    };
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
                        reason: error.to_string(),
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
            reason: format!("hedge remained partial: {hedged}/{quantity}"),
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

impl Gate {
    fn emit_feedback(
        self,
        opportunity: &ArbOpportunity,
        feedback_tx: &mpsc::Sender<ExecutionFeedback>,
    ) {
        let reason = match &self {
            Gate::Live(reason) => *reason,
            Gate::Risk(rejection) => rejection.as_str(),
        };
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
            // The gate reason (kill switch, live-mode block, risk rejection)
            // is the surface signal — it's already shown via status. Keep
            // `failure_reason` empty so the dashboard's "What happened" line
            // doesn't double up.
            failure_reason: None,
        };
        let _ = feedback_tx.try_send(ExecutionFeedback {
            path: path_key(opportunity),
            status: ExecutionStatus::Failed,
            realized_edge_bps: None,
            trade,
        });
    }
}

fn aggressive_hedge_price(
    price: Decimal,
    side: Side,
    price_scale: u32,
    symbol: &Symbol,
) -> Decimal {
    use rust_decimal::RoundingStrategy;
    // How far to cross into the book scales with the symbol's liquidity
    // family (3× its cushion floor, clamped to [10, 50] bps) instead of the
    // old flat 50 bps. A forced hedge must fill, but on a tight stable/major
    // book 50 bps is 5–15× the whole spread — a pure giveaway on every
    // stranded-leg flatten. Family floors: stables 3 → 10 bps cross,
    // BTC/ETH 8 → 24, liquid mid-caps 12 → 36, thin alts 20 → 50 (the old
    // behaviour exactly where it's actually needed).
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

fn round_maker_price(price: Decimal, side: Side, price_scale: u32, symbol: &Symbol) -> Decimal {
    use rust_decimal::RoundingStrategy;
    let scale = price_scale.min(crate::config::venue_max_price_scale(&symbol.0));
    price.round_dp_with_strategy(
        scale,
        match side {
            Side::Buy => RoundingStrategy::ToNegativeInfinity,
            Side::Sell => RoundingStrategy::ToPositiveInfinity,
        },
    )
}

fn fresh_quote(
    exchange: &Arc<dyn Venue>,
    symbol: &Symbol,
    max_age: Duration,
) -> Option<crate::domain::Quote> {
    let quote = exchange.latest_quote(symbol)?;
    (quote.observed_at.elapsed() <= max_age
        && quote.best_bid > Decimal::ZERO
        && quote.best_ask > quote.best_bid)
        .then_some(quote)
}

fn hedge_touch_for_side(side: Side, quote: &crate::domain::Quote) -> Decimal {
    match side {
        Side::Buy => quote.best_ask,
        Side::Sell => quote.best_bid,
    }
}

fn maker_hedge_breakeven_price(
    maker_leg: Side,
    maker_price: Decimal,
    maker_fee: Decimal,
    hedge_fee: Decimal,
) -> Decimal {
    match maker_leg {
        Side::Buy => {
            let denominator = Decimal::ONE - hedge_fee;
            if denominator <= Decimal::ZERO {
                Decimal::ZERO
            } else {
                maker_price * (Decimal::ONE + maker_fee) / denominator
            }
        }
        Side::Sell => {
            let denominator = Decimal::ONE + hedge_fee;
            if denominator <= Decimal::ZERO {
                Decimal::ZERO
            } else {
                maker_price * (Decimal::ONE - maker_fee) / denominator
            }
        }
    }
}

fn clamp_hedge_to_maker_guard(price: Decimal, hedge_side: Side, guard: Decimal) -> Decimal {
    if guard <= Decimal::ZERO {
        return price;
    }
    match hedge_side {
        Side::Sell => price.max(guard),
        Side::Buy => price.min(guard),
    }
}

/// Pure decision for the maker order-chase. Given our current resting price and
/// the maker venue's fresh touch, returns the new resting price to repost at, or
/// `None` to hold. Chases only when (a) the touch has moved at least
/// `reprice_ticks` past our price and (b) the improved fresh price still clears
/// the hedge by fees — never chase into a sub-fee fill. The new price is the
/// touch improved by `improve_ticks` (same queue-priority lean as the initial
/// post). Factored out of `execute_maker` so it can be unit-tested.
#[allow(clippy::too_many_arguments)]
fn maker_reprice_target(
    maker_leg: Side,
    current_price: Decimal,
    maker_bid: Decimal,
    maker_ask: Decimal,
    hedge_ref: Decimal,
    maker_fee_factor: Decimal,
    hedge_fee_factor: Decimal,
    reprice_ticks: u32,
    improve_ticks: u32,
    tick: Decimal,
) -> Option<Decimal> {
    if reprice_ticks == 0 || tick <= Decimal::ZERO || maker_ask <= maker_bid {
        return None;
    }
    let move_threshold = tick * Decimal::from(reprice_ticks);
    let target = crate::aggregator::maker_improved_price(
        maker_bid,
        maker_ask,
        maker_leg,
        improve_ticks,
        tick,
    );
    match maker_leg {
        Side::Buy => {
            // The bid ran up past us → chase higher, but only if the hedge-sell
            // still clears our new (higher) fill plus fees.
            if maker_bid < current_price + move_threshold || target <= current_price {
                return None;
            }
            if !maker_hedge_clears_edge(
                maker_leg,
                target,
                hedge_ref,
                maker_fee_factor,
                hedge_fee_factor,
                Decimal::ZERO,
            ) {
                return None;
            }
            Some(target)
        }
        Side::Sell => {
            // The ask ran down past us → chase lower, but only if the hedge-buy
            // still comes in under our new (lower) proceeds net of fees.
            if maker_ask > current_price - move_threshold || target >= current_price {
                return None;
            }
            if !maker_hedge_clears_edge(
                maker_leg,
                target,
                hedge_ref,
                maker_fee_factor,
                hedge_fee_factor,
                Decimal::ZERO,
            ) {
                return None;
            }
            Some(target)
        }
    }
}

fn hedge_touch(maker_leg: Side, quote: &crate::domain::Quote) -> Decimal {
    match maker_leg {
        Side::Buy => quote.best_bid,
        Side::Sell => quote.best_ask,
    }
}

/// Checks the fee-inclusive cash flows of a maker fill and its taker hedge.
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

/// Fail-closed prefunding check used before any order that could otherwise
/// create one-sided exposure. A transfer after opportunity detection is never
/// considered part of an arbitrage route.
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

/// Concurrently snapshot balances on both legs' venues and format them as
/// a single suffix appended to a failure message. The snapshot is taken
/// *after* the rejection so the values reflect the state the venue was
/// looking at when it rejected.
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
/// up; sell legs price down and round down — directional rounding keeps the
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
    // Defensive cap: even if `price_scale` comes in wrong (e.g. a stale bot
    // profile stored a higher value before the dashboard auto-derived it),
    // never send a price with more decimals than the venue accepts for this
    // symbol. Otherwise Binance rejects with -1111 "Parameter 'price' has
    // too much precision" even after we rounded.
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
/// (filled qty × fill price).
fn triangular_leg_output(symbol: &Symbol, side: Side, ack: &OrderAck) -> Option<(String, Decimal)> {
    let (base, quote) = triangular_split(symbol)?;
    Some(match side {
        Side::Buy => (base, ack.quantity),
        Side::Sell => (quote, ack.quantity * ack.executed_price),
    })
}

/// The base-asset amount a leg *consumes* as input — used to size leg 1's input
/// for the realized cycle-edge calc. A Buy on B/Q spends Q (qty × price); a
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

    // Time-decayed target: slide breakeven → stop floor as the position ages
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
        // Netting may exit below breakeven, but never below the hard stop —
        // the stop's job is to bound the loss regardless.
        HeldExitKind::ReverseArb
    } else if stop_floor.is_some_and(|f| fresh_bid <= f) {
        HeldExitKind::StopLoss
    } else if max_hold_secs > 0 && held_secs >= max_hold_secs {
        HeldExitKind::MaxAge
    } else {
        return None; // nothing tripped — keep holding
    };

    // A breakeven exit prices the IOC limit *at* breakeven (rounded up) so it
    // can only fill at or above it — a bid that ticks down on arrival simply
    // doesn't fill, never below breakeven. Every other exit has to actually get
    // out, so it prices a few bps under the live bid (rounded down) so the IOC
    // still crosses if the book ticks down in transit.
    let sell_limit = if kind == HeldExitKind::Breakeven {
        breakeven.round_dp_with_strategy(price_scale, RoundingStrategy::ToPositiveInfinity)
    } else {
        (fresh_bid * (Decimal::ONE - dec!(5) / dec!(10000)))
            .round_dp_with_strategy(price_scale, RoundingStrategy::ToNegativeInfinity)
    };

    // Quantity: forced exits dump the whole remainder. Voluntary exits may sell
    // one ladder tranche when laddering is enabled — but never strand a
    // remainder below the venue's minimum order value, so if a tranche would
    // leave dust, sell the whole position instead.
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
    fn aggressive_hedge_cross_scales_with_liquidity_family() {
        // Stables: 3 bps floor → 10 bps minimum cross (the old flat 50 bps
        // gave away ~5× a whole stable spread on every forced flatten).
        assert_eq!(
            aggressive_hedge_price(dec!(1.0000), Side::Sell, 4, &Symbol::new("USDC/USDT")),
            dec!(0.9990)
        );
        assert_eq!(
            aggressive_hedge_price(dec!(1.0000), Side::Buy, 4, &Symbol::new("USDC/USDT")),
            dec!(1.0010)
        );
        // Majors: 8 bps floor → 24 bps cross.
        assert_eq!(
            aggressive_hedge_price(dec!(100000), Side::Sell, 2, &Symbol::new("BTC/USDT")),
            dec!(99760)
        );
        // Thin alts keep the old 50 bps worst case (20 × 3 = 60, clamped).
        assert_eq!(
            aggressive_hedge_price(dec!(10.00), Side::Sell, 2, &Symbol::new("TIA/USDT")),
            dec!(9.95)
        );
    }

    #[test]
    fn maker_reprice_chases_buy_when_bid_runs_up_and_edge_holds() {
        // Resting buy at 100.00; the bid has run up to 100.05 (≥ 2 ticks of
        // 0.01 past us), and the hedge can still sell at 100.20 (clears fees).
        // → repost at the improved fresh bid (100.05 + 1 improve tick = 100.06).
        let target = maker_reprice_target(
            Side::Buy,
            dec!(100.00),
            dec!(100.05),
            dec!(100.10),
            dec!(100.20),
            dec!(0.001), // maker fee
            dec!(0),     // hedge fee
            2,           // reprice_ticks
            1,           // improve_ticks
            dec!(0.01),  // tick
        );
        assert_eq!(target, Some(dec!(100.06)));
    }

    #[test]
    fn maker_reprice_holds_when_touch_has_not_moved_enough() {
        // Bid only moved 1 tick (< reprice_ticks = 2) → don't chase.
        let target = maker_reprice_target(
            Side::Buy,
            dec!(100.00),
            dec!(100.01),
            dec!(100.10),
            dec!(100.50),
            dec!(0.001),
            dec!(0),
            2,
            1,
            dec!(0.01),
        );
        assert_eq!(target, None);
    }

    #[test]
    fn maker_reprice_refuses_to_chase_into_a_sub_fee_fill() {
        // Bid ran up plenty, but the hedge sell (100.04) no longer clears the
        // improved fill (100.06) + fees → hold rather than chase into a loss.
        let target = maker_reprice_target(
            Side::Buy,
            dec!(100.00),
            dec!(100.05),
            dec!(100.10),
            dec!(100.04),
            dec!(0.001),
            dec!(0),
            2,
            1,
            dec!(0.01),
        );
        assert_eq!(target, None);
    }

    #[test]
    fn maker_reprice_chases_sell_when_ask_runs_down_and_edge_holds() {
        // Resting sell at 100.00; the ask has fallen to 99.95 (≥ 2 ticks down),
        // hedge can still buy at 99.80 (under our improved proceeds net fees).
        // → repost at improved fresh ask (99.95 − 1 improve tick = 99.94).
        let target = maker_reprice_target(
            Side::Sell,
            dec!(100.00),
            dec!(99.90),
            dec!(99.95),
            dec!(99.80),
            dec!(0.001),
            dec!(0),
            2,
            1,
            dec!(0.01),
        );
        assert_eq!(target, Some(dec!(99.94)));
    }

    #[test]
    fn maker_reprice_disabled_when_ticks_zero() {
        assert_eq!(
            maker_reprice_target(
                Side::Buy,
                dec!(100.00),
                dec!(101.00),
                dec!(101.10),
                dec!(200.00),
                dec!(0.001),
                dec!(0),
                0,
                1,
                dec!(0.01),
            ),
            None
        );
    }

    #[test]
    fn triangular_cascade_sizes_each_leg_from_prior_fill() {
        // Leg 1: Buy BTC/USDT @ 100, filled 0.01 BTC → hold 0.01 BTC; input 1 USDT.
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

        // Leg 2: Buy ETH/BTC @ 0.05 spending the 0.01 BTC → order qty = 0.2 ETH.
        let qty2 = triangular_leg_order_qty(
            &Symbol::new("ETH/BTC"),
            Side::Buy,
            &asset,
            amount,
            dec!(0.05),
        )
        .unwrap();
        assert_eq!(qty2, dec!(0.2));

        // Leg 3: Sell ETH/USDT — holding 0.2 ETH, order qty = 0.2 (base units).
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
        // ETH/USDT at $2262.00, 5 bps slippage, tick=0.01 (price_scale=2).
        // Expected: 2263.131 → round up to 2 dp = 2263.14.
        // The Decimal's string MUST have at most 2 decimal places — anything
        // more triggers Binance `-1111: Parameter 'price' has too much precision`.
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
            "with_slippage produced {s} ({decimals} decimals) — exceeds price_scale=2"
        );
        assert_eq!(s, "2263.14");
    }

    #[test]
    fn buy_with_subtick_input_still_rounds_to_price_scale() {
        // Some venues quote with sub-tick precision (e.g. 2262.345).
        // Slippage multiplication doesn't change that — rounding does.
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

    // ---- held-position exit decision (plan_held_exit) ----

    use crate::config::HoldExitConfig;

    // A thin alt: family stop = 30 bps, qty scale = 4. buy=100 → breakeven 101.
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
        // Recovered to breakeven → profitable exit, whole position.
        let p = plan(dec!(101), 0).expect("breakeven exit");
        assert_eq!(p.kind, HeldExitKind::Breakeven);
        assert_eq!(p.quantity, dec!(1));
        // Below breakeven, no stop, no age horizon → keep holding.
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

    #[test]
    fn decay_target_exits_at_controlled_loss_as_it_ages() {
        let cfg = HoldExitConfig {
            decay_to_stop: true,
            ..Default::default()
        };
        // buy=100, breakeven=101, flat stop 50 → floor 99.5, horizon 100s.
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
        // Fully aged: target == floor 99.5 → a 99.6 bid exits short of breakeven.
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
        // (stop trips). Same inputs, different outcome — the whole point.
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
        // Same bid, no reverse edge → keep holding.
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
        // Voluntary breakeven exit of 100 units → one quarter tranche.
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
        // Forced stop exit ignores laddering — dump the whole remainder.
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
        // Tranche that would strand sub-min-notional dust → sell the whole lot.
        // qty 0.06 → tranche 0.015, remainder 0.045 × 101 ≈ $4.5 < $5 min → full.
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
                fees: TradingFees { maker_bps: Decimal::ZERO, taker_bps: dec!(10) },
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
            Ok(RestingOrderAck { exchange: self.id.clone(), order_id: "resting-1".to_string() })
        }
        async fn poll_order(&self, _symbol: &Symbol, _order_id: &str) -> Result<OrderState> {
            Ok(self.state.lock().unwrap().clone())
        }
        async fn cancel_resting_order(&self, _symbol: &Symbol, _order_id: &str) -> Result<()> {
            *self.cancelled.lock().unwrap() += 1;
            Ok(())
        }
    }

    fn engine(venue: Arc<RestingVenue>, hold_exit: crate::config::HoldExitConfig) -> ExecutionEngine {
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
            1,
            Decimal::ZERO,
            2,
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
        assert!(engine.held_positions_snapshot()[0].resting_exit_order_id.is_none());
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
        // cancelled, not orphaned on the venue.
        let venue = RestingVenue::new(open(), false);
        let engine = engine(Arc::clone(&venue), crate::config::HoldExitConfig::default());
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
}
