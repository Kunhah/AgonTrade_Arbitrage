use crate::aggregator::Aggregator;
use crate::config::{AllocationConfig, BotConfig, BotOwner, SymbolConfig, shadow_enabled};
use crate::database::models::{OpportunityRecord, TradeRecord};
use crate::database::{PgClient, RedisStateClient};
use crate::domain::{
    ArbOpportunity, ExchangeId, ExecutionFeedback, ExecutionStatus, MarketEvent, Symbol,
};
use crate::exchange_adapter::ExchangeVenueAdapter;
use crate::exchanges::{ArbExecutorConfig, AtomicArbExecutor};
use crate::execution::ExecutionEngine;
use crate::mock::MockExchange;
use crate::risk::{LiveModeDecision, RiskController, evaluate_live_mode};
use crate::scoring::OpportunityScorer;
use crate::venue::Venue;
use crate::venue_filters::{SymbolFilters, VenueFilterMap, effective_filters_for};
use anyhow::Result;
use chrono::Utc;
use rust_decimal::Decimal;
use rust_decimal::prelude::ToPrimitive;
use rust_decimal_macros::dec;
use serde_json::json;
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, OnceLock};
use std::time::Duration;
use tokio::sync::{mpsc, watch};
use tokio::time::{MissedTickBehavior, interval};
use tracing::{error, info, warn};

/// Sinks the bot writes to during a run. None for the demo runtime, Some
/// when the bot is launched from the multi-tenant runtime with a known
/// owner.
#[derive(Clone, Default)]
pub struct PersistenceSinks {
    pub pg: Option<PgClient>,
    pub redis: Option<RedisStateClient>,
}

/// Build the non-custodial atomic on-chain executor from the
/// `ARB_ATOMIC_EXECUTOR` env var (a JSON `ArbExecutorConfig`). Returns `None`
/// when unset; logs and returns `None` on a malformed value rather than
/// aborting the whole bot - the rest of the strategy keeps running.
fn load_atomic_arb_executor() -> Option<Arc<AtomicArbExecutor>> {
    let raw = std::env::var("ARB_ATOMIC_EXECUTOR").ok()?;
    if raw.trim().is_empty() {
        return None;
    }
    let config: ArbExecutorConfig = match serde_json::from_str(&raw) {
        Ok(config) => config,
        Err(error) => {
            warn!(%error, "ARB_ATOMIC_EXECUTOR is set but not valid JSON; skipping atomic on-chain executor");
            return None;
        }
    };
    match AtomicArbExecutor::new(config) {
        Ok(executor) => {
            info!("atomic on-chain executor enabled (non-custodial ArbitrageExecutor)");
            Some(Arc::new(executor))
        }
        Err(error) => {
            warn!(%error, "failed to build atomic on-chain executor; skipping");
            None
        }
    }
}

pub async fn run(config: BotConfig) -> Result<()> {
    let (_shutdown_tx, shutdown_rx) = watch::channel(false);
    run_inner(config, shutdown_rx, true, PersistenceSinks::default()).await
}

pub async fn run_with_shutdown(
    config: BotConfig,
    shutdown_rx: watch::Receiver<bool>,
    sinks: PersistenceSinks,
) -> Result<()> {
    run_inner(config, shutdown_rx, false, sinks).await
}

async fn run_inner(
    config: BotConfig,
    mut shutdown_rx: watch::Receiver<bool>,
    listen_for_ctrl_c: bool,
    sinks: PersistenceSinks,
) -> Result<()> {
    // Profile workers are spawned quickly by the multi-tenant manager, but each
    // one performs a burst of DNS, TLS, venue metadata and balance work before
    // reaching its steady-state loop. Merely sleeping between spawns does not
    // bound that work: slow bootstraps overlap until every active profile is in
    // flight. Keep the expensive phase process-wide and bounded while leaving
    // already-running profiles fully concurrent.
    let startup_permit = profile_startup_semaphore()
        .acquire()
        .await
        .expect("profile startup semaphore never closes");
    // Shadow / paper mode: real live market data in, simulated fills out, zero
    // real orders. Enabled per-profile via the dashboard "paper trade" toggle
    // (`config.paper_trading`) or globally via the `ARB_SHADOW` env override.
    let shadow_mode = config.paper_trading || shadow_enabled();
    let exchanges = build_exchanges(&config, shadow_mode)?;
    let fee_map = build_fee_map(&exchanges);
    // Query each adapter for live LOT_SIZE/PRICE_FILTER/NOTIONAL values and merge
    // them into per-symbol caps that override the family defaults when stricter.
    // Failures produce an empty map for that (venue, symbol) and the defaults apply.
    let effective_filters = fetch_effective_symbol_filters(&exchanges, &config.symbols).await;

    let (market_tx, mut market_rx) = mpsc::channel::<MarketEvent>(2048);
    let (opp_tx, opp_rx) = mpsc::channel::<ArbOpportunity>(256);
    let (feedback_tx, mut feedback_rx) = mpsc::channel(512);

    let market_tasks = spawn_market_data_tasks(&exchanges, &market_tx);
    drop(market_tx);

    // Funding-rate poller for cash-and-carry. Walks every venue each minute; spot
    // venues answer with no data, perp venues return live funding/mark/index into
    // the shared cache the carry scorer reads.
    let funding_cache = crate::funding::FundingCache::new();
    let funding_task = crate::funding::spawn_funding_poller(
        exchanges.clone(),
        funding_cache.clone(),
        crate::funding::DEFAULT_FUNDING_POLL,
    );

    // Per-(route, pair) survival-rate and net-edge tracker. Folds every execution
    // outcome into a tally and periodically logs where edge survives.
    let survival = crate::survival::SurvivalTracker::new();
    let survival_task = crate::survival::spawn_survival_reporter(
        survival.clone(),
        crate::survival::DEFAULT_REPORT_EVERY,
    );

    // Cash-and-carry position manager. Detects recommended long-spot/short-perp
    // carries (funding APR - fees - basis), opens those clearing the margin/leverage
    // gate, accrues funding, and exits on funding flip / APR decay / basis blowout /
    // max hold. Paper and observe modes book simulated positions; in LIVE mode it
    // refuses real perp orders unless the operator sets ARB_CARRY_LIVE=1.
    let carry_live_opt_in = std::env::var("ARB_CARRY_LIVE").ok().as_deref() == Some("1");
    let carry_execute = shadow_mode || carry_live_opt_in;
    if !shadow_mode && carry_live_opt_in {
        warn!("ARB_CARRY_LIVE=1 - carry manager will place REAL spot+perp orders");
    }
    let carry_persist = match (&sinks.pg, &config.owner) {
        (Some(pg), Some(owner)) => Some(crate::carry_position::CarryPersistence {
            pg: pg.clone(),
            user_id: owner.user_id.clone(),
            profile_id: owner.profile_id.to_string(),
        }),
        _ => None,
    };
    let carry_task = crate::carry_position::spawn_carry_manager(
        exchanges.clone(),
        funding_cache.clone(),
        crate::carry_position::CarryManagerConfig::from_env(),
        crate::carry_position::DEFAULT_CARRY_MANAGE_EVERY,
        carry_execute,
        carry_persist,
    );

    // Perp-to-perp spread convergence signals. Scores the same contract across
    // two derivative venues against that pair's own baseline offset, so only
    // the *deviation* counts as edge rather than the persistent gap a raw
    // scanner would advertise. Signal-only: it maintains baselines and logs
    // candidates, opening nothing. Idles unless two derivative venues are
    // configured.
    let perp_spread_task = crate::perp_spread::spawn_perp_spread_detector(
        exchanges.clone(),
        funding_cache.clone(),
        crate::perp_spread::SpreadBaselines::new(),
        crate::perp_spread::PerpSpreadConfig::from_env(),
        crate::perp_spread::DEFAULT_PERP_SPREAD_SCAN_EVERY,
    );

    let any_production_leg = config
        .exchange_venues
        .iter()
        .any(|exchange| !exchange.exchange.is_testnet);
    // In shadow mode ShadowVenue intercepts place_order, so no order reaches a real
    // venue and the live-mode gate would block execution for nothing. Force the
    // decision and announce it loudly.
    let live_mode = if shadow_mode {
        warn!(
            "shadow-mode: ENABLED \u{2014} real market data + simulated fills against the live L2 book; NO real orders will be placed"
        );
        LiveModeDecision::AllTestnet
    } else {
        evaluate_live_mode(config.live_mode, any_production_leg)
    };
    log_live_mode_decision(&live_mode);

    let risk = Arc::new(RiskController::new(config.risk.clone()));
    let mut engine = ExecutionEngine::new(
        exchanges.clone(),
        config.execution.max_concurrent_executions,
        Arc::clone(&risk),
        live_mode,
        config.execution.hold_on_failed_sell,
        config.execution.auto_resell_held_breakeven,
        config.execution.breakeven_safety_bps,
        config.execution.prevent_half_fills,
        config.execution.max_held_positions,
        config.execution.max_hold_secs,
        config.execution.hold_stop_loss_bps,
        config.execution.maker_resting_ttl_ms,
        config.execution.maker_edge_exit_buffer_bps,
        config.execution.maker_edge_exit_grace_polls,
        config.execution.maker_improve_ticks,
        config.execution.maker_reprice_ticks,
    )
    .with_hold_exit_config(config.execution.hold_exit.clone())
    .with_grid_range_gate(
        config
            .execution
            .delayed_exit
            .stablecoin_require_observed_range,
    );
    // Optional non-custodial atomic on-chain executor (env-configured, same
    // pattern as the other ARB_* on-chain knobs). When present, a cross-DEX
    // opportunity on whitelisted routers runs as one atomic transaction.
    if let Some(atomic_arb) = load_atomic_arb_executor() {
        engine = engine.with_atomic_arb(atomic_arb);
    }
    let execution = Arc::new(engine);
    if let (Some(redis), Some(owner)) = (&sinks.redis, &config.owner) {
        let profile_id = owner.profile_id.to_string();
        match redis.load_held_positions(&owner.user_id, &profile_id).await {
            Ok(rows) => {
                let candidates = rows
                    .into_iter()
                    .map(|row| crate::execution::HeldPositionPublic {
                        symbol: row.symbol,
                        venue: row.venue,
                        quantity: row.quantity,
                        buy_executed_price: row.buy_executed_price,
                        breakeven_sell_price: row.breakeven_sell_price,
                        target_exit_price: row.target_exit_price,
                        strategy: row.strategy,
                        held_since_ms: row.held_since_ms,
                        venue_fee_bps: row.venue_fee_bps,
                        price_scale: row.price_scale,
                        opportunity_db_id: row.opportunity_db_id,
                        expected_edge_bps: row.expected_edge_bps,
                        current_bid: row.current_bid,
                        unrealized_pnl_quote: row.unrealized_pnl_quote,
                        resting_exit_order_id: row.resting_exit_order_id,
                        resting_exit_price: row.resting_exit_price,
                        resting_exit_quantity: row.resting_exit_quantity,
                    })
                    .collect();
                let restored = execution.restore_held_positions(candidates).await;
                if restored > 0 {
                    warn!(restored, %profile_id,
                        "restored and balance-reconciled held positions after restart");
                }
            }
            Err(error) => warn!(%error, %profile_id, "failed to load held-position journal"),
        }
    }
    let execution_task = tokio::spawn(Arc::clone(&execution).run(opp_rx, feedback_tx));

    // Venues trading a derivative market are excluded from instant taker/maker
    // pairing: their gap vs spot is basis, realized only at convergence, and pairing
    // them books unrealizable P&L. allow_derivative_instant_arb re-admits them.
    let derivative_venues: std::collections::HashSet<_> =
        if config.execution.allow_derivative_instant_arb {
            Default::default()
        } else {
            exchanges
                .iter()
                .filter(|venue| venue.is_derivative())
                .map(|venue| venue.id().clone())
                .collect()
        };
    // Pools are barred from *resting* a maker order - there is no queue to rest
    // in, so a "maker" fill there is a swap booked at the wrong fee. They stay
    // eligible as the hedge leg, which is what a swap actually is. The same set
    // is exempt from the price-frozen rule, because a pool has no feed to go
    // stale (see `ExchangeType::is_amm`).
    let amm_venues: std::collections::HashSet<_> = exchanges
        .iter()
        .filter(|venue| venue.is_amm())
        .map(|venue| venue.id().clone())
        .collect();
    if !amm_venues.is_empty() {
        tracing::info!(
            venues = ?amm_venues,
            "AMM venues: barred from the resting leg of maker-then-hedge (still eligible to \
             hedge), and exempt from the price-frozen check"
        );
    }
    if !derivative_venues.is_empty() {
        tracing::info!(
            venues = ?derivative_venues,
            "derivative venues excluded from instant cross-venue arbitrage (basis ≠ edge; carry strategy owns these)"
        );
    }
    // Gas is a live cost, not a config constant. Seed from config, then let the
    // refresher keep it current for as long as the bot runs - see
    // `crate::gas_oracle`. Pure-CEX profiles produce an empty map and skip the
    // refresher entirely.
    let gas_costs = Arc::new(crate::gas_oracle::GasCosts::new(build_gas_cost_map(
        &config.exchange_venues,
    )));
    let gas_venues = build_gas_venues(&config.exchange_venues);
    if !gas_venues.is_empty() {
        crate::gas_oracle::spawn_gas_refresher(
            Arc::clone(&gas_costs),
            gas_venues,
            crate::gas_oracle::DEFAULT_REFRESH_INTERVAL,
        );
        // Surfaced once at startup: "can this strategy clear its own gas at
        // this size" is a question worth answering before the run rather than
        // after a week of no fills.
        crate::gas_oracle::log_gas_budget(
            &gas_costs,
            config
                .symbols
                .first()
                .and_then(|symbol| symbol.trade_notional_usd),
        );
    }

    let mut strategy =
        Aggregator::with_effective_filters(config.symbols.clone(), effective_filters)
            .with_maker_config(
                config.execution.execution_style,
                build_maker_fee_map(&exchanges),
            )
            .with_maker_improve_ticks(config.execution.maker_improve_ticks)
            .with_delayed_exit_config(config.execution.delayed_exit.clone())
            .with_allocation(AllocationConfig::from_execution(&config.execution))
            .with_gas_costs(Arc::clone(&gas_costs))
            .with_derivative_venues(derivative_venues)
            .with_amm_venues(amm_venues)
            .with_triangles(
                config.execution.execution_style,
                config.execution.triangles.clone(),
            );
    // Depth sizing needs a warm cache before it can do anything, so start the
    // refresher here and let the first sweeps land while the quote streams come
    // up. Until an entry exists for both legs of a pair, sizing simply uses the
    // top-of-book clamp it always did.
    if config.execution.depth_sizing_enabled {
        let cache = Arc::new(crate::depth_cache::DepthCache::new(
            crate::depth_cache::DEFAULT_MAX_AGE,
        ));
        crate::depth_cache::spawn_refresher(
            Arc::clone(&cache),
            exchanges.clone(),
            config.symbols.iter().map(|s| s.symbol.clone()).collect(),
            crate::depth_cache::DEFAULT_REFRESH_INTERVAL,
        );
        strategy = strategy.with_depth_cache(cache);
    }
    // The stablecoin grid measures how far a pair travels from the tape it has
    // personally seen, which is empty at boot. Seed it from venue daily bars so
    // a restart does not cost a window of entries on the slow-oscillating
    // markets the strategy is for - see `grid_range_cache`.
    if config.execution.delayed_exit.stablecoin_repeg_enabled {
        let cache = Arc::new(crate::grid_range_cache::GridRangeCache::new(
            crate::grid_range_cache::DEFAULT_MAX_AGE,
        ));
        crate::grid_range_cache::spawn_refresher(
            Arc::clone(&cache),
            config
                .exchange_venues
                .iter()
                .map(|venue| {
                    (
                        venue.id.clone(),
                        venue.exchange.exchange_type.clone(),
                        venue
                            .symbols
                            .iter()
                            .map(|binding| binding.canonical.clone())
                            .collect(),
                    )
                })
                .collect(),
            crate::grid_range_cache::DEFAULT_LOOKBACK_DAYS,
            crate::grid_range_cache::DEFAULT_REFRESH_INTERVAL,
        );
        strategy = strategy.with_grid_range_cache(cache);
    }
    let mut scorer = OpportunityScorer::new(config.scoring.clone());

    snapshot_initial_balances(&sinks, &config.owner, &exchanges).await;
    if let (Some(redis), Some(owner)) = (&sinks.redis, &config.owner) {
        let mode_label = if shadow_mode {
            "paper"
        } else if config.live_mode {
            "live"
        } else {
            "simulation"
        };
        let _ = redis.set_mode(&owner.user_id, mode_label).await;
        let _ = redis.set_status(&owner.user_id, "running").await;
        let _ = redis.set_started_at(&owner.user_id).await;
        let pid = owner.profile_id.to_string();
        let _ = redis
            .record_log(
                &owner.user_id,
                Some(&pid),
                "info",
                &format!(
                    "bot started in {} mode with {} exchange(s) and {} symbol(s)",
                    mode_label,
                    exchanges.len(),
                    config.symbols.len()
                ),
            )
            .await;
    }

    // Periodic balance reconciliation. Runs in the same tokio runtime so it
    // shares the exchange HTTP clients' connection pools and obeys the same
    // shutdown signal as the rest of the bot.
    let reconcile_task = spawn_balance_reconciler(
        exchanges.clone(),
        sinks.clone(),
        config.owner.clone(),
        shutdown_rx.clone(),
    );

    let held_task = spawn_held_positions_publisher(
        Arc::clone(&execution),
        sinks.clone(),
        config.owner.clone(),
        shutdown_rx.clone(),
    );

    // Everything that fans out during profile initialization is complete.
    // Admit the next waiting profile before entering this worker's long-lived
    // event loop.
    drop(startup_permit);

    // Proof of life. Everything else the operator can see - trades, near-misses,
    // opportunities - is downstream of a quote arriving, so when no quotes
    // arrive the dashboard is empty in exactly the same way as a bot that
    // crashed at startup or a market that never moved. This says which, naming
    // the venues that are actually feeding it.
    let mut heartbeat = interval(HEARTBEAT_INTERVAL);
    heartbeat.set_missed_tick_behavior(MissedTickBehavior::Delay);
    heartbeat.tick().await;
    let mut quotes_since_heartbeat: HashMap<ExchangeId, u64> = HashMap::new();
    let mut peg_window: HashMap<(Symbol, ExchangeId), PegWindow> = HashMap::new();
    let mut symbols_since_heartbeat: HashSet<Symbol> = HashSet::new();

    loop {
        tokio::select! {
            _ = heartbeat.tick() => {
                let summary = if quotes_since_heartbeat.is_empty() {
                    "no quotes received from any venue - the bot is running but its \
                     market feed is silent; nothing downstream can happen"
                        .to_string()
                } else {
                    let mut seen: Vec<String> = quotes_since_heartbeat
                        .iter()
                        .map(|(venue, count)| format!("{venue}={count}"))
                        .collect();
                    seen.sort();
                    format!("alive: quotes received in the last minute ({})", seen.join(", "))
                };
                if let (Some(redis), Some(owner)) = (&sinks.redis, &config.owner) {
                    let profile_id = owner.profile_id.to_string();
                    let _ = redis
                        .record_log(
                            &owner.user_id,
                            Some(&profile_id),
                            if quotes_since_heartbeat.is_empty() { "warn" } else { "info" },
                            &summary,
                        )
                        .await;
                    // How far off peg each stablecoin market actually went this
                    // minute. Without it there is no way to tell a pair that
                    // never dipped from one that dipped and was rejected, and
                    // no way to judge whether the configured entry bar is
                    // reachable on this market at all.
                    for line in peg_report_lines(&peg_window) {
                        let _ = redis
                            .record_log(&owner.user_id, Some(&profile_id), "info", &line)
                            .await;
                    }
                    // A configured market whose feed is silent looks exactly
                    // like one that was quoted and rejected: both are an empty
                    // near-miss list. Only this line separates them.
                    if let Some(line) =
                        silent_market_line(&config.symbols, &symbols_since_heartbeat)
                    {
                        let _ = redis
                            .record_log(&owner.user_id, Some(&profile_id), "warn", &line)
                            .await;
                    }
                }
                quotes_since_heartbeat.clear();
                peg_window.clear();
                symbols_since_heartbeat.clear();
            }
            maybe_event = market_rx.recv() => {
                let Some(event) = maybe_event else {
                    break;
                };
                *quotes_since_heartbeat
                    .entry(event.quote.exchange.clone())
                    .or_default() += 1;
                symbols_since_heartbeat.insert(event.quote.symbol.clone());
                if crate::config::is_stable_pair(&event.quote.symbol.0) {
                    peg_window
                        .entry((event.quote.symbol.clone(), event.quote.exchange.clone()))
                        .or_default()
                        .observe(event.quote.best_bid, event.quote.best_ask);
                }
                // The venue's latest_quote cache is already updated (the adapter caches before
                // emitting), so poke the deferred-resell loop to re-check held positions against
                // this bid. One atomic load when nothing is held.
                execution.wake_resell();
                if let Some(opportunity) = handle_market_event(
                    event,
                    &sinks,
                    &config.owner,
                    &mut strategy,
                    &scorer,
                    &fee_map,
                    &config,
                ).await {
                    if dispatch_opportunity(&opp_tx, opportunity).is_err() {
                        break;
                    }
                }
            }
            maybe_feedback = feedback_rx.recv() => {
                let Some(feedback) = maybe_feedback else {
                    break;
                };
                persist_execution(&sinks, &config.owner, &feedback).await;
                survival.record(&feedback);
                // Arm the detector's post-fill dwell so a path whose trade just consumed
                // liquidity can't be re-taken until the touch genuinely moves.
                strategy.on_execution_feedback(&feedback);
                scorer.record(feedback);
            }
            _ = shutdown_rx.changed() => {
                info!("shutdown requested");
                break;
            }
            signal = tokio::signal::ctrl_c(), if listen_for_ctrl_c => {
                signal?;
                info!("shutdown signal received");
                break;
            }
        }
    }

    drop(opp_tx);
    // These tasks used to be detached. Most eventually noticed the receiver
    // disappearing, but a quiet socket/reconnect path could survive a profile
    // stop and keep consuming CPU, memory and file descriptors indefinitely.
    market_tasks.abort_all();
    execution_task.await?;
    reconcile_task.abort();
    held_task.abort();
    funding_task.abort();
    // Final survival snapshot on shutdown so the run's verdict is in the log.
    survival.log_summary();
    survival_task.abort();
    carry_task.abort();
    perp_spread_task.abort();
    if let (Some(redis), Some(owner)) = (&sinks.redis, &config.owner) {
        let pid = owner.profile_id.to_string();
        let _ = redis.set_status(&owner.user_id, "stopped").await;
        let _ = redis.clear_started_at(&owner.user_id).await;
        let _ = redis
            .record_log(&owner.user_id, Some(&pid), "info", "bot stopped")
            .await;
    }
    Ok(())
}

fn log_live_mode_decision(decision: &LiveModeDecision) {
    match decision {
        LiveModeDecision::AllTestnet => {
            info!("live-mode: all exchanges configured against testnet/sandbox");
        }
        LiveModeDecision::LiveAllowed => {
            warn!(
                "live-mode: real-money execution ENABLED (profile=live, ARB_ALLOW_LIVE_MODE=true)"
            );
        }
        LiveModeDecision::Blocked(reason) => {
            warn!(
                reason,
                "live-mode: BLOCKED \u{2014} no orders will be placed"
            );
        }
    }
}

/// Render one line per stablecoin market observed this window, deepest dip
/// first - the deepest dip is the one that decides whether the grid can trade,
/// so it should be the first thing read. Empty when no stablecoin market was
/// seen, which keeps the log quiet for volatile-only bots.
fn peg_report_lines(peg_window: &HashMap<(Symbol, ExchangeId), PegWindow>) -> Vec<String> {
    let mut rows: Vec<(&Symbol, &ExchangeId, &PegWindow)> = peg_window
        .iter()
        .map(|((symbol, venue), window)| (symbol, venue, window))
        .collect();
    rows.sort_by(|left, right| {
        right
            .2
            .deepest_dip_bps
            .cmp(&left.2.deepest_dip_bps)
            .then_with(|| left.0.0.cmp(&right.0.0))
    });
    // The activity log is a capped list, so an unbounded report would evict the
    // errors and warnings an operator actually needs within a few minutes. The
    // rows are already deepest-dip first, so truncating keeps the markets that
    // decide whether the grid can trade and drops the ones sitting on par.
    let dropped = rows.len().saturating_sub(PEG_REPORT_MAX_LINES);
    let mut lines: Vec<String> = rows
        .iter()
        .take(PEG_REPORT_MAX_LINES)
        .map(|(symbol, venue, window)| {
            let verdict = if window.is_parked() {
                let closest = window.closest_to_par_bps.unwrap_or_default().round_dp(2);
                format!(
                    " - PARKED, not oscillating: closest approach to par all window was \
                     {closest} bps, so this is the market's price, not a dip. A grid entering \
                     here buys and holds rather than round-trips"
                )
            } else {
                String::new()
            };
            format!(
                "peg {symbol} on {venue}: now {:+.2} bps from par, deepest dip {:.2} bps \
                 below par, best bid {:.2} bps above par (last minute){verdict}",
                window.last_mid_bps.round_dp(2),
                window.deepest_dip_bps.max(Decimal::ZERO).round_dp(2),
                window.highest_premium_bps.max(Decimal::ZERO).round_dp(2),
            )
        })
        .collect();
    if dropped > 0 {
        lines.push(format!(
            "peg: {dropped} further stablecoin market(s) held closer to par than the ones above"
        ));
    }
    lines
}

/// The one line that separates "this market was quoted and rejected" from "this
/// market was never quoted at all".
///
/// Every row an operator can see - trades, near-misses, peg lines - is emitted
/// downstream of an arriving quote for that symbol. A configured market whose
/// feed is silent therefore produces nothing anywhere, which is indistinguishable
/// in the dashboard from a market that is being evaluated and simply never
/// qualifies. Returns `None` when every configured market was quoted, and folds
/// all silent markets into a single line so the capped log is not flooded by a
/// bot configured for many pairs.
fn silent_market_line(configured: &[SymbolConfig], seen: &HashSet<Symbol>) -> Option<String> {
    let mut silent: Vec<&str> = configured
        .iter()
        .map(|cfg| cfg.symbol.0.as_str())
        .filter(|symbol| !seen.contains(&Symbol::new(*symbol)))
        .collect();
    silent.sort_unstable();
    silent.dedup();
    if silent.is_empty() {
        return None;
    }
    let shown = silent
        .iter()
        .take(SILENT_MARKETS_NAMED)
        .copied()
        .collect::<Vec<_>>()
        .join(", ");
    let remainder = silent.len().saturating_sub(SILENT_MARKETS_NAMED);
    let tail = if remainder > 0 {
        format!(" (+{remainder} more)")
    } else {
        String::new()
    };
    Some(format!(
        "no quotes at all for {shown}{tail} in the last minute - these markets produce no trades \
         and no near-misses because nothing is arriving to evaluate; check the pair is listed on \
         the selected venue and spelled the way that venue spells it"
    ))
}

/// One heartbeat window's peg observations for a single stablecoin market.
///
/// The grid only ever buys *below* par, so the number that decides whether it
/// can trade at all is how far under 1.0000 the ask actually got - not the
/// average, and not where it sits at the moment the window closes. A dip that
/// lasted two seconds is a tradeable dip; reporting only the closing price
/// hides it completely. So keep the extreme, and report the latest alongside it
/// for context.
#[derive(Debug, Clone, Copy)]
struct PegWindow {
    /// Signed deviation of the current mid from the peg, in bps. Negative is
    /// below par.
    last_mid_bps: Decimal,
    /// Deepest the ask got below par during the window, in bps. This is the
    /// number to compare against the bot's entry bar; it is 0 when the ask
    /// never traded under 1.0000.
    deepest_dip_bps: Decimal,
    /// Highest the bid got above par, in bps - the exit side of the same
    /// round trip, and what says whether a filled grid level could unwind.
    highest_premium_bps: Decimal,
    /// Closest the mid ever got *back* to par during the window, in bps of
    /// absolute distance. `None` until the first sample.
    ///
    /// This is what separates a depeg from a repricing, and the distinction
    /// decides whether the market is tradeable at all. A market that dipped 40
    /// bps and came back to 2 bps oscillated, and the grid can round-trip it. A
    /// market whose closest approach all window was 39 bps is simply *priced*
    /// at a 40 bps discount - buying it is not buying a dip, it is acquiring a
    /// depreciated asset that no one is obliged to redeem at par.
    closest_to_par_bps: Option<Decimal>,
}

/// How far below par a market must get before "did it come back?" is a question
/// worth asking. Below this, ordinary tick noise around the peg would be
/// reported as a failure to retrace.
const PARKED_MIN_DIP_BPS: Decimal = dec!(5);

impl PegWindow {
    fn observe(&mut self, bid: Decimal, ask: Decimal) {
        if bid > Decimal::ZERO && ask > Decimal::ZERO {
            self.last_mid_bps = ((bid + ask) / dec!(2) - Decimal::ONE) * dec!(10_000);
            let distance = self.last_mid_bps.abs();
            self.closest_to_par_bps = Some(match self.closest_to_par_bps {
                Some(previous) => previous.min(distance),
                None => distance,
            });
        }
        if ask > Decimal::ZERO {
            self.deepest_dip_bps = self
                .deepest_dip_bps
                .max((Decimal::ONE - ask) * dec!(10_000));
        }
        if bid > Decimal::ZERO {
            self.highest_premium_bps = self
                .highest_premium_bps
                .max((bid - Decimal::ONE) * dec!(10_000));
        }
    }

    /// True when the market held its discount instead of retracing - priced
    /// there rather than dipping there.
    ///
    /// A grid entering one of these does not round-trip: it buys a discount
    /// that never closes and holds the position indefinitely. Reported as a
    /// distinct condition because the raw dip number looks *identical* to a
    /// genuine 40 bps depeg, and is the more attractive-looking of the two.
    fn is_parked(&self) -> bool {
        let Some(closest) = self.closest_to_par_bps else {
            return false;
        };
        if self.deepest_dip_bps < PARKED_MIN_DIP_BPS {
            return false;
        }
        // Never retraced even half of its own dip.
        closest * dec!(2) >= self.deepest_dip_bps
    }
}

impl Default for PegWindow {
    fn default() -> Self {
        Self {
            last_mid_bps: Decimal::ZERO,
            deepest_dip_bps: Decimal::ZERO,
            highest_premium_bps: Decimal::ZERO,
            closest_to_par_bps: None,
        }
    }
}

/// How often a running bot records proof of life and the per-venue quote counts
/// behind it. One row per minute per bot is cheap next to the near-miss stream,
/// and it is the only thing that distinguishes "running, market never
/// qualified" from "running, receiving nothing" from "never started".
const HEARTBEAT_INTERVAL: Duration = Duration::from_secs(60);

/// Most peg lines one heartbeat may write. Bounded because the activity log is
/// a capped list shared with errors and warnings.
const PEG_REPORT_MAX_LINES: usize = 6;

/// Most silent markets named individually before the rest become a count.
const SILENT_MARKETS_NAMED: usize = 6;

/// How often the bot rechecks each exchange's balances against its prior
/// snapshot. Long enough that we don't hammer exchange rate limits, short
/// enough that operators see fill drift within a working session.
const RECONCILE_INTERVAL: Duration = Duration::from_secs(60);

/// Spawns a background task that polls every exchange's `balances()`,
/// writes the snapshot to Redis (if available), and warns on per-asset
/// deltas that look like silent fills. The handle is aborted from the main
/// loop on shutdown - we don't need a clean drain since this task only
/// observes state.
fn spawn_balance_reconciler(
    exchanges: Vec<Arc<dyn Venue>>,
    sinks: PersistenceSinks,
    owner: Option<BotOwner>,
    mut shutdown_rx: watch::Receiver<bool>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let mut ticker = interval(RECONCILE_INTERVAL);
        ticker.set_missed_tick_behavior(MissedTickBehavior::Skip);
        // Skip the immediate tick - `snapshot_initial_balances` already ran.
        ticker.tick().await;

        let mut last_snapshot: HashMap<(ExchangeId, String), rust_decimal::Decimal> =
            HashMap::new();

        loop {
            tokio::select! {
                _ = ticker.tick() => {
                    for exchange in &exchanges {
                        match exchange.balances().await {
                            Ok(balances) => {
                                if let (Some(redis), Some(owner)) = (&sinks.redis, &owner) {
                                    let _ = redis
                                        .record_balances(
                                            &owner.user_id,
                                            exchange.id(),
                                            balances.clone(),
                                        )
                                        .await;
                                }

                                for balance in &balances {
                                    let key = (exchange.id().clone(), balance.asset.clone());
                                    if let Some(prev) = last_snapshot.get(&key) {
                                        let delta = balance.free - *prev;
                                        if delta.abs() > rust_decimal::Decimal::ZERO {
                                            info!(
                                                exchange = %exchange.id(),
                                                asset = %balance.asset,
                                                delta = %delta,
                                                free = %balance.free,
                                                "balance delta observed during reconciliation"
                                            );
                                        }
                                    }
                                    last_snapshot.insert(key, balance.free);
                                }
                            }
                            Err(error) => {
                                warn!(
                                    exchange = %exchange.id(),
                                    ?error,
                                    "reconciliation: failed to fetch balances"
                                );
                            }
                        }
                    }
                }
                _ = shutdown_rx.changed() => {
                    return;
                }
            }
        }
    })
}

/// Build the full set of venues for a config (real adapters + mocks),
/// optionally wrapping the real ones in shadow decorators. Exposed for the
/// recorder and backtester run-modes, which need the same venue set the live
/// loop uses. `shadow=false` gives the raw adapters the recorder polls for
/// real depth.
pub fn build_exchanges(config: &BotConfig, shadow: bool) -> Result<Vec<Arc<dyn Venue>>> {
    let mut exchanges: Vec<Arc<dyn Venue>> = config
        .exchange_venues
        .iter()
        .map(ExchangeVenueAdapter::from_config)
        .collect::<Result<Vec<_>>>()?;

    // In shadow mode, decorate each real venue so place_order fills against its live
    // order book. Mock venues are left alone since they already simulate. exchanges
    // is built 1:1 from config.exchange_venues, so zip carries each shadow latency.
    if shadow {
        exchanges = exchanges
            .into_iter()
            .zip(config.exchange_venues.iter())
            .map(|(venue, venue_config)| {
                crate::shadow::ShadowVenue::wrap(venue, venue_config.shadow_latency())
            })
            .collect();
    }

    exchanges.extend(config.mock_exchanges.iter().map(MockExchange::from_config));
    Ok(exchanges)
}

/// Background task that publishes the executor's held-positions and risk
/// snapshots to Redis every few seconds so the dashboard's snapshot
/// reflects current state without the executor needing to push on
/// every change. Light work - just a `held_positions_snapshot()` call
/// + one Redis SET - so a frequent cadence is fine.
fn spawn_held_positions_publisher(
    execution: Arc<crate::execution::ExecutionEngine>,
    sinks: PersistenceSinks,
    owner: Option<BotOwner>,
    mut shutdown_rx: watch::Receiver<bool>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let mut ticker = interval(std::time::Duration::from_secs(2));
        ticker.set_missed_tick_behavior(MissedTickBehavior::Skip);
        loop {
            tokio::select! {
                _ = ticker.tick() => {
                    let Some(owner) = owner.as_ref() else { continue };
                    let Some(redis) = sinks.redis.as_ref() else { continue };
                    publish_held_positions(&execution, redis, owner).await;
                    // Same cadence: limits, exposure and halt state move with
                    // every fill, and the snapshot is one lock and one SET.
                    if let Err(error) = redis
                        .record_risk(
                            &owner.user_id,
                            &owner.profile_id.to_string(),
                            &execution.risk_snapshot(),
                        )
                        .await
                    {
                        warn!(%error, profile_id = %owner.profile_id, "failed to publish risk snapshot");
                    }
                }
                _ = execution.wait_held_journal_change() => {
                    let Some(owner) = owner.as_ref() else { continue };
                    let Some(redis) = sinks.redis.as_ref() else { continue };
                    publish_held_positions(&execution, redis, owner).await;
                }
                _ = shutdown_rx.changed() => break,
            }
        }
    })
}

async fn publish_held_positions(
    execution: &crate::execution::ExecutionEngine,
    redis: &RedisStateClient,
    owner: &BotOwner,
) {
    let entries = execution
        .held_positions_snapshot()
        .into_iter()
        .map(|pos| crate::database::HeldPositionEntry {
            symbol: pos.symbol,
            venue: pos.venue,
            quantity: pos.quantity,
            buy_executed_price: pos.buy_executed_price,
            breakeven_sell_price: pos.breakeven_sell_price,
            current_bid: pos.current_bid,
            unrealized_pnl_quote: pos.unrealized_pnl_quote,
            profile_id: Some(owner.profile_id.to_string()),
            target_exit_price: pos.target_exit_price,
            strategy: pos.strategy,
            held_since_ms: pos.held_since_ms,
            venue_fee_bps: pos.venue_fee_bps,
            price_scale: pos.price_scale,
            opportunity_db_id: pos.opportunity_db_id,
            expected_edge_bps: pos.expected_edge_bps,
            resting_exit_order_id: pos.resting_exit_order_id,
            resting_exit_price: pos.resting_exit_price,
            resting_exit_quantity: pos.resting_exit_quantity,
        })
        .collect();
    if let Err(error) = redis
        .record_held_positions(&owner.user_id, &owner.profile_id.to_string(), entries)
        .await
    {
        warn!(%error, profile_id = %owner.profile_id, "failed to persist held-position journal");
    }
}

/// Query every (venue, symbol) pair for its live trading filters, then
/// merge per-symbol into the strictest cap that satisfies every
/// participating venue. Runs at startup in parallel - one task per
/// (venue, symbol) - so a slow REST round-trip on one venue doesn't
/// stretch out the whole bootstrap.
///
/// Returns `HashMap<Symbol, SymbolFilters>` containing only the symbols
/// for which at least one venue returned filters. Symbols missing from
/// the map fall back to the family defaults in [`crate::config`] inside
/// [`Aggregator::with_effective_filters`].
async fn fetch_effective_symbol_filters(
    exchanges: &[Arc<dyn Venue>],
    symbols: &[SymbolConfig],
) -> HashMap<Symbol, SymbolFilters> {
    // Fan-out: one task per (venue, symbol). `Venue::get_symbol_filters`
    // already converts adapter errors into `None` + a warn log, so this
    // task body just records the result for the merge step below.
    let mut handles = Vec::new();
    for venue in exchanges {
        let venue_id = venue.id().clone();
        for symbol in venue.symbols() {
            let venue = Arc::clone(venue);
            let venue_id_for_task = venue_id.clone();
            let symbol_for_task = symbol.clone();
            handles.push(tokio::spawn(async move {
                let filters = venue.get_symbol_filters(&symbol_for_task).await;
                (venue_id_for_task, symbol_for_task, filters)
            }));
        }
    }

    let mut filter_map = VenueFilterMap::new();
    for handle in handles {
        match handle.await {
            Ok((venue_id, symbol, Some(filters))) => {
                filter_map.insert((venue_id, symbol), filters);
            }
            Ok((_, _, None)) => {}
            Err(error) => {
                warn!(
                    ?error,
                    "filter-fetch task panicked; falling back to defaults"
                );
            }
        }
    }

    // Merge across all venues that actually trade each configured symbol.
    let mut effective = HashMap::new();
    let mut hits = 0usize;
    for sym in symbols {
        let venues: Vec<ExchangeId> = exchanges
            .iter()
            .filter(|v| v.symbols().contains(&sym.symbol))
            .map(|v| v.id().clone())
            .collect();
        if let Some(merged) = effective_filters_for(&sym.symbol, &venues, &filter_map) {
            effective.insert(sym.symbol.clone(), merged);
            hits += 1;
        }
    }
    info!(
        symbols_with_venue_filters = hits,
        symbols_total = symbols.len(),
        "resolved per-symbol trading filters from venue metadata"
    );
    effective
}

fn build_fee_map(exchanges: &[Arc<dyn Venue>]) -> HashMap<ExchangeId, i64> {
    exchanges
        .iter()
        .map(|exchange| {
            (
                exchange.id().clone(),
                exchange
                    .fees()
                    .taker_bps
                    .round_dp(0)
                    .to_i64()
                    .unwrap_or_default(),
            )
        })
        .collect()
}

/// Per-venue gas cost (quote currency / fill) for on-chain venues, seeded from
/// each venue's `OnChainConfig`. CEX venues are absent (zero gas). Consumed by
/// the aggregator's edge gate so a CEX↔DEX opportunity is charged the swap's
/// gas (converted to bps against the trade notional).
///
/// The configured number is only a *seed*: [`build_gas_venues`] describes the
/// same venues to the refresher, which replaces each entry with a live reading
/// on a timer. A venue whose config says zero is still seeded here, because an
/// explicit zero is a claim the operator made and the refresher will correct it
/// on the first tick either way.
fn build_gas_cost_map(
    venues: &[crate::config::ExchangeVenueConfig],
) -> HashMap<ExchangeId, rust_decimal::Decimal> {
    venues
        .iter()
        .filter_map(|venue| {
            venue
                .exchange
                .onchain
                .as_ref()
                .map(|onchain| (venue.id.clone(), onchain.gas_cost_usd))
        })
        .collect()
}

/// Describe each on-chain venue to the gas refresher: which chain, which RPC,
/// and how much gas one swap on it burns.
///
/// The fallback is the larger of the operator's configured estimate and the
/// chain's built-in floor. Taking the max (rather than trusting the config) is
/// deliberate: the common misconfiguration is a gas number left at zero or at
/// an L2 value on a mainnet venue, and both understate the cost in the
/// direction that invents edges.
fn build_gas_venues(
    venues: &[crate::config::ExchangeVenueConfig],
) -> Vec<crate::gas_oracle::GasVenue> {
    venues
        .iter()
        .filter_map(|venue| {
            let onchain = venue.exchange.onchain.as_ref()?;
            let floor = crate::dex_catalog::chain(onchain.chain_id)
                .map(|chain| chain.fallback_gas_cost_usd)
                .unwrap_or(onchain.gas_cost_usd);
            Some(crate::gas_oracle::GasVenue {
                venue_id: venue.id.clone(),
                chain_id: onchain.chain_id,
                rpc_url: onchain.rpc_url.clone(),
                gas_limit: onchain.gas_limit,
                fallback_gas_cost_usd: onchain.gas_cost_usd.max(floor),
            })
        })
        .collect()
}

/// Per-venue maker fee map (bps), mirroring [`build_fee_map`] but reading
/// `maker_bps`. Consumed only by the aggregator's maker-then-hedge path;
/// in taker profiles the aggregator never looks at it.
fn build_maker_fee_map(exchanges: &[Arc<dyn Venue>]) -> HashMap<ExchangeId, i64> {
    exchanges
        .iter()
        .map(|exchange| {
            (
                exchange.id().clone(),
                exchange
                    .fees()
                    .maker_bps
                    .round_dp(0)
                    .to_i64()
                    .unwrap_or_default(),
            )
        })
        .collect()
}

fn spawn_market_data_tasks(
    exchanges: &[Arc<dyn Venue>],
    market_tx: &mpsc::Sender<MarketEvent>,
) -> MarketTasks {
    MarketTasks(
        exchanges
            .iter()
            .map(|exchange| {
                let tx = market_tx.clone();
                let adapter = exchange.clone();
                tokio::spawn(async move {
                    if let Err(error) = adapter.stream_quotes(tx).await {
                        error!(exchange = %adapter.id(), ?error, "market-data stream stopped");
                    }
                })
            })
            .collect(),
    )
}

/// Tokio detaches a task when its `JoinHandle` is dropped. Profile startup has
/// several fallible awaits after market streams begin, so plain handles would
/// leak on every early return as well as on an explicit profile stop.
struct MarketTasks(Vec<tokio::task::JoinHandle<()>>);

impl MarketTasks {
    fn abort_all(&self) {
        for task in &self.0 {
            task.abort();
        }
    }
}

impl Drop for MarketTasks {
    fn drop(&mut self) {
        self.abort_all();
    }
}

fn profile_startup_semaphore() -> &'static tokio::sync::Semaphore {
    static SEMAPHORE: OnceLock<tokio::sync::Semaphore> = OnceLock::new();
    SEMAPHORE.get_or_init(|| {
        let permits = std::env::var("ARB_PROFILE_START_CONCURRENCY")
            .ok()
            .and_then(|value| value.parse::<usize>().ok())
            .unwrap_or(2)
            .clamp(1, 8);
        info!(permits, "profile startup concurrency configured");
        tokio::sync::Semaphore::new(permits)
    })
}

async fn snapshot_initial_balances(
    sinks: &PersistenceSinks,
    owner: &Option<BotOwner>,
    exchanges: &[Arc<dyn Venue>],
) {
    let (Some(redis), Some(owner)) = (&sinks.redis, owner) else {
        return;
    };
    for exchange in exchanges {
        match exchange.balances().await {
            Ok(balances) => {
                let _ = redis
                    .record_balances(&owner.user_id, exchange.id(), balances)
                    .await;
            }
            Err(error) => {
                error!(exchange = %exchange.id(), ?error, "failed to snapshot balances");
            }
        }
    }
}

async fn handle_market_event(
    event: MarketEvent,
    sinks: &PersistenceSinks,
    owner: &Option<BotOwner>,
    strategy: &mut Aggregator,
    scorer: &OpportunityScorer,
    fee_map: &HashMap<ExchangeId, i64>,
    config: &BotConfig,
) -> Option<ArbOpportunity> {
    if let (Some(redis), Some(owner)) = (&sinks.redis, owner) {
        let _ = redis.record_quote(&owner.user_id, &event.quote).await;
    }

    let mut opportunity =
        match strategy.on_market_event(event, fee_map, scorer.stats(), &config.scoring) {
            Some(opportunity) => opportunity,
            None => {
                // No trade this tick. If the engine captured a throttled near-miss, push it to
                // the dashboard so the operator can debug why the pair isn't trading.
                if let Some(miss) = strategy.take_near_miss() {
                    if let (Some(redis), Some(owner)) = (&sinks.redis, owner) {
                        let profile_id = owner.profile_id.to_string();
                        let _ = redis
                            .record_near_miss(&owner.user_id, Some(&profile_id), &miss)
                            .await;
                    }
                }
                return None;
            }
        };

    if let (Some(redis), Some(owner)) = (&sinks.redis, owner) {
        let profile_id = owner.profile_id.to_string();
        let _ = redis
            .record_opportunity(&owner.user_id, Some(&profile_id), &opportunity)
            .await;
        let _ = redis
            .record_log(
                &owner.user_id,
                Some(&profile_id),
                "info",
                &format!(
                    "detected {} {}\u{2192}{} edge {} bps qty {}",
                    opportunity.symbol,
                    opportunity.buy_exchange,
                    opportunity.sell_exchange,
                    opportunity.net_edge_bps,
                    opportunity.quantity
                ),
            )
            .await;
    }
    if let (Some(pg), Some(owner)) = (&sinks.pg, owner) {
        let record = OpportunityRecord {
            user_id: owner.user_id.clone(),
            profile_id: owner.profile_id,
            symbol: opportunity.symbol.0.clone(),
            buy_exchange: opportunity.buy_exchange.0.clone(),
            sell_exchange: opportunity.sell_exchange.0.clone(),
            buy_price: opportunity.buy_price,
            sell_price: opportunity.sell_price,
            quantity: opportunity.quantity,
            gross_spread_bps: opportunity.gross_spread_bps,
            net_edge_bps: opportunity.net_edge_bps,
            detected_at: Utc::now(),
        };
        match pg.record_opportunity(&record).await {
            Ok(id) => opportunity.db_id = Some(id),
            Err(error) => error!(?error, "failed to persist opportunity"),
        }
    }

    info!(
        symbol = %opportunity.symbol,
        buy_exchange = %opportunity.buy_exchange,
        sell_exchange = %opportunity.sell_exchange,
        edge_bps = %opportunity.net_edge_bps,
        quantity = %opportunity.quantity,
        "detected arbitrage opportunity"
    );

    Some(opportunity)
}

async fn persist_execution(
    sinks: &PersistenceSinks,
    owner: &Option<BotOwner>,
    feedback: &ExecutionFeedback,
) {
    if let (Some(redis), Some(owner)) = (&sinks.redis, owner) {
        let profile_id = owner.profile_id.to_string();
        let _ = redis
            .record_execution(&owner.user_id, Some(&profile_id), feedback)
            .await;
        let status_str = match feedback.status {
            ExecutionStatus::Success => "success",
            ExecutionStatus::BuyOnlyHedged => "buy_only_hedged",
            ExecutionStatus::SellOnlyHedged => "sell_only_hedged",
            ExecutionStatus::BuyOnlyHeld => "buy_only_held",
            ExecutionStatus::Skipped => "skipped",
            ExecutionStatus::Failed => "failed",
        };
        let realized = feedback
            .realized_edge_bps
            .map(|value| value.to_string())
            .unwrap_or_else(|| "n/a".to_string());
        let level = match feedback.status {
            ExecutionStatus::Success => "info",
            ExecutionStatus::BuyOnlyHedged
            | ExecutionStatus::SellOnlyHedged
            | ExecutionStatus::BuyOnlyHeld => "warn",
            // A skip is normally routine, but a skip the market could never
            // have prevented is a fault the operator has to see in the log
            // rather than find by reading a hundred no-fill rows.
            ExecutionStatus::Skipped
                if feedback
                    .trade
                    .failure_reason
                    .as_deref()
                    .is_some_and(crate::domain::is_blocking_misconfiguration) =>
            {
                "error"
            }
            ExecutionStatus::Skipped => "info",
            // A refusal is the risk controller doing its job, not a fault.
            ExecutionStatus::Failed
                if feedback
                    .trade
                    .failure_reason
                    .as_deref()
                    .is_some_and(crate::domain::is_risk_gate_rejection) =>
            {
                "warn"
            }
            ExecutionStatus::Failed => "error",
        };
        let message = match feedback
            .trade
            .failure_reason
            .as_deref()
            .filter(|reason| crate::domain::is_risk_gate_rejection(reason))
        {
            Some(reason) => format!(
                "rejected {} {}\u{2192}{}: {}",
                feedback.path.symbol,
                feedback.path.buy_exchange,
                feedback.path.sell_exchange,
                reason
            ),
            None => format!(
                "execution {} {} {}\u{2192}{} realized {} bps",
                status_str,
                feedback.path.symbol,
                feedback.path.buy_exchange,
                feedback.path.sell_exchange,
                realized
            ),
        };
        let _ = redis
            .record_log(&owner.user_id, Some(&profile_id), level, &message)
            .await;
    }
    if let (Some(pg), Some(owner)) = (&sinks.pg, owner) {
        let status = match feedback.status {
            ExecutionStatus::Success => "success",
            ExecutionStatus::BuyOnlyHedged => "buy_only_hedged",
            ExecutionStatus::SellOnlyHedged => "sell_only_hedged",
            ExecutionStatus::BuyOnlyHeld => "buy_only_held",
            ExecutionStatus::Skipped => "skipped",
            ExecutionStatus::Failed => "failed",
        };
        let record = TradeRecord {
            user_id: owner.user_id.clone(),
            profile_id: owner.profile_id,
            opportunity_id: feedback.trade.opportunity_id,
            symbol: feedback.path.symbol.0.clone(),
            buy_exchange: feedback.path.buy_exchange.0.clone(),
            sell_exchange: feedback.path.sell_exchange.0.clone(),
            buy_price: feedback.trade.buy_price,
            sell_price: feedback.trade.sell_price,
            buy_executed_price: feedback.trade.buy_executed_price,
            sell_executed_price: feedback.trade.sell_executed_price,
            quantity: feedback.trade.quantity,
            expected_edge_bps: feedback.trade.expected_edge_bps,
            realized_edge_bps: feedback.realized_edge_bps,
            status: status.to_string(),
            failure_reason: feedback.trade.failure_reason.clone(),
            // Stash fees here so the dashboard can render post-fee realized edge per trade
            // without a schema migration. Sourced from each venue's taker_fee_bps.
            metadata: json!({
                "buy_fee_bps": feedback.trade.buy_fee_bps.to_string(),
                "sell_fee_bps": feedback.trade.sell_fee_bps.to_string(),
            }),
            detected_at: Utc::now(),
        };
        if let Err(error) = pg.record_trade(&record).await {
            error!(?error, "failed to persist trade");
        }
    }
}

fn dispatch_opportunity(
    opp_tx: &mpsc::Sender<ArbOpportunity>,
    opportunity: ArbOpportunity,
) -> Result<(), tokio::sync::mpsc::error::TrySendError<ArbOpportunity>> {
    match opp_tx.try_send(opportunity) {
        Ok(()) => Ok(()),
        Err(tokio::sync::mpsc::error::TrySendError::Full(_)) => Ok(()),
        Err(error @ tokio::sync::mpsc::error::TrySendError::Closed(_)) => Err(error),
    }
}

#[cfg(test)]
mod peg_monitor_tests {
    use super::*;

    fn window(samples: &[(&str, &str)]) -> PegWindow {
        let mut window = PegWindow::default();
        for (bid, ask) in samples {
            window.observe(bid.parse().unwrap(), ask.parse().unwrap());
        }
        window
    }

    /// A dip that lasted one tick is still a tradeable dip. Reporting only the
    /// closing price would hide exactly the event the grid exists to catch.
    #[test]
    fn the_window_keeps_the_extreme_not_the_last_sample() {
        let window = window(&[
            ("1.0000", "1.0001"),
            ("0.9975", "0.9976"), // the dip: 24 bps below par
            ("1.0000", "1.0001"),
        ]);
        assert_eq!(window.deepest_dip_bps.round_dp(2), dec!(24));
        // Latest is back at par, which is why the extreme has to be kept.
        assert_eq!(window.last_mid_bps.round_dp(2), dec!(0.5));
    }

    /// A market that never traded under par must report a zero dip, not a
    /// negative one - "it never dipped" is the answer, and a negative number
    /// here would read as a dip of the wrong sign.
    #[test]
    fn a_market_above_par_reports_no_dip_and_a_premium() {
        let window = window(&[("1.0008", "1.0009")]);
        assert_eq!(window.deepest_dip_bps, Decimal::ZERO);
        assert_eq!(window.highest_premium_bps.round_dp(2), dec!(8));
        assert!(window.last_mid_bps > Decimal::ZERO);
    }

    /// Deepest dip first: it is the number that decides whether the grid can
    /// trade, so it leads the report.
    #[test]
    fn the_report_leads_with_the_deepest_dip() {
        let mut windows = HashMap::new();
        windows.insert(
            (Symbol::new("SHALLOW/USDT"), ExchangeId::new("mexc")),
            window(&[("0.9998", "0.9999")]),
        );
        windows.insert(
            (Symbol::new("DEEP/USDT"), ExchangeId::new("mexc")),
            window(&[("0.9950", "0.9951")]),
        );
        let lines = peg_report_lines(&windows);
        assert_eq!(lines.len(), 2);
        assert!(lines[0].contains("DEEP/USDT"), "got: {}", lines[0]);
        assert!(lines[1].contains("SHALLOW/USDT"));
    }

    /// Volatile-only bots must not have their log filled with peg lines.
    #[test]
    fn no_stablecoin_markets_means_no_peg_lines() {
        assert!(peg_report_lines(&HashMap::new()).is_empty());
    }

    /// The activity log is capped, so a bot watching many markets must not
    /// evict its own errors with peg lines every minute. The markets that
    /// survive truncation are the ones that dipped furthest.
    #[test]
    fn a_wide_bot_does_not_flood_the_capped_log() {
        let mut windows = HashMap::new();
        for index in 0..12 {
            windows.insert(
                (
                    Symbol::new(format!("S{index:02}/USDT")),
                    ExchangeId::new("mexc"),
                ),
                // Higher index dips deeper, so S11 must survive and S00 must not.
                window(&[("0.9999", &format!("0.99{:02}", 99 - index))]),
            );
        }
        let lines = peg_report_lines(&windows);
        assert_eq!(lines.len(), PEG_REPORT_MAX_LINES + 1);
        assert!(lines[0].contains("S11/USDT"), "got: {}", lines[0]);
        assert!(
            lines
                .last()
                .unwrap()
                .contains("6 further stablecoin market"),
            "got: {}",
            lines.last().unwrap()
        );
        assert!(!lines.iter().any(|line| line.contains("S00/USDT")));
    }

    /// The USDF/USDT case: MEXC held 0.9960/0.9961 for a full day at a one-tick
    /// spread. The dip number alone (40 bps) is indistinguishable from a genuine
    /// depeg and is the more attractive-looking of the two, so the report has to
    /// say which it is - a grid entering here buys and never round-trips.
    #[test]
    fn a_market_priced_at_a_discount_is_not_reported_as_a_dip() {
        let parked = window(&[
            ("0.9960", "0.9961"),
            ("0.9960", "0.9961"),
            ("0.9961", "0.9961"),
        ]);
        assert!(parked.is_parked());
        let mut windows = HashMap::new();
        windows.insert((Symbol::new("USDF/USDT"), ExchangeId::new("mexc")), parked);
        let line = &peg_report_lines(&windows)[0];
        assert!(line.contains("PARKED"), "got: {line}");
        assert!(line.contains("buys and holds"), "got: {line}");
    }

    /// The opposite case must stay clean: a market that dipped and came back is
    /// exactly what the strategy wants, and must not carry the warning.
    #[test]
    fn a_market_that_dipped_and_recovered_is_not_called_parked() {
        let oscillating = window(&[
            ("1.0000", "1.0001"),
            ("0.9960", "0.9961"), // 40 bps down
            ("0.9999", "1.0000"), // and back
        ]);
        assert!(!oscillating.is_parked());
        let mut windows = HashMap::new();
        windows.insert(
            (Symbol::new("TUSD/USDT"), ExchangeId::new("mexc")),
            oscillating,
        );
        assert!(!peg_report_lines(&windows)[0].contains("PARKED"));
    }

    /// Ordinary tick noise around a healthy peg must not be reported as a
    /// failure to retrace - a market sitting on par has nothing to retrace.
    #[test]
    fn a_market_sitting_on_par_is_not_called_parked() {
        assert!(!window(&[("0.9999", "1.0000"), ("1.0000", "1.0001")]).is_parked());
    }

    fn configured(symbols: &[&str]) -> Vec<SymbolConfig> {
        symbols
            .iter()
            .map(|symbol| SymbolConfig {
                symbol: Symbol::new(*symbol),
                min_edge_bps: dec!(12),
                max_quote_age: Duration::from_millis(400),
                price_scale: 4,
                trade_size: dec!(1),
                trade_notional_usd: Some(dec!(50)),
                quantity_scale: 2,
                slippage_tolerance_bps: dec!(5),
            })
            .collect()
    }

    /// The case the near-miss panel cannot express: a market that was never
    /// quoted looks identical to one that was quoted and rejected, because both
    /// are an empty list.
    #[test]
    fn a_market_that_never_quoted_is_named_rather_than_left_silent() {
        let seen = HashSet::from([Symbol::new("USDF/USDT")]);
        let line = silent_market_line(&configured(&["USDF/USDT", "USDM/USDT"]), &seen)
            .expect("a configured market received nothing and must be reported");
        assert!(line.contains("USDM/USDT"), "got: {line}");
        assert!(!line.contains("USDF/USDT"), "quoted market named: {line}");
    }

    /// A fully-fed bot stays quiet - this line is a warning, so it must not
    /// fire when there is nothing wrong.
    #[test]
    fn every_market_quoting_reports_nothing() {
        let seen = HashSet::from([Symbol::new("USDF/USDT")]);
        assert!(silent_market_line(&configured(&["USDF/USDT"]), &seen).is_none());
    }

    /// One line per minute regardless of how many markets are silent, so a
    /// badly-configured wide bot cannot evict the rest of its own log.
    #[test]
    fn many_silent_markets_still_cost_one_line() {
        let symbols: Vec<String> = (0..20).map(|index| format!("S{index:02}/USDT")).collect();
        let refs: Vec<&str> = symbols.iter().map(String::as_str).collect();
        let line = silent_market_line(&configured(&refs), &HashSet::new())
            .expect("all markets silent must be reported");
        assert!(line.contains("+14 more"), "got: {line}");
    }
}

/// Composition coverage for the production hot path.  Aggregator and
/// executor each have extensive focused tests, but this deliberately crosses
/// the app-owned boundary between them: market event -> `handle_market_event`
/// -> opportunity channel -> `ExecutionEngine::run` -> feedback channel.
#[cfg(test)]
mod pipeline_tests {
    use super::*;
    use crate::domain::{Balance, OrderAck, OrderRequest, Quote, Side, TradingFees};
    use crate::risk::{RiskConfig, RiskController};
    use crate::venue::Venue;
    use anyhow::Result;
    use async_trait::async_trait;
    use std::sync::Mutex as StdMutex;
    use std::time::Instant;

    struct PipelineVenue {
        id: ExchangeId,
        fees: TradingFees,
        symbols: Vec<Symbol>,
        quote: Quote,
        orders: StdMutex<Vec<OrderRequest>>,
    }

    impl PipelineVenue {
        fn new(id: &str, bid: Decimal, ask: Decimal) -> Arc<Self> {
            let symbol = Symbol::new("BTC/USDT");
            Arc::new(Self {
                id: ExchangeId::new(id),
                fees: TradingFees {
                    maker_bps: Decimal::ZERO,
                    taker_bps: Decimal::ZERO,
                },
                symbols: vec![symbol.clone()],
                quote: Quote {
                    exchange: ExchangeId::new(id),
                    symbol,
                    best_bid: bid,
                    best_ask: ask,
                    bid_size: dec!(10),
                    ask_size: dec!(10),
                    observed_at: Instant::now(),
                },
                orders: StdMutex::new(Vec::new()),
            })
        }

        fn event(&self) -> MarketEvent {
            MarketEvent {
                quote: self.quote.clone(),
            }
        }
    }

    #[async_trait]
    impl Venue for PipelineVenue {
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

        async fn place_order(&self, order: OrderRequest) -> Result<OrderAck> {
            self.orders.lock().unwrap().push(order.clone());
            Ok(OrderAck {
                exchange: self.id.clone(),
                symbol: order.symbol,
                side: order.side,
                quantity: order.quantity,
                executed_price: order.limit_price,
            })
        }

        async fn balances(&self) -> Result<Vec<Balance>> {
            Ok(vec![
                Balance {
                    asset: "USDT".to_string(),
                    free: dec!(10_000),
                },
                Balance {
                    asset: "BTC".to_string(),
                    free: dec!(10),
                },
            ])
        }

        fn latest_quote(&self, symbol: &Symbol) -> Option<Quote> {
            (symbol == &self.quote.symbol).then(|| self.quote.clone())
        }
    }

    #[tokio::test]
    async fn aggregator_output_executes_as_one_continuous_app_pipeline() {
        let mut config = BotConfig::demo();
        config.symbols[0].min_edge_bps = dec!(10);
        config.symbols[0].max_quote_age = Duration::from_secs(2);
        config.symbols[0].slippage_tolerance_bps = dec!(1);
        config.scoring.min_expected_edge_bps = dec!(10);

        let cheap = PipelineVenue::new("cheap", dec!(99.9), dec!(100.0));
        let rich = PipelineVenue::new("rich", dec!(101.0), dec!(101.1));
        let fees = HashMap::from([(cheap.id().clone(), 0_i64), (rich.id().clone(), 0_i64)]);
        let scorer = OpportunityScorer::new(config.scoring.clone());
        let mut aggregator = Aggregator::new(config.symbols.clone());
        aggregator.set_cooldown(Duration::ZERO);
        let sinks = PersistenceSinks::default();

        assert!(
            handle_market_event(
                cheap.event(),
                &sinks,
                &None,
                &mut aggregator,
                &scorer,
                &fees,
                &config,
            )
            .await
            .is_none(),
            "one venue cannot form a cross-venue route"
        );
        let opportunity = handle_market_event(
            rich.event(),
            &sinks,
            &None,
            &mut aggregator,
            &scorer,
            &fees,
            &config,
        )
        .await
        .expect("the second venue should complete a profitable route");
        assert_eq!(opportunity.buy_exchange, *cheap.id());
        assert_eq!(opportunity.sell_exchange, *rich.id());

        let engine = Arc::new(ExecutionEngine::new(
            vec![cheap.clone(), rich.clone()],
            1,
            Arc::new(RiskController::new(RiskConfig::default())),
            LiveModeDecision::AllTestnet,
            config.execution.hold_on_failed_sell,
            config.execution.auto_resell_held_breakeven,
            config.execution.breakeven_safety_bps,
            config.execution.prevent_half_fills,
            config.execution.max_held_positions,
            config.execution.max_hold_secs,
            config.execution.hold_stop_loss_bps,
            config.execution.maker_resting_ttl_ms,
            config.execution.maker_edge_exit_buffer_bps,
            config.execution.maker_edge_exit_grace_polls,
            config.execution.maker_improve_ticks,
            config.execution.maker_reprice_ticks,
        ));
        let (opportunity_tx, opportunity_rx) = mpsc::channel(1);
        let (feedback_tx, mut feedback_rx) = mpsc::channel(1);
        let execution_task = tokio::spawn(engine.run(opportunity_rx, feedback_tx));

        opportunity_tx.send(opportunity).await.unwrap();
        drop(opportunity_tx);
        let feedback = tokio::time::timeout(Duration::from_secs(1), feedback_rx.recv())
            .await
            .expect("the executor pipeline timed out")
            .expect("the executor exited without feedback");
        execution_task.await.unwrap();

        assert!(matches!(feedback.status, ExecutionStatus::Success));
        let cheap_orders = cheap.orders.lock().unwrap();
        let rich_orders = rich.orders.lock().unwrap();
        assert_eq!(cheap_orders.len(), 1);
        assert_eq!(rich_orders.len(), 1);
        assert_eq!(cheap_orders[0].side, Side::Buy);
        assert_eq!(rich_orders[0].side, Side::Sell);
        assert_eq!(cheap_orders[0].quantity, rich_orders[0].quantity);
    }
}
