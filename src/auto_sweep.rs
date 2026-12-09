//! Convert volatile-asset balances into stablecoins on the same exchange.
//! Two callers: a background worker (`spawn_worker`) that ticks every few
//! minutes for every account with auto-sweep enabled, and the manual
//! `/api/v1/convert` endpoint, which goes through `execute_conversion`
//! synchronously.
//!
//! Both paths share `execute_conversion` so success / failure / skip
//! semantics, the conversion ledger row shape, and the live-mode gate are
//! identical regardless of who triggered the convert.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result, anyhow};
use rust_decimal::Decimal;
use serde_json::{Value, json};
use tokio::sync::watch;
use tokio::time::{Instant, MissedTickBehavior, interval};
use tracing::{info, warn};
use uuid::Uuid;

use crate::database::PgClient;
use crate::database::models::{ConversionRecord, StoredAutoSweepSettings, StoredExchangeAccount};
use crate::exchanges::factory::{ExchangeConfig, ExchangeFactory};
use crate::exchanges::traits::{Exchange, ExchangeType};
use crate::user_profiles::DecryptedExchangeAccount;

/// Treated as "already stable enough" - never swept and never the source
/// asset of a sweep. Fiat tickers are included because exchanges may
/// surface them as quote balances and they're not what the user is trying
/// to lock in.
const STABLE_ASSETS: &[&str] = &[
    "USDT", "USDC", "BUSD", "FDUSD", "DAI", "TUSD", "USDP", "USDD", "USD", "EUR", "GBP",
];

/// Scheduling granularity: the worker wakes this often and sweeps each
/// enabled account whose own `sweep_interval_secs` has elapsed since it was
/// last swept. Also the floor for a per-account interval - sweeping faster
/// than this risks tripping exchange REST rate limits.
const BASE_TICK: Duration = Duration::from_secs(30);

/// Fallback per-account cadence when settings carry a nonsensical value.
const DEFAULT_SWEEP_INTERVAL_SECS: i64 = 300;

/// Global toggle so operators can disable the worker without redeploying.
const SWEEP_ENABLED_ENV: &str = "ARB_AUTO_SWEEP_ENABLED";

pub fn is_stable(asset: &str) -> bool {
    let upper = asset.to_uppercase();
    STABLE_ASSETS.contains(&upper.as_str())
}

/// Spawn the background sweep worker. The caller owns the JoinHandle and
/// is expected to abort it on shutdown (mirroring `spawn_balance_reconciler`).
/// Runs on the trading-leader replica only - the caller must gate this.
pub fn spawn_worker(
    pg: PgClient,
    mut shutdown_rx: watch::Receiver<bool>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        if !env_enabled() {
            info!("auto-sweep worker disabled via ARB_AUTO_SWEEP_ENABLED=false");
            return;
        }

        let mut ticker = interval(BASE_TICK);
        ticker.set_missed_tick_behavior(MissedTickBehavior::Skip);
        // Per-account last-swept timestamps so each account is checked on its
        // own `sweep_interval_secs` cadence rather than a single global tick.
        let mut last_run: HashMap<Uuid, Instant> = HashMap::new();

        loop {
            tokio::select! {
                _ = ticker.tick() => {
                    if let Err(error) = sweep_due_accounts(&pg, &mut last_run).await {
                        warn!(?error, "auto-sweep tick failed");
                    }
                }
                _ = shutdown_rx.changed() => {
                    info!("auto-sweep worker shutting down");
                    return;
                }
            }
        }
    })
}

/// Per-account interval (clamped to at least `BASE_TICK`) from settings.
fn account_interval(settings: &StoredAutoSweepSettings) -> Duration {
    let secs = if settings.sweep_interval_secs > 0 {
        settings.sweep_interval_secs
    } else {
        DEFAULT_SWEEP_INTERVAL_SECS
    };
    Duration::from_secs(secs.max(BASE_TICK.as_secs() as i64) as u64)
}

fn env_enabled() -> bool {
    std::env::var(SWEEP_ENABLED_ENV)
        .map(|v| !matches!(v.trim().to_ascii_lowercase().as_str(), "0" | "false" | "no"))
        .unwrap_or(true)
}

async fn sweep_due_accounts(pg: &PgClient, last_run: &mut HashMap<Uuid, Instant>) -> Result<()> {
    let enabled = pg
        .list_enabled_auto_sweeps()
        .await
        .context("listing enabled auto-sweeps")?;

    let now = Instant::now();
    let active: std::collections::HashSet<Uuid> = enabled.iter().map(|s| s.account_id).collect();
    // Drop bookkeeping for accounts that disabled sweep or were deleted, so
    // the map doesn't grow unbounded.
    last_run.retain(|account_id, _| active.contains(account_id));

    for settings in enabled {
        // Per-account cadence gate: skip until this account's own interval
        // has elapsed since we last swept it.
        if let Some(last) = last_run.get(&settings.account_id) {
            if now.duration_since(*last) < account_interval(&settings) {
                continue;
            }
        }
        last_run.insert(settings.account_id, now);

        let stored = match pg
            .get_exchange_account(&settings.user_id, settings.account_id)
            .await
        {
            Ok(Some(stored)) => stored,
            Ok(None) => {
                warn!(
                    account_id = %settings.account_id,
                    user_id = %settings.user_id,
                    "auto-sweep enabled for missing account; skipping"
                );
                continue;
            }
            Err(error) => {
                warn!(
                    ?error,
                    account_id = %settings.account_id,
                    "failed to load account for auto-sweep"
                );
                continue;
            }
        };

        if let Err(error) = sweep_one_account(pg, stored, &settings).await {
            warn!(
                ?error,
                account_id = %settings.account_id,
                "auto-sweep account error"
            );
        }
    }
    Ok(())
}

async fn sweep_one_account(
    pg: &PgClient,
    stored: StoredExchangeAccount,
    settings: &StoredAutoSweepSettings,
) -> Result<()> {
    let decrypted = stored.decrypt().context("decrypting account")?;
    let exchange = build_exchange(&decrypted)?;
    let caps = ExchangeFactory::capabilities(&decrypted.exchange_type);
    if !caps.can_convert {
        warn!(
            account_id = %settings.account_id,
            exchange = ?decrypted.exchange_type,
            "auto-sweep enabled on a exchange without can_convert; skipping"
        );
        return Ok(());
    }

    let balances = exchange
        .get_balances()
        .await
        .map_err(|error| anyhow!(error.to_string()))?;

    let target_stable = settings.target_stable.to_uppercase();
    let exclusions = parse_exclusions(&settings.excluded_assets);
    let reserves = parse_reserves(&settings.min_reserves);

    for balance in balances {
        let asset_upper = balance.asset.to_uppercase();
        if asset_upper == target_stable || is_stable(&asset_upper) {
            continue;
        }
        if exclusions.iter().any(|excluded| excluded == &asset_upper) {
            continue;
        }

        let reserve = reserves
            .iter()
            .find(|(asset, _)| asset == &asset_upper)
            .map(|(_, amount)| *amount)
            .unwrap_or(Decimal::ZERO);
        let surplus = balance.free - reserve;
        if surplus <= Decimal::ZERO {
            continue;
        }

        // Break-even reference + held-lot recency. Prefer the recorded cost
        // basis of held lots; fall back to the operator's per-asset floor.
        let held = match pg.held_basis_summary(&settings.user_id, &asset_upper).await {
            Ok(held) => held,
            Err(error) => {
                warn!(?error, asset = %asset_upper, "held basis lookup failed; using floor");
                None
            }
        };

        // Min-hold-age gate: leave freshly-acquired positions alone so the
        // sweep doesn't race the execution engine's deferred resell. Not a
        // failed attempt - skip quietly and revisit on a later tick.
        if settings.min_hold_age_secs > 0 {
            if let Some(ref held) = held {
                if held.newest_age_secs < settings.min_hold_age_secs {
                    continue;
                }
            }
        }

        let reference_price = held
            .as_ref()
            .map(|h| h.cost_basis)
            .or_else(|| floor_price(&settings.min_sell_prices, &asset_upper));

        let taker_fee_bps = settings
            .taker_fee_bps_override
            .filter(|fee| *fee >= Decimal::ZERO)
            .unwrap_or_else(|| default_taker_fee_bps(&decrypted.exchange_type));

        let exchange_label = exchange_type_label(&decrypted.exchange_type);
        let convert_outcome = execute_conversion(
            exchange.as_ref(),
            &decrypted.exchange_type,
            ConversionInput {
                from_asset: asset_upper.clone(),
                amount: surplus,
                target_stable: target_stable.clone(),
                threshold_usd: Some(settings.threshold_usd),
                min_notional_usd: settings.min_notional_usd,
                reference_price,
                taker_fee_bps,
                safety_bps: settings.breakeven_safety_bps,
                convert_style: ConvertStyle::from_settings(&settings.convert_style),
                maker_ttl_secs: settings.maker_ttl_secs.max(1) as u64,
                // The worker never forces - losing converts are deferred to a
                // later tick. Only an explicit manual request may override.
                force: false,
            },
        )
        .await;

        let record = match convert_outcome {
            Ok(ConversionOutcome::Executed(result, usd_value)) => ConversionRecord {
                user_id: settings.user_id.clone(),
                account_id: settings.account_id,
                exchange: exchange_label.to_string(),
                from_asset: asset_upper,
                to_asset: target_stable.clone(),
                requested_amount: surplus,
                executed_amount: Some(result.executed_amount),
                executed_price: Some(result.executed_price),
                source: "auto_sweep".to_string(),
                status: "success".to_string(),
                failure_reason: None,
                metadata: json!({
                    "exchange_ref": result.exchange_ref,
                    "estimated_usd_value": usd_value.to_string(),
                }),
            },
            Ok(ConversionOutcome::Skipped { reason, usd_value }) => ConversionRecord {
                user_id: settings.user_id.clone(),
                account_id: settings.account_id,
                exchange: exchange_label.to_string(),
                from_asset: asset_upper,
                to_asset: target_stable.clone(),
                requested_amount: surplus,
                executed_amount: None,
                executed_price: None,
                source: "auto_sweep".to_string(),
                status: "skipped".to_string(),
                failure_reason: Some(reason),
                metadata: json!({
                    "estimated_usd_value": usd_value.map(|v| v.to_string()).unwrap_or_default(),
                }),
            },
            Err(error) => ConversionRecord {
                user_id: settings.user_id.clone(),
                account_id: settings.account_id,
                exchange: exchange_label.to_string(),
                from_asset: asset_upper,
                to_asset: target_stable.clone(),
                requested_amount: surplus,
                executed_amount: None,
                executed_price: None,
                source: "auto_sweep".to_string(),
                status: "failed".to_string(),
                failure_reason: Some(error.to_string()),
                metadata: Value::Object(Default::default()),
            },
        };

        if let Err(error) = pg.record_conversion(&record).await {
            warn!(?error, "failed to persist conversion ledger row");
        }
    }
    Ok(())
}

/// Inputs to a single conversion call. `threshold_usd = None` means the
/// caller (manual API path) wants to bypass the auto-sweep dollar threshold.
/// `min_notional_usd` is enforced regardless because every CEX rejects
/// dust market orders.
pub struct ConversionInput {
    pub from_asset: String,
    pub amount: Decimal,
    pub target_stable: String,
    pub threshold_usd: Option<Decimal>,
    pub min_notional_usd: Decimal,
    /// Break-even reference price (cost basis of held lots, or the operator's
    /// per-asset floor). When `Some`, the convert only fires if the current
    /// bid clears `reference x (1 + fee + safety) / (1 - fee)`. When `None`
    /// and not `force`d, the convert is skipped - we won't blind-sell an
    /// asset whose cost we can't establish.
    pub reference_price: Option<Decimal>,
    /// Venue taker fee in bps, used in the break-even math.
    pub taker_fee_bps: Decimal,
    /// Extra margin (bps) required above pure break-even.
    pub safety_bps: Decimal,
    /// Whether to cross the book immediately (market) or rest a post-only
    /// limit at break-even (maker). Ignored when `force` is set.
    pub convert_style: ConvertStyle,
    /// How long a resting maker order may sit before it's cancelled and the
    /// conversion deferred. Only used in maker style.
    pub maker_ttl_secs: u64,
    /// Bypass the break-even guard entirely (manual "convert anyway"). Always
    /// executes as a market order.
    pub force: bool,
}

/// How a conversion crosses the book.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConvertStyle {
    /// Market sell - immediate, pays the taker fee, crosses the spread.
    Market,
    /// Post-only limit at break-even - earns the maker rate and never sells
    /// below break-even, but only fills if the book reaches the price.
    Maker,
}

impl ConvertStyle {
    pub fn from_settings(value: &str) -> Self {
        if value.eq_ignore_ascii_case("maker") {
            ConvertStyle::Maker
        } else {
            ConvertStyle::Market
        }
    }
}

/// Per-unit sell price the bid must reach before a conversion is non-losing.
/// Mirrors `ExecutionEngine::breakeven_sell_price`: we need
/// `bid x (1 - fee) >= reference x (1 + fee + safety)`, i.e. recoup the buy-
/// side fee, the sell-side fee, and the safety margin.
fn breakeven_sell_price(
    reference: Decimal,
    taker_fee_bps: Decimal,
    safety_bps: Decimal,
) -> Decimal {
    let scale = Decimal::new(10_000, 0);
    let fee = taker_fee_bps / scale;
    let safety = safety_bps / scale;
    let denominator = Decimal::ONE - fee;
    if denominator <= Decimal::ZERO {
        // Fees >= 100% is nonsensical; guard against div-by-zero.
        return reference * Decimal::new(2, 0);
    }
    reference * (Decimal::ONE + fee + safety) / denominator
}

/// Conservative published-spot taker-fee defaults per venue, in bps. Mirrors
/// the frontend's `defaultFeeBps` (lib/exchange-fees.ts). The standalone
/// sweep worker has no per-profile fee config, so it uses these to size the
/// break-even guard. Erring high makes the guard slightly more conservative
/// (waits for a touch more recovery), which is the safe direction.
pub fn default_taker_fee_bps(exchange_type: &ExchangeType) -> Decimal {
    let bps = match exchange_type {
        ExchangeType::BinanceSpot | ExchangeType::BinanceFutures => Decimal::new(75, 1),
        ExchangeType::OKX | ExchangeType::KuCoin | ExchangeType::GmxV2 => Decimal::new(8, 0),
        ExchangeType::Bybit => Decimal::new(10, 0),
        // Perp taker schedules are their own thing and materially cheaper than
        // the same venue's spot rate: Bybit linear charges 0.055%, MEXC
        // contracts 0.02%. The perp-spread scorer pays this four times per
        // round trip, so borrowing the spot number would misprice every route.
        // BloFin USDT-M perp taker: 6 bps.
        ExchangeType::BloFin => Decimal::new(6, 0),
        ExchangeType::BybitFutures => Decimal::new(55, 1),
        // Pacifica tier 1 taker: 4 bps.
        ExchangeType::Pacifica => Decimal::new(4, 0),
        ExchangeType::MEXCFutures => Decimal::new(2, 0),
        ExchangeType::Coinbase => Decimal::new(25, 0),
        ExchangeType::MEXC => Decimal::new(5, 0),
        ExchangeType::CoinEx | ExchangeType::CoinW => Decimal::new(20, 0),
        ExchangeType::Kraken | ExchangeType::KrakenFutures => Decimal::new(26, 0),
        // Tier-0 retail spot takers without token discounts. Gate's pair
        // metadata publishes 0.2%; WhiteBIT's publishes 0.1%.
        ExchangeType::Gate
        | ExchangeType::HTX
        | ExchangeType::Bitfinex
        | ExchangeType::Poloniex
        | ExchangeType::XT => Decimal::new(20, 0),
        ExchangeType::Bitget | ExchangeType::BingX | ExchangeType::WhiteBIT => Decimal::new(10, 0),
        ExchangeType::CryptoCom | ExchangeType::BitMart => Decimal::new(25, 0),
        // Bitstamp and Gemini ActiveTrader charge 40 bps taker at the base tier.
        ExchangeType::Bitstamp | ExchangeType::Gemini => Decimal::new(40, 0),
        _ => Decimal::new(10, 0),
    };
    bps
}

/// Look up a per-asset price floor from the settings `min_sell_prices` map.
pub fn floor_price(min_sell_prices: &Value, asset_upper: &str) -> Option<Decimal> {
    min_sell_prices
        .as_object()?
        .iter()
        .find(|(asset, _)| asset.to_uppercase() == asset_upper)
        .and_then(|(_, amount)| {
            amount
                .as_str()
                .and_then(|s| s.parse::<Decimal>().ok())
                .or_else(|| amount.as_f64().and_then(|f| Decimal::try_from(f).ok()))
        })
        .filter(|price| *price > Decimal::ZERO)
}

pub enum ConversionOutcome {
    Executed(crate::exchanges::traits::ConversionResult, Decimal),
    Skipped {
        reason: String,
        usd_value: Option<Decimal>,
    },
}

/// Quote, threshold-check, and (if applicable) execute a conversion. Shared
/// by the worker and the manual /api/v1/convert handler so both code paths
/// produce identical ledger rows.
pub async fn execute_conversion(
    exchange: &dyn Exchange,
    exchange_type: &ExchangeType,
    input: ConversionInput,
) -> Result<ConversionOutcome> {
    if input.amount <= Decimal::ZERO {
        return Ok(ConversionOutcome::Skipped {
            reason: "amount must be positive".to_string(),
            usd_value: None,
        });
    }

    let canonical = format!("{}/{}", input.from_asset, input.target_stable);
    let symbol = ExchangeFactory::canonical_exchange_symbol(exchange_type, &canonical);
    let market = match exchange.get_market_data(&symbol).await {
        Ok(market) => market,
        Err(error) => {
            return Ok(ConversionOutcome::Skipped {
                reason: format!("no market data for {symbol}: {error}"),
                usd_value: None,
            });
        }
    };

    let quote_price = if market.bid_price > Decimal::ZERO {
        market.bid_price
    } else {
        market.price
    };
    if quote_price <= Decimal::ZERO {
        return Ok(ConversionOutcome::Skipped {
            reason: format!("non-positive quote on {symbol}"),
            usd_value: None,
        });
    }

    let usd_value = input.amount * quote_price;

    if usd_value < input.min_notional_usd {
        return Ok(ConversionOutcome::Skipped {
            reason: format!(
                "below min_notional_usd ({usd_value} < {})",
                input.min_notional_usd
            ),
            usd_value: Some(usd_value),
        });
    }
    if let Some(threshold) = input.threshold_usd {
        if usd_value < threshold {
            return Ok(ConversionOutcome::Skipped {
                reason: format!("below threshold_usd ({usd_value} < {threshold})"),
                usd_value: Some(usd_value),
            });
        }
    }

    // Fee/safety-adjusted break-even price, when we have a reference. Used to
    // both gate the convert and to price a maker order.
    let breakeven = match input.reference_price {
        Some(reference) if reference > Decimal::ZERO => Some(breakeven_sell_price(
            reference,
            input.taker_fee_bps,
            input.safety_bps,
        )),
        _ => None,
    };

    // Break-even guard: unless the caller forces it, only convert when the current
    // bid clears break-even. A skip is deliberately retryable, so the next worker
    // tick fires once the price recovers.
    if !input.force {
        match (input.reference_price, breakeven) {
            (Some(reference), Some(breakeven)) if reference > Decimal::ZERO => {
                if quote_price < breakeven {
                    return Ok(ConversionOutcome::Skipped {
                        reason: format!(
                            "below break-even: bid {quote_price} < {breakeven} \
                             (cost basis {reference}, fee {} bps, safety {} bps); deferring",
                            input.taker_fee_bps, input.safety_bps
                        ),
                        usd_value: Some(usd_value),
                    });
                }
            }
            _ => {
                return Ok(ConversionOutcome::Skipped {
                    reason: "no cost basis or price floor for this asset; not converting \
                             (set a min sell price for it, or force the conversion)"
                        .to_string(),
                    usd_value: Some(usd_value),
                });
            }
        }
    }

    // Maker style rests a post-only limit at/above break-even (earns the
    // maker rate, never sells at a loss). Forced converts always go market -
    // the user asked to convert now, accepting the taker cost.
    let use_maker = matches!(input.convert_style, ConvertStyle::Maker) && !input.force;
    let result = if use_maker {
        // Rest at the more favorable of break-even and the current ask, so the
        // order is a maker and any fill clears break-even.
        let ask = if market.ask_price > Decimal::ZERO {
            market.ask_price
        } else {
            quote_price
        };
        let limit_price = breakeven.map(|b| b.max(ask)).unwrap_or(ask);
        match convert_maker(exchange, exchange_type, &input, limit_price).await? {
            Some(result) => result,
            None => {
                return Ok(ConversionOutcome::Skipped {
                    reason: format!(
                        "maker order unfilled within {}s at {limit_price}; deferring",
                        input.maker_ttl_secs
                    ),
                    usd_value: Some(usd_value),
                });
            }
        }
    } else {
        exchange
            .convert_to_stable(&input.from_asset, input.amount, &input.target_stable)
            .await
            .map_err(|error| anyhow!(error.to_string()))?
    };

    Ok(ConversionOutcome::Executed(result, usd_value))
}

/// Rest a post-only limit SELL at `limit_price` and poll for a fill until the
/// TTL. Returns `Some(result)` if any quantity filled (always at >= break-even,
/// so non-losing), or `None` if nothing filled within the TTL (the order is
/// cancelled and the caller defers to a later tick).
async fn convert_maker(
    exchange: &dyn Exchange,
    exchange_type: &ExchangeType,
    input: &ConversionInput,
    limit_price: Decimal,
) -> Result<Option<crate::exchanges::traits::ConversionResult>> {
    use crate::exchanges::traits::{
        ContractType, ConversionResult, OrderRequest, OrderSide, OrderStatus, OrderType,
        TimeInForce,
    };

    let canonical = format!("{}/{}", input.from_asset, input.target_stable);
    let symbol = ExchangeFactory::canonical_exchange_symbol(exchange_type, &canonical);

    let placed = exchange
        .place_order(OrderRequest {
            symbol: symbol.clone(),
            side: OrderSide::Sell,
            order_type: OrderType::Limit,
            quantity: input.amount,
            price: Some(limit_price),
            stop_price: None,
            time_in_force: Some(TimeInForce::PostOnly),
            leverage: None,
            contract_type: ContractType::Spot,
            margin_mode: None,
            collateral: None,
        })
        .await
        .map_err(|error| anyhow!(error.to_string()))?;

    let deadline = Instant::now() + Duration::from_secs(input.maker_ttl_secs);
    let mut latest = placed.clone();
    loop {
        if matches!(latest.status, OrderStatus::Filled) || latest.filled_quantity >= input.amount {
            break;
        }
        if Instant::now() >= deadline {
            // Best-effort cancel; it may have filled in the race, so re-check.
            let _ = exchange.cancel_order(&symbol, &placed.id).await;
            if let Ok(after) = exchange.get_order(&symbol, &placed.id).await {
                latest = after;
            }
            break;
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
        if let Ok(status) = exchange.get_order(&symbol, &placed.id).await {
            latest = status;
        }
    }

    if latest.filled_quantity > Decimal::ZERO {
        // A post-only order can only fill passively AT its resting limit, so
        // the realized price is `limit_price`. `latest.price` echoes the
        // exchange's order-price field, which after the cancel/refetch race can
        // be stale or zero - using it would mis-record the conversion economics.
        let fill_price = if latest.price > Decimal::ZERO {
            latest.price
        } else {
            limit_price
        };
        Ok(Some(ConversionResult {
            from_asset: input.from_asset.to_uppercase(),
            to_asset: input.target_stable.to_uppercase(),
            executed_amount: latest.filled_quantity,
            executed_price: fill_price,
            exchange_ref: placed.id,
        }))
    } else {
        Ok(None)
    }
}

/// Build a exchange from a decrypted account row. Mirrors `to_bot_config`
/// but for a single account - the manual convert path doesn't need a
/// full BotConfig.
pub fn build_exchange(account: &DecryptedExchangeAccount) -> Result<Arc<dyn Exchange>> {
    let exchange = ExchangeFactory::create_exchange(ExchangeConfig {
        exchange_type: account.exchange_type.clone(),
        api_key: account.api_key.clone(),
        secret_key: account.secret_key.clone(),
        passphrase: account.passphrase.clone(),
        is_testnet: account.is_testnet,
        onchain: account.onchain.clone(),
        gmx_chain_id: None,
    })
    .map_err(|error| anyhow!("failed to instantiate exchange: {error}"))?;
    Ok(exchange)
}

fn exchange_type_label(exchange_type: &ExchangeType) -> &'static str {
    match exchange_type {
        ExchangeType::BinanceSpot => "binance_spot",
        ExchangeType::BinanceFutures => "binance_futures",
        ExchangeType::Bybit => "bybit",
        ExchangeType::BloFin => "blofin",
        ExchangeType::BybitFutures => "bybit_futures",
        ExchangeType::Pacifica => "pacifica",
        ExchangeType::Coinbase => "coinbase",
        ExchangeType::MEXC => "mexc",
        ExchangeType::MEXCFutures => "mexc_futures",
        ExchangeType::OKX => "okx",
        ExchangeType::Kraken => "kraken",
        ExchangeType::KrakenFutures => "kraken_futures",
        ExchangeType::KuCoin => "kucoin",
        ExchangeType::CoinEx => "coinex",
        ExchangeType::CoinW => "coinw",
        ExchangeType::Gate => "gate",
        ExchangeType::Bitget => "bitget",
        ExchangeType::HTX => "htx",
        ExchangeType::Bitfinex => "bitfinex",
        ExchangeType::Bitstamp => "bitstamp",
        ExchangeType::Gemini => "gemini",
        ExchangeType::CryptoCom => "cryptocom",
        ExchangeType::BingX => "bingx",
        ExchangeType::BitMart => "bitmart",
        ExchangeType::Poloniex => "poloniex",
        ExchangeType::XT => "xt",
        ExchangeType::WhiteBIT => "whitebit",
        ExchangeType::PancakeSwap => "pancakeswap",
        ExchangeType::SushiSwap => "sushiswap",
        ExchangeType::OnChain => "onchain",
        ExchangeType::GmxV2 => "gmx_v2",
        ExchangeType::Polymarket => "polymarket",
    }
}

fn parse_exclusions(value: &Value) -> Vec<String> {
    value
        .as_array()
        .map(|arr| {
            arr.iter()
                .filter_map(|v| v.as_str().map(|s| s.to_uppercase()))
                .collect()
        })
        .unwrap_or_default()
}

fn parse_reserves(value: &Value) -> Vec<(String, Decimal)> {
    value
        .as_object()
        .map(|obj| {
            obj.iter()
                .filter_map(|(asset, amount)| {
                    let parsed = amount
                        .as_str()
                        .and_then(|s| s.parse::<Decimal>().ok())
                        .or_else(|| amount.as_f64().and_then(|f| Decimal::try_from(f).ok()))?;
                    Some((asset.to_uppercase(), parsed))
                })
                .collect()
        })
        .unwrap_or_default()
}

/// Outcome of a manual convert, surfaced to the API so the UI can tell a
/// real fill apart from a guard skip (e.g. "below break-even") and offer a
/// "convert anyway" retry.
pub struct ManualConvertResult {
    pub conversion_id: i64,
    pub status: String,
    pub failure_reason: Option<String>,
}

/// Convenience wrapper for the manual /convert API handler - looks up the
/// account, instantiates a exchange, runs `execute_conversion`, and writes
/// the ledger row. `force` bypasses the break-even guard (the user explicitly
/// asked to convert anyway, accepting a possible loss).
pub async fn manual_convert(
    pg: &PgClient,
    user_id: &str,
    account_id: Uuid,
    from_asset: &str,
    amount: Decimal,
    target_stable: &str,
    force: bool,
) -> Result<ManualConvertResult> {
    let stored = pg
        .get_exchange_account(user_id, account_id)
        .await?
        .ok_or_else(|| anyhow!("account not found"))?;
    let decrypted = stored.decrypt()?;
    let caps = ExchangeFactory::capabilities(&decrypted.exchange_type);
    if !caps.can_convert {
        return Err(anyhow!(
            "exchange {:?} does not support convert_to_stable",
            decrypted.exchange_type
        ));
    }
    let exchange = build_exchange(&decrypted)?;

    // Pull min_notional / safety / floors from the per-account settings if
    // any; default 10 USD matches the migration default and typical CEX dust
    // limits.
    let settings = pg.get_auto_sweep_settings(user_id, account_id).await?;
    let min_notional = settings
        .as_ref()
        .map(|s| s.min_notional_usd)
        .unwrap_or_else(|| Decimal::new(10, 0));
    let safety_bps = settings
        .as_ref()
        .map(|s| s.breakeven_safety_bps)
        .unwrap_or(Decimal::ZERO);
    let taker_fee_bps = settings
        .as_ref()
        .and_then(|s| s.taker_fee_bps_override)
        .filter(|fee| *fee >= Decimal::ZERO)
        .unwrap_or_else(|| default_taker_fee_bps(&decrypted.exchange_type));

    let from_upper = from_asset.to_uppercase();
    let target_upper = target_stable.to_uppercase();

    // Same reference resolution as the worker: cost basis, else operator floor.
    // (Manual convert ignores the min-hold-age gate - the user asked explicitly.)
    let reference_price = match pg.held_basis_summary(user_id, &from_upper).await {
        Ok(Some(held)) => Some(held.cost_basis),
        Ok(None) => settings
            .as_ref()
            .and_then(|s| floor_price(&s.min_sell_prices, &from_upper)),
        Err(error) => {
            warn!(?error, asset = %from_upper, "held basis lookup failed; using floor");
            settings
                .as_ref()
                .and_then(|s| floor_price(&s.min_sell_prices, &from_upper))
        }
    };

    let outcome = execute_conversion(
        exchange.as_ref(),
        &decrypted.exchange_type,
        ConversionInput {
            from_asset: from_upper.clone(),
            amount,
            target_stable: target_upper.clone(),
            // Manual convert bypasses the dollar threshold - operator has
            // explicitly asked to lock in this amount.
            threshold_usd: None,
            min_notional_usd: min_notional,
            reference_price,
            taker_fee_bps,
            safety_bps,
            // Manual conversions execute immediately as market orders; the
            // maker-resting style is a background-worker behavior.
            convert_style: ConvertStyle::Market,
            maker_ttl_secs: 5,
            force,
        },
    )
    .await;

    let exchange_label = exchange_type_label(&decrypted.exchange_type);
    let record = match outcome {
        Ok(ConversionOutcome::Executed(result, usd_value)) => ConversionRecord {
            user_id: user_id.to_string(),
            account_id,
            exchange: exchange_label.to_string(),
            from_asset: from_upper,
            to_asset: target_upper,
            requested_amount: amount,
            executed_amount: Some(result.executed_amount),
            executed_price: Some(result.executed_price),
            source: "manual".to_string(),
            status: "success".to_string(),
            failure_reason: None,
            metadata: json!({
                "exchange_ref": result.exchange_ref,
                "estimated_usd_value": usd_value.to_string(),
            }),
        },
        Ok(ConversionOutcome::Skipped { reason, usd_value }) => ConversionRecord {
            user_id: user_id.to_string(),
            account_id,
            exchange: exchange_label.to_string(),
            from_asset: from_upper,
            to_asset: target_upper,
            requested_amount: amount,
            executed_amount: None,
            executed_price: None,
            source: "manual".to_string(),
            status: "skipped".to_string(),
            failure_reason: Some(reason),
            metadata: json!({
                "estimated_usd_value": usd_value.map(|v| v.to_string()).unwrap_or_default(),
            }),
        },
        Err(error) => ConversionRecord {
            user_id: user_id.to_string(),
            account_id,
            exchange: exchange_label.to_string(),
            from_asset: from_upper,
            to_asset: target_upper,
            requested_amount: amount,
            executed_amount: None,
            executed_price: None,
            source: "manual".to_string(),
            status: "failed".to_string(),
            failure_reason: Some(error.to_string()),
            metadata: Value::Object(Default::default()),
        },
    };

    let status = record.status.clone();
    let failure_reason = record.failure_reason.clone();
    let conversion_id = pg.record_conversion(&record).await?;
    Ok(ManualConvertResult {
        conversion_id,
        status,
        failure_reason,
    })
}
