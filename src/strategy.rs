use crate::config::{
    SymbolConfig, venue_max_price_scale, venue_max_quantity_scale, venue_min_notional_quote,
};
use crate::domain::{ArbOpportunity, ExchangeId, MarketEvent, PathKey, Quote, Symbol};
use crate::scoring::{PathStats, ScoringConfig};
use rust_decimal::Decimal;
use rust_decimal::prelude::ToPrimitive;
use rust_decimal_macros::dec;
use std::collections::{BTreeSet, HashMap};
use std::time::{Duration, Instant};

#[derive(Debug)]
pub struct StrategyEngine {
    configs: HashMap<Symbol, RuntimeSymbolConfig>,
    books: HashMap<Symbol, SymbolBook>,
    cooldowns: HashMap<(Symbol, ExchangeId, ExchangeId), Instant>,
    cooldown: Duration,
    /// Edge-proportional sizing cap, kept in lockstep with the live engine
    /// (see [`crate::config::edge_size_multiplier`]). `1` = flat sizing.
    edge_sizing_max_multiplier: Decimal,
}

#[derive(Debug, Default)]
struct SymbolBook {
    quotes: HashMap<ExchangeId, QuoteLevel>,
    bids: BTreeSet<(i64, ExchangeId)>,
    asks: BTreeSet<(i64, ExchangeId)>,
}

#[derive(Debug, Clone)]
struct RuntimeSymbolConfig {
    symbol: Symbol,
    min_edge_bps_i64: i64,
    max_quote_age: Duration,
    price_scale: u32,
    trade_size: Decimal,
    trade_notional_usd: Option<Decimal>,
    quantity_scale: u32,
    slippage_tolerance_bps: Decimal,
}

#[derive(Debug, Clone)]
struct QuoteLevel {
    quote: Quote,
    bid_ticks: i64,
    ask_ticks: i64,
}

impl StrategyEngine {
    pub fn new(configs: Vec<SymbolConfig>) -> Self {
        let configs = configs
            .into_iter()
            .map(|config| {
                let runtime = RuntimeSymbolConfig {
                    symbol: config.symbol.clone(),
                    min_edge_bps_i64: decimal_to_i64(config.min_edge_bps),
                    max_quote_age: config.max_quote_age,
                    price_scale: config.price_scale,
                    trade_size: config.trade_size,
                    trade_notional_usd: config.trade_notional_usd,
                    quantity_scale: config.quantity_scale,
                    slippage_tolerance_bps: config.slippage_tolerance_bps,
                };
                (runtime.symbol.clone(), runtime)
            })
            .collect();

        Self {
            configs,
            books: HashMap::new(),
            cooldowns: HashMap::new(),
            cooldown: Duration::from_millis(500),
            edge_sizing_max_multiplier: Decimal::ONE,
        }
    }

    /// Opt into edge-proportional sizing (mirrors
    /// `Aggregator::with_edge_sizing_max_multiplier` so backtests size the
    /// same way the live engine does). `≤ 1` keeps flat sizing.
    pub fn set_edge_sizing_max_multiplier(&mut self, max_multiplier: Decimal) {
        self.edge_sizing_max_multiplier = max_multiplier;
    }

    /// Override the per-path cooldown. The live engine uses a 500 ms
    /// wall-clock cooldown so it doesn't re-fire the same spread every tick;
    /// the deterministic backtester sets this to zero (it processes a whole
    /// recording in microseconds, so the wall-clock cooldown would otherwise
    /// suppress all but the first opportunity per path) and instead enforces
    /// a recorded-time cooldown in its own replay loop.
    pub fn set_cooldown(&mut self, cooldown: Duration) {
        self.cooldown = cooldown;
    }

    pub fn on_market_event(
        &mut self,
        event: MarketEvent,
        fees_bps: &HashMap<ExchangeId, i64>,
        path_stats: &HashMap<PathKey, PathStats>,
        scoring: &ScoringConfig,
    ) -> Option<ArbOpportunity> {
        let quote = event.quote;
        let symbol = quote.symbol.clone();
        let exchange = quote.exchange.clone();
        let config = self.configs.get(&symbol)?;
        let book = self.books.entry(symbol.clone()).or_default();

        let level = QuoteLevel {
            bid_ticks: decimal_price_to_ticks(quote.best_bid, config.price_scale)?,
            ask_ticks: decimal_price_to_ticks(quote.best_ask, config.price_scale)?,
            quote,
        };
        book.upsert(exchange.clone(), level);
        let fresh = book.quotes.get(&exchange)?;

        if fresh.quote.observed_at.elapsed() > config.max_quote_age {
            return None;
        }

        let now = Instant::now();
        let opportunity = best_candidate(
            [
                book.best_bid_excluding(&exchange, config.max_quote_age)
                    .and_then(|best_bid| {
                        build_opportunity(
                            fresh,
                            best_bid,
                            config,
                            fees_bps,
                            now,
                            path_stats,
                            scoring,
                            self.edge_sizing_max_multiplier,
                        )
                    }),
                book.best_ask_excluding(&exchange, config.max_quote_age)
                    .and_then(|best_ask| {
                        build_opportunity(
                            best_ask,
                            fresh,
                            config,
                            fees_bps,
                            now,
                            path_stats,
                            scoring,
                            self.edge_sizing_max_multiplier,
                        )
                    }),
            ]
            .into_iter(),
        )?;
        let gate_key = (
            opportunity.symbol.clone(),
            opportunity.buy_exchange.clone(),
            opportunity.sell_exchange.clone(),
        );

        if let Some(last_fire) = self.cooldowns.get(&gate_key) {
            if last_fire.elapsed() < self.cooldown {
                return None;
            }
        }

        self.cooldowns.insert(gate_key, now);
        Some(opportunity)
    }
}

#[allow(clippy::too_many_arguments)]
fn build_opportunity(
    buy_quote: &QuoteLevel,
    sell_quote: &QuoteLevel,
    config: &RuntimeSymbolConfig,
    fees_bps: &HashMap<ExchangeId, i64>,
    now: Instant,
    path_stats: &HashMap<PathKey, PathStats>,
    scoring: &ScoringConfig,
    edge_sizing_max_multiplier: Decimal,
) -> Option<ArbOpportunity> {
    if buy_quote.ask_ticks <= 0 || sell_quote.bid_ticks <= 0 {
        return None;
    }

    // Gross spread from the real Decimal touches, NOT the quantized `*_ticks`.
    // Tick counts lose resolution for low-priced / coarse-scale assets — a
    // ~$0.10 symbol at price_scale 2 is only ~10 ticks, so a 1-tick gap
    // misreports as ~1000 bps, which would both misgate the trade and show a
    // garbage edge on the dashboard. Mirrors the live aggregator. The `*_ticks`
    // checked above still guard quote validity and drive book order.
    let buy_price = buy_quote.quote.best_ask;
    let sell_price = sell_quote.quote.best_bid;
    if buy_price <= Decimal::ZERO || sell_price <= buy_price {
        return None;
    }
    let gross_spread_bps_i64 = match (((sell_price - buy_price) / buy_price)
        * Decimal::from(10_000))
    .round_dp(0)
    .to_i64()
    {
        Some(value) => value,
        None => return None,
    };
    let buy_fee_bps = fees_bps
        .get(&buy_quote.quote.exchange)
        .copied()
        .unwrap_or_default();
    let sell_fee_bps = fees_bps
        .get(&sell_quote.quote.exchange)
        .copied()
        .unwrap_or_default();
    let net_edge_bps_i64 = gross_spread_bps_i64 - buy_fee_bps - sell_fee_bps;

    if net_edge_bps_i64 < config.min_edge_bps_i64 {
        return None;
    }

    // Effective hedge cushion: profile tolerance floored by the symbol's
    // liquidity family (`config::min_slippage_cushion_bps`). Kept in lockstep
    // with `aggregator::build_opportunity` so the backtest gates and prices
    // the cushion identically to the live engine.
    let effective_slippage_bps = crate::config::effective_slippage_cushion_bps(
        &config.symbol.0,
        config.slippage_tolerance_bps,
    );

    // Hard breakeven gate: the bot's IOC limits are priced into the book
    // by `slippage_tolerance_bps` on each leg, so the *actual* edge after
    // fills is at best `net_edge - 2 * slippage`. If that's negative, the
    // trade is mathematically a loss even at perfect fills — refuse to
    // place it. Operator-toggleable via `ScoringConfig::require_breakeven_edge`
    // (default true; off is a footgun and not recommended).
    let slippage_bps_i64 = effective_slippage_bps.round_dp(0).to_i64().unwrap_or(0);
    if scoring.require_breakeven_edge && net_edge_bps_i64 < 2 * slippage_bps_i64 {
        return None;
    }

    let path_key = PathKey {
        symbol: config.symbol.clone(),
        buy_exchange: buy_quote.quote.exchange.clone(),
        sell_exchange: sell_quote.quote.exchange.clone(),
    };

    // Shared scoring / EV gate (success-rate floor + shortfall-discounted
    // expected edge), kept in lockstep with `aggregator::build_opportunity`
    // by construction — see `scoring::passes_path_gate`.
    if let Some(stats) = path_stats.get(&path_key) {
        if !crate::scoring::passes_path_gate(stats, scoring, Decimal::from(net_edge_bps_i64)) {
            return None;
        }
    }

    // Sizing: prefer notional-mode (USD / quote-currency cap) when set so a
    // single number sensibly bounds 1 BTC ($80k), 1 ETH ($2.5k), 1 SOL ($100)
    // etc. without per-symbol tweaks. Fall back to the legacy base-asset
    // `trade_size` when notional is None for backwards compatibility.
    //
    // Edge-proportional sizing, in lockstep with the live engine: an edge N×
    // the entry bar asks for up to `min(N, cap)` × the base size before the
    // depth clamp below.
    let taker_entry_floor_bps = config
        .min_edge_bps_i64
        .max(if scoring.require_breakeven_edge {
            2 * slippage_bps_i64
        } else {
            0
        })
        .max(1);
    let size_multiplier = crate::config::edge_size_multiplier(
        net_edge_bps_i64,
        taker_entry_floor_bps,
        edge_sizing_max_multiplier,
    );
    let desired_qty = match config.trade_notional_usd {
        Some(notional) if buy_quote.quote.best_ask > dec!(0) => {
            notional * size_multiplier / buy_quote.quote.best_ask
        }
        _ => config.trade_size * size_multiplier,
    };
    let unrounded = min_decimal(
        desired_qty,
        buy_quote.quote.ask_size,
        sell_quote.quote.bid_size,
    );
    // Round DOWN to the venue's LOT_SIZE precision. Critical for two reasons:
    //   1. `Decimal` division retains scale 28, so an unrounded quantity
    //      stringifies with 28 trailing decimals and Binance rejects with
    //      `-1100: Illegal characters in 'quantity'` (regex allows 20 max).
    //   2. Venues enforce LOT_SIZE `stepSize` (Binance `-1013: LOT_SIZE`);
    //      rounding down here keeps us inside both qty<=depth and qty<=balance.
    // The defensive `venue_max_quantity_scale` cap protects against
    // stale profile data: if a profile stores `quantity_scale: 4` for
    // SOL/USDT but Binance's stepSize is 0.01 (=2 decimals), we still
    // round to 2 dp here regardless of what the profile says.
    let effective_quantity_scale = config
        .quantity_scale
        .min(venue_max_quantity_scale(&config.symbol.0));
    let quantity = unrounded.round_dp_with_strategy(
        effective_quantity_scale,
        rust_decimal::RoundingStrategy::ToZero,
    );
    if quantity <= dec!(0) {
        return None;
    }
    // MIN_NOTIONAL pre-flight: if `quantity * buy_price` is below the
    // venue's minimum order value (Binance: $5 for most pairs), the
    // order is a guaranteed `-1013: Filter failure: NOTIONAL` rejection.
    // Reject the opportunity here instead of burning an API call. This
    // mostly bites when the depth clamp shrinks an intended $50 trade
    // down to whatever the top-of-book liquidity actually was.
    let notional = quantity * buy_quote.quote.best_ask;
    if notional < venue_min_notional_quote(&config.symbol.0) {
        return None;
    }

    Some(ArbOpportunity {
        symbol: config.symbol.clone(),
        buy_exchange: buy_quote.quote.exchange.clone(),
        sell_exchange: sell_quote.quote.exchange.clone(),
        buy_price: buy_quote.quote.best_ask,
        sell_price: sell_quote.quote.best_bid,
        quantity,
        gross_spread_bps: Decimal::from(gross_spread_bps_i64),
        net_edge_bps: Decimal::from(net_edge_bps_i64),
        buy_fee_bps: Decimal::from(buy_fee_bps),
        sell_fee_bps: Decimal::from(sell_fee_bps),
        slippage_tolerance_bps: effective_slippage_bps,
        max_quote_age: config.max_quote_age,
        // Raise the price_scale toward what this symbol's price magnitude needs
        // (so tick rounding doesn't dominate the edge on sub-dollar alts), then
        // clamp by the venue's known max tickSize. A stale or hand-edited
        // profile with e.g. `price_scale: 8` for ETH/USDT would otherwise emit
        // 8-decimal limit prices that Binance rejects with `-1111: too much
        // precision`; too-coarse profiles (scale 2 on a $0.49 alt) round limit
        // prices to whole cents. The max clamp keeps live PRICE_FILTERs holding.
        price_scale: config
            .price_scale
            .max(crate::config::min_price_scale_for(buy_quote.quote.best_ask))
            .min(venue_max_price_scale(&config.symbol.0)),
        detected_at: now,
        db_id: None,
        plan: crate::domain::ExecutionPlan::Taker,
    })
}

fn min_decimal(a: Decimal, b: Decimal, c: Decimal) -> Decimal {
    a.min(b).min(c)
}

fn decimal_to_i64(value: Decimal) -> i64 {
    value.round_dp(0).to_i64().unwrap_or_default()
}

fn decimal_price_to_ticks(value: Decimal, price_scale: u32) -> Option<i64> {
    let factor = Decimal::from(10_i64.pow(price_scale));
    (value * factor).round_dp(0).to_i64()
}

impl SymbolBook {
    fn upsert(&mut self, exchange: ExchangeId, level: QuoteLevel) {
        // Pull out the ticks before moving `level` into the quotes map so we
        // don't have to clone the QuoteLevel just to keep the BTreeSet
        // indexes in sync — this runs on every quote tick.
        let bid_ticks = level.bid_ticks;
        let ask_ticks = level.ask_ticks;
        if let Some(previous) = self.quotes.insert(exchange.clone(), level) {
            self.bids.remove(&(previous.bid_ticks, exchange.clone()));
            self.asks.remove(&(previous.ask_ticks, exchange.clone()));
        }

        self.bids.insert((bid_ticks, exchange.clone()));
        self.asks.insert((ask_ticks, exchange));
    }

    fn best_bid_excluding(
        &self,
        exchange: &ExchangeId,
        max_quote_age: Duration,
    ) -> Option<&QuoteLevel> {
        self.bids
            .iter()
            .rev()
            .filter(|(_, candidate_exchange)| candidate_exchange != exchange)
            .filter_map(|(_, candidate_exchange)| self.quotes.get(candidate_exchange))
            .find(|level| level.quote.observed_at.elapsed() <= max_quote_age && level.bid_ticks > 0)
    }

    fn best_ask_excluding(
        &self,
        exchange: &ExchangeId,
        max_quote_age: Duration,
    ) -> Option<&QuoteLevel> {
        self.asks
            .iter()
            .filter(|(_, candidate_exchange)| candidate_exchange != exchange)
            .filter_map(|(_, candidate_exchange)| self.quotes.get(candidate_exchange))
            .find(|level| level.quote.observed_at.elapsed() <= max_quote_age && level.ask_ticks > 0)
    }
}

fn best_candidate(
    candidates: impl Iterator<Item = Option<ArbOpportunity>>,
) -> Option<ArbOpportunity> {
    candidates.flatten().max_by(|left, right| {
        left.net_edge_bps
            .partial_cmp(&right.net_edge_bps)
            .unwrap_or(std::cmp::Ordering::Equal)
    })
}

#[cfg(test)]
mod tests {
    use super::StrategyEngine;
    use crate::config::SymbolConfig;
    use crate::domain::{ExchangeId, MarketEvent, Quote, Symbol};
    use crate::scoring::ScoringConfig;
    use rand::{Rng, SeedableRng, rngs::StdRng};
    use rust_decimal::Decimal;
    use rust_decimal_macros::dec;
    use std::collections::HashMap;
    use std::time::{Duration, Instant};

    fn make_random_quote(
        rng: &mut StdRng,
        exchange: &str,
        symbol: &Symbol,
        price_scale: u32,
    ) -> MarketEvent {
        let base_ticks = rng.gen_range(9_000..11_000);
        let ask_ticks = base_ticks + rng.gen_range(1..20);
        let bid_ticks = base_ticks - rng.gen_range(1..20);
        MarketEvent {
            quote: Quote {
                exchange: ExchangeId::new(exchange),
                symbol: symbol.clone(),
                best_bid: Decimal::new(bid_ticks, price_scale),
                best_ask: Decimal::new(ask_ticks, price_scale),
                bid_size: Decimal::new(rng.gen_range(1..11), 0),
                ask_size: Decimal::new(rng.gen_range(1..11), 0),
                observed_at: Instant::now(),
            },
        }
    }

    fn make_quote_from_ticks(
        exchange: &str,
        symbol: &Symbol,
        bid_ticks: i64,
        ask_ticks: i64,
        price_scale: u32,
    ) -> MarketEvent {
        MarketEvent {
            quote: Quote {
                exchange: ExchangeId::new(exchange),
                symbol: symbol.clone(),
                best_bid: Decimal::new(bid_ticks, price_scale),
                best_ask: Decimal::new(ask_ticks, price_scale),
                bid_size: dec!(1),
                ask_size: dec!(1),
                observed_at: Instant::now(),
            },
        }
    }

    #[test]
    fn detects_positive_net_edge() {
        let symbol = Symbol::new("BTC/USDT");
        let mut strategy = StrategyEngine::new(vec![SymbolConfig {
            symbol: symbol.clone(),
            min_edge_bps: dec!(5),
            max_quote_age: Duration::from_secs(1),
            price_scale: 2,
            trade_size: dec!(0.1),
            slippage_tolerance_bps: dec!(0),
            trade_notional_usd: None,
            quantity_scale: 4,
        }]);

        let mut fees = HashMap::<ExchangeId, i64>::new();
        fees.insert(ExchangeId::new("a"), 7);
        fees.insert(ExchangeId::new("b"), 7);

        let first = make_quote_from_ticks(&"a", &symbol, 9_900, 10_000, 2);
        let second = make_quote_from_ticks(&"b", &symbol, 10_300, 10_400, 2);

        let path_stats = HashMap::new();
        let scoring = ScoringConfig {
            min_success_rate: dec!(0.4),
            min_expected_edge_bps: dec!(1),
            miss_penalty_bps: dec!(6),
            warmup_attempts: 5,
            require_breakeven_edge: true,
            min_fill_rate: dec!(0.10),
            skip_penalty_bps: Decimal::ZERO,
            stats_half_life_secs: 1800,
        };

        assert!(
            strategy
                .on_market_event(first, &fees, &path_stats, &scoring)
                .is_none()
        );
        let opp = strategy
            .on_market_event(second, &fees, &path_stats, &scoring)
            .expect("opportunity");
        assert_eq!(opp.buy_exchange.0, "a");
        assert_eq!(opp.sell_exchange.0, "b");
        assert!(opp.net_edge_bps > dec!(0));
    }

    #[test]
    fn random_arbitrage_with_seeded_values_produces_expected_opportunity() {
        let mut rng = StdRng::seed_from_u64(0x_1234_5678_9ABC_DEF0);
        let symbol = Symbol::new("ETH/USDT");
        let price_scale = 2;
        let mut strategy = StrategyEngine::new(vec![SymbolConfig {
            symbol: symbol.clone(),
            min_edge_bps: dec!(0),
            max_quote_age: Duration::from_secs(1),
            price_scale,
            trade_size: dec!(5),
            slippage_tolerance_bps: dec!(0),
            trade_notional_usd: None,
            quantity_scale: 4,
        }]);

        let mut fees = HashMap::<ExchangeId, i64>::new();
        fees.insert(ExchangeId::new("a"), rng.gen_range(0..5));
        fees.insert(ExchangeId::new("b"), rng.gen_range(0..5));

        let first = make_random_quote(&mut rng, "a", &symbol, price_scale);
        let first_ask_ticks = super::decimal_price_to_ticks(first.quote.best_ask, price_scale)
            .expect("price ticks should fit in i64");
        let second_bid_ticks = first_ask_ticks + rng.gen_range(5..15);
        let second_ask_ticks = second_bid_ticks + rng.gen_range(1..10);
        let second = make_quote_from_ticks(
            "b",
            &symbol,
            second_bid_ticks,
            second_ask_ticks,
            price_scale,
        );

        let path_stats = HashMap::new();
        let scoring = ScoringConfig {
            min_success_rate: dec!(0.4),
            min_expected_edge_bps: dec!(0),
            miss_penalty_bps: dec!(6),
            warmup_attempts: 5,
            require_breakeven_edge: true,
            min_fill_rate: dec!(0.10),
            skip_penalty_bps: Decimal::ZERO,
            stats_half_life_secs: 1800,
        };

        assert!(
            strategy
                .on_market_event(first, &fees, &path_stats, &scoring)
                .is_none()
        );
        let opp = strategy
            .on_market_event(second, &fees, &path_stats, &scoring)
            .expect("expected random opportunity");
        assert!(opp.net_edge_bps > Decimal::new(0, 0));
        assert_eq!(opp.buy_exchange.0, "a");
        assert_eq!(opp.sell_exchange.0, "b");
    }

    #[test]
    fn random_arbitrage_drops_if_fees_are_higher_than_gross_spread() {
        let mut rng = StdRng::seed_from_u64(0x_FEED_FACE_1234_5678);
        let symbol = Symbol::new("SOL/USDT");
        let price_scale = 2;
        let mut strategy = StrategyEngine::new(vec![SymbolConfig {
            symbol: symbol.clone(),
            min_edge_bps: dec!(1),
            max_quote_age: Duration::from_secs(1),
            price_scale,
            trade_size: dec!(2),
            slippage_tolerance_bps: dec!(0),
            trade_notional_usd: None,
            quantity_scale: 4,
        }]);

        let spread_ticks = rng.gen_range(3..10);
        let first = make_quote_from_ticks(&"a", &symbol, 10_000, 10_050, price_scale);
        let second = make_quote_from_ticks(
            "b",
            &symbol,
            10_050 + spread_ticks,
            10_060 + spread_ticks,
            price_scale,
        );

        let mut fees = HashMap::<ExchangeId, i64>::new();
        let total_fees: i64 = rng.gen_range((spread_ticks + 1)..30);
        let fee_a = rng.gen_range(0..=total_fees);
        fees.insert(ExchangeId::new("a"), fee_a);
        fees.insert(ExchangeId::new("b"), total_fees - fee_a);

        let path_stats = HashMap::new();
        let scoring = ScoringConfig {
            min_success_rate: dec!(0.4),
            min_expected_edge_bps: dec!(0),
            miss_penalty_bps: dec!(6),
            warmup_attempts: 5,
            require_breakeven_edge: true,
            min_fill_rate: dec!(0.10),
            skip_penalty_bps: Decimal::ZERO,
            stats_half_life_secs: 1800,
        };

        assert!(
            strategy
                .on_market_event(first, &fees, &path_stats, &scoring)
                .is_none()
        );
        assert!(
            strategy
                .on_market_event(second, &fees, &path_stats, &scoring)
                .is_none()
        );
    }
}
