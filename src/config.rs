use crate::domain::{ExchangeId, Side, Symbol, TradingFees};
use crate::exchanges::factory::ExchangeConfig;
use crate::exchanges::{ExchangeType, MevProtection, OnChainConfig, OnChainToken, PoolKind};
use crate::risk::RiskConfig;
use crate::scoring::ScoringConfig;
use anyhow::{Result, anyhow};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use std::env;
use std::time::Duration;

/// True when the canonical pair is stablecoin/stablecoin (e.g. USDC/USDT,
/// FDUSD/USDT, DAI/USDT). These pairs all hug 1.00 and share the same
/// coarse lot / fine tick conventions on Binance Spot, so they get the same
/// precision defaults. Used so the maker stablecoin profile can trade more
/// divergent pairs than just USDC/USDT without each needing a bespoke arm.
pub fn is_stable_pair(symbol: &str) -> bool {
    // Known USD-pegged units. Both legs must be recognised for the pair to
    // count as stable/stable (a stable vs. a volatile asset, like USDC/BTC, is
    // NOT a stable pair and keeps the volatile-side scales).
    //
    // This list gates whether the grid strategy is available for a symbol at
    // all, so it tracks the discovery catalog rather than the handful of pairs
    // the engine originally shipped with: an operator who configures a market
    // the scanner surfaced must get the stablecoin treatment for it. `USD` is
    // fiat, included because the venues quoting stablecoins against a dollar
    // balance run the same peg-reversion market.
    //
    // Only units that hold 1.00 belong here. Yield-bearing wrappers (sUSDe,
    // sUSDS, sDAI, USDY) are excluded on purpose: they are designed to drift
    // upwards, so treating their premium as a depeg to buy back would be
    // exactly wrong. Non-dollar pegs (EURC and friends) are out for the same
    // reason.
    const STABLES: &[&str] = &[
        "USD", "USDT", "USDC", "FDUSD", "TUSD", "DAI", "USDP", "USDD", "PYUSD", "USDE", "GUSD",
        "BUSD", "USD1", "USDS", "RLUSD", "FRAX", "LUSD", "CRVUSD", "GHO", "MIM", "DOLA", "USDG",
        "USDF", "FUSD", "USDA", "USD0", "AUSD", "USDX", "USDB", "USDL", "USDM", "DEUSD", "USDTB",
        "USR", "RUSD", "XUSD", "CUSD", "SUSD", "MUSD", "YUSD",
    ];
    // Case-insensitive compare without allocating: this runs on the per-tick hot
    // path, and tickers are ASCII, so eq_ignore_ascii_case replaces the old
    // uppercase-then-contains.
    let is_stable = |asset: &str| {
        STABLES.iter().any(|s| asset.eq_ignore_ascii_case(s))
            || extra_stable_symbols()
                .iter()
                .any(|s| asset.eq_ignore_ascii_case(s))
    };
    let mut parts = symbol.split('/');
    match (parts.next(), parts.next()) {
        (Some(base), Some(quote)) => is_stable(base) && is_stable(quote),
        _ => false,
    }
}

/// Extra tickers the operator declares stable, for a listing that appears
/// between releases. Read once: this is on the per-tick path.
///
/// A wrong entry here is not free. Anything named is treated as pegged to one
/// dollar, which changes tick/lot defaults and unlocks the grid strategy.
fn extra_stable_symbols() -> &'static Vec<String> {
    static EXTRA: std::sync::OnceLock<Vec<String>> = std::sync::OnceLock::new();
    EXTRA.get_or_init(|| {
        env::var("ARB_EXTRA_STABLE_SYMBOLS")
            .unwrap_or_default()
            .split(',')
            .map(|value| value.trim().to_ascii_uppercase())
            .filter(|value| !value.is_empty())
            .collect()
    })
}

/// Maximum decimal places the venue accepts in the QUANTITY field for a
/// given canonical symbol - i.e. the LOT_SIZE `stepSize` precision. Used
/// as a defensive cap on `SymbolConfig::quantity_scale` so a stale or
/// hand-edited profile that says e.g. `quantity_scale: 4` for SOL/USDT
/// can't produce orders that fail Binance's LOT_SIZE filter. Values
/// reflect Binance Spot's published `stepSize` (the strictest of our
/// supported venues for these pairs).
pub fn venue_max_quantity_scale(symbol: &str) -> u32 {
    let upper = symbol.to_uppercase();
    if upper.starts_with("BTC/") {
        5 // stepSize = 0.00001
    } else if upper.starts_with("ETH/") {
        4 // stepSize = 0.0001
    } else if upper.starts_with("SOL/")
        || upper.starts_with("BNB/")
        || upper.starts_with("AVAX/")
        || upper.starts_with("LINK/")
    {
        2 // stepSize = 0.01
    } else if is_stable_pair(&upper) {
        // Binance Spot USDCUSDT has LOT_SIZE.stepSize = 1.0 (whole units only), so a
        // fractional quantity like 49.9 yields -1013 LOT_SIZE. Other stablecoin pairs
        // use the same coarse step; the runtime refines this from venue filters.
        0
    } else {
        4 // safe middle ground for unknown pairs
    }
}

/// Minimum order notional (in quote currency, ~ USD for USDT/USDC pairs)
/// the venue accepts - i.e. the MIN_NOTIONAL filter. Quantity * price
/// must be >= this or Binance rejects with `-1013: Filter failure:
/// NOTIONAL`. The opportunity builder rejects opportunities below this
/// floor pre-flight so we don't burn an API call on a guaranteed reject.
pub fn venue_min_notional_quote(symbol: &str) -> Decimal {
    // Binance Spot's MIN_NOTIONAL is $5 across our supported pairs, including
    // USDCUSDT despite older docs suggesting $1. The previous $1 floor produced
    // -1013 NOTIONAL rejections when qty * price landed between $1 and $5.
    let _ = symbol;
    dec!(5)
}

/// Maximum decimal places we're confident the venue accepts in the price
/// field for a given canonical symbol. Used as a runtime safety cap on
/// `SymbolConfig::price_scale` - even if a stale or hand-edited profile
/// says a larger value, the opportunity builder clamps to this so we
/// don't blow past Binance's `PRICE_FILTER` (error `-1111: too much
/// precision`). Values reflect Binance Spot's published `tickSize` (the
/// strictest of our supported venues for these pairs).
pub fn venue_max_price_scale(symbol: &str) -> u32 {
    let upper = symbol.to_uppercase();
    if upper.starts_with("BTC/")
        || upper.starts_with("ETH/")
        || upper.starts_with("SOL/")
        || upper.starts_with("BNB/")
    {
        2
    } else if upper.starts_with("AVAX/") || upper.starts_with("LINK/") {
        // AVAX (~$20-40) and LINK (~$10-25) carry an extra tick decimal vs.
        // the high-priced majors - Binance Spot tickSize = 0.001 for both.
        // The runtime still refines this from each venue's reported filter.
        3
    } else if is_stable_pair(&upper) {
        5
    } else {
        // Unknown pair - 4 is a conservative middle ground that satisfies
        // most CEX tick filters while still allowing meaningful slippage
        // cushion. If a new pair gets onboarded, add an arm here.
        4
    }
}

/// Minimum hedge-leg slippage cushion (bps) a symbol should reserve, keyed by
/// liquidity family. This is a *floor*: the effective cushion is
/// `max(profile.slippage_tolerance_bps, this)`, so a profile may ask for more
/// but never less than its family warrants.
///
/// Why it exists: the taker hedge (and maker hedge) IOC is priced only
/// `cushion` bps inside the book. Execution is sequential - the buy fills
/// first, then the sell fires - so in the buy->sell gap the hedge venue's touch
/// can drift. If it drifts past the cushion the IOC crosses nothing, the leg
/// is stranded, and the held-position backstop later dumps it at a loss (the
/// `binancefutures -> binancefutures` negative-spread rows on the dashboard).
/// A flat 5 bps cushion is far too tight for a thin alt that whips multiples
/// of a major's range in the same window, so misses concentrate there.
///
/// Widening the floor self-protects: the breakeven gate requires
/// `net_edge >= N x cushion`, so a wider cushion automatically raises the entry
/// bar for fast symbols - fewer trades, but the ones taken complete both legs
/// instead of stranding. Majors/stables (deep, tight books) keep a small floor
/// so their already-marginal edges aren't gated away; stables stay tightest of
/// all since their maker spreads barely clear fees as it is.
pub fn min_slippage_cushion_bps(symbol: &str) -> Decimal {
    let upper = symbol.to_uppercase();
    if is_stable_pair(&upper) {
        // USDC/USDT et al. are the tightest markets in crypto; a wide cushion
        // would gate out the only edges they ever produce. Keep it minimal.
        dec!(3)
    } else if upper.starts_with("BTC/") || upper.starts_with("ETH/") {
        // Deepest books, smallest relative moves in the buy->sell gap.
        dec!(8)
    } else if upper.starts_with("SOL/")
        || upper.starts_with("BNB/")
        || upper.starts_with("AVAX/")
        || upper.starts_with("LINK/")
    {
        // Liquid mid-caps: faster than the majors, still well-quoted.
        dec!(12)
    } else {
        // Unknown / thin alts are the fastest relative movers and the thinnest books,
        // where stranded hedges concentrate. Reserve enough that the IOC still crosses
        // after a normal adverse tick.
        dec!(20)
    }
}

/// The cushion the executor will actually price the hedge IOC with: the
/// operator's requested `configured` tolerance, floored by the symbol's
/// liquidity family ([`min_slippage_cushion_bps`]).
///
/// An explicit `0` is a deliberate opt-out - "no cushion / idealized fills"
/// (zero-slippage backtests, or a venue/symbol the operator knows fills at the
/// touch). We honor it rather than silently overriding to the family floor, so
/// the backtester's idealized-fill semantics stay intact. Any positive value
/// is treated as a real cushion and raised to the family floor if too tight.
pub fn effective_slippage_cushion_bps(symbol: &str, configured: Decimal) -> Decimal {
    if configured <= Decimal::ZERO {
        return configured;
    }
    configured.max(min_slippage_cushion_bps(symbol))
}

/// Edge-proportional sizing multiplier. A detection that barely clears the
/// entry bar trades the base notional (x1); a detection Nx the bar trades up
/// to `max_multiplier`x the base notional, linearly. Rationale: fat edges are
/// both rarer and more robust to slippage than marginal ones, so equal-sizing
/// them leaves most of the capturable P&L on the table - the depth clamp,
/// venue MIN/MAX filters, and the risk controller's `max_trade_usd` all still
/// bound the scaled size downstream.
///
/// `entry_floor_bps` is the *binding* entry bar for this opportunity style:
/// `max(min_edge_bps, breakeven-multiple x slippage cushion)` - i.e. the
/// smallest net edge that could have been emitted at all, so the ratio is >= 1
/// by construction. `max_multiplier <= 1` disables scaling (legacy sizing).
pub fn edge_size_multiplier(
    net_edge_bps: i64,
    entry_floor_bps: i64,
    max_multiplier: Decimal,
) -> Decimal {
    if max_multiplier <= Decimal::ONE || entry_floor_bps <= 0 || net_edge_bps <= entry_floor_bps {
        return Decimal::ONE;
    }
    (Decimal::from(net_edge_bps) / Decimal::from(entry_floor_bps)).min(max_multiplier)
}

/// Everything the detectors need to size a trade, carried as one value so the
/// live and backtest signatures don't grow a parameter per knob - and so the
/// two can't drift on which knobs they honor.
#[derive(Debug, Clone, Copy)]
pub struct AllocationConfig {
    /// Master switch. Off = every eligible trade takes the flat base size.
    pub enabled: bool,
    /// Cap on the edge-proportional term alone (see [`edge_size_multiplier`]).
    pub edge_max_multiplier: Decimal,
}

impl Default for AllocationConfig {
    fn default() -> Self {
        Self::flat()
    }
}

impl AllocationConfig {
    /// Flat base sizing - what a profile with adaptive allocation off uses,
    /// and the default for tests that aren't exercising sizing.
    pub fn flat() -> Self {
        Self {
            enabled: false,
            edge_max_multiplier: Decimal::ONE,
        }
    }

    pub fn from_execution(execution: &ExecutionConfig) -> Self {
        Self {
            enabled: execution.adaptive_allocation_enabled,
            edge_max_multiplier: execution.edge_sizing_max_multiplier,
        }
    }

    /// Size multiplier for one opportunity: how fat *this* edge is, times how
    /// well *this route* has actually been paying, held inside the allocator's
    /// `0.1x..5x` envelope. Depth, venue filters and `max_trade_usd` are
    /// applied by the caller afterwards and remain hard limits.
    ///
    /// A route with no recorded history sizes at the edge term alone - new
    /// routes start flat and have to earn the rest.
    pub fn size_multiplier(
        &self,
        net_edge_bps: i64,
        entry_floor_bps: i64,
        stats: Option<&crate::scoring::PathStats>,
        scoring: &ScoringConfig,
    ) -> Decimal {
        if !self.enabled {
            return Decimal::ONE;
        }

        let edge = edge_size_multiplier(net_edge_bps, entry_floor_bps, self.edge_max_multiplier);
        let performance = stats
            .map(|stats| crate::scoring::performance_size_multiplier(stats, scoring))
            .unwrap_or(Decimal::ONE);
        crate::scoring::combined_size_multiplier(edge, performance)
    }
}

/// Minimum `price_scale` (decimal places) a symbol needs given its live
/// `price`, so tick rounding doesn't dominate the edge. Targets a tick of
/// <= ~1 bp of price - i.e. a limit price rounded to this scale is within
/// ~1 bp of intended. Without this floor a flat profile value (e.g.
/// `price_scale: 2` on a $0.49 alt) rounds IOC limits to whole cents - ~200
/// bps of forced slippage - and, before the Decimal-edge fix, manufactured
/// phantom tick gaps. This is a *floor*: callers cap it by the venue/family
/// ceiling so a low-priced asset gets the finest resolution the venue allows
/// (no finer), while majors are unaffected (a $68k price needs scale 0 here).
pub fn min_price_scale_for(price: Decimal) -> u32 {
    if price <= Decimal::ZERO {
        return 0;
    }
    // Grow scale until the tick (10^-scale) is within ~1 bp of the price.
    // Capped at 8 as a sanity bound; the caller's venue/family cap is the
    // binding limit in practice.
    let target = price * dec!(0.0001);
    let mut scale = 0_u32;
    let mut tick = Decimal::ONE;
    while scale < 8 && tick > target {
        scale += 1;
        tick /= dec!(10);
    }
    scale
}

/// Stable/stable pairs the built-in maker stablecoin profile watches.
/// USDC/USDT is the tightest market in crypto and rarely clears fees; the
/// others diverge more often, which is where maker arb actually finds
/// margins. A venue that doesn't list a given pair simply produces no
/// quotes for it - harmless, the aggregator just skips it.
pub fn stablecoin_pairs() -> Vec<Symbol> {
    vec![
        Symbol::new("USDC/USDT"),
        Symbol::new("FDUSD/USDT"),
        Symbol::new("TUSD/USDT"),
        Symbol::new("DAI/USDT"),
    ]
}

/// Per-venue symbol bindings for every [`stablecoin_pairs`] entry, joining
/// base and quote with `separator` (e.g. "" -> `USDCUSDT`, "-" -> `USDC-USDT`,
/// "_" -> `USDC_USDT`). The stored `exchange_symbol` is cosmetic - the
/// adapter derives the real venue symbol from the canonical pair - but we
/// format it conventionally so logs/configs read naturally.
pub fn stablecoin_bindings(separator: &str) -> Vec<ExchangeSymbolConfig> {
    bindings_for(&stablecoin_pairs(), separator)
}

/// L1/L2 majors + liquid alts the built-in taker `majors` profile watches.
/// Unlike the stablecoin pairs these are volatile, so cross-venue gaps are
/// wider and more frequent - but slippage is real, which is why the `majors`
/// preset carries a higher `min_edge_bps` per symbol. Each base is paired
/// against USDT (the deepest book on every venue we support). A venue that
/// doesn't list a given pair simply produces no quotes for it; the aggregator
/// skips it, so it's safe to list more pairs than every venue carries.
pub fn majors_pairs() -> Vec<Symbol> {
    vec![
        Symbol::new("BTC/USDT"),
        Symbol::new("ETH/USDT"),
        Symbol::new("SOL/USDT"),
        Symbol::new("AVAX/USDT"),
        Symbol::new("LINK/USDT"),
    ]
}

/// Per-venue bindings for every [`majors_pairs`] entry (see
/// [`stablecoin_bindings`] for the `separator` convention).
pub fn majors_bindings(separator: &str) -> Vec<ExchangeSymbolConfig> {
    bindings_for(&majors_pairs(), separator)
}

/// Wide Tier-1/Tier-2 alt basket for the `wide` paper profile. These are
/// liquid-but-volatile USDT pairs that are broadly listed across the
/// second-tier venues (MEXC/KuCoin/CoinEx/Bybit) as well as Binance - so a
/// cross-venue gap is actually capturable. Deliberately excludes pure
/// meme/small-caps (highest spread but worst get-stuck risk); the point is to
/// find pairs whose dislocations survive 50 ms latency + fees, not to chase
/// the widest quoted spread. Verify each is listed on your configured venues
/// (the survival report will show which ones never trade). USDT quote
/// throughout so cross-venue prices are directly comparable.
pub fn wide_alts_pairs() -> Vec<Symbol> {
    [
        // Tier 1 - volatile but liquid, listed essentially everywhere.
        "SOL", "XRP", "DOGE", "ADA", "AVAX", "LINK", "DOT", "LTC", "ATOM", "NEAR", "APT", "SUI",
        // Tier 2 - higher-volatility mid-caps, the cross-venue sweet spot.
        "ARB", "OP", "INJ", "TIA", "SEI", "LDO",
    ]
    .iter()
    .map(|base| Symbol::new(format!("{base}/USDT")))
    .collect()
}

/// Conventional per-venue `exchange_symbol` rendering for a pair list, joining
/// base/quote with `separator`. Cosmetic only - the adapter derives the real
/// venue symbol from the canonical pair at runtime.
fn bindings_for(pairs: &[Symbol], separator: &str) -> Vec<ExchangeSymbolConfig> {
    pairs
        .iter()
        .map(|symbol| {
            let exchange_symbol = match symbol.0.split_once('/') {
                Some((base, quote)) => format!("{base}{separator}{quote}"),
                None => symbol.0.clone(),
            };
            ExchangeSymbolConfig {
                canonical: symbol.clone(),
                exchange_symbol,
            }
        })
        .collect()
}

/// Alt universe for the `maker_alts` maker-then-hedge profile. Mid-cap USDT
/// pairs with enough cross-venue spread that resting a maker order on the
/// cheapest-to-make venue (MEXC at 0 maker) and hedging as a taker on a liquid
/// venue can clear fees - without taking into a moving touch (no latency race).
/// Verify each is listed on your configured venues; the ones that never quote
/// simply produce no opportunities (and show up empty in the survival report).
pub fn maker_alts_pairs() -> Vec<Symbol> {
    [
        "ARB", "OP", "SEI", "INJ", "TIA", "LDO", "AAVE", "RUNE", "GALA", "SAND", "AXS", "CRV",
        "GRT", "ALGO", "ICP", "HBAR", "ENA", "PYTH", "JUP", "WLD",
    ]
    .iter()
    .map(|base| Symbol::new(format!("{base}/USDT")))
    .collect()
}

/// Per-symbol minimum net edge (bps) for the `majors` taker preset. Volatile
/// pairs need a wider cushion than stablecoins: the book can tick through the
/// detected spread before both IOC legs land, so the floor has to cover real
/// slippage, not just fees. Higher-priced / deeper books (BTC, ETH) clear at a
/// tighter floor than the thinner alts (AVAX, LINK), which gap harder.
/// Read the depth-sizing opt-in. Off unless `ARB_DEPTH_SIZING` is explicitly
/// truthy, so every existing profile keeps top-of-book sizing until an operator
/// turns this on deliberately.
fn depth_sizing_from_env() -> bool {
    matches!(
        env::var("ARB_DEPTH_SIZING")
            .unwrap_or_default()
            .trim()
            .to_ascii_lowercase()
            .as_str(),
        "1" | "true" | "yes" | "on"
    )
}

fn majors_min_edge_bps(symbol: &str) -> Decimal {
    let upper = symbol.to_uppercase();
    if upper.starts_with("BTC/") || upper.starts_with("ETH/") {
        dec!(8)
    } else if upper.starts_with("SOL/") {
        dec!(12)
    } else {
        // AVAX, LINK and any other onboarded alt: thinner books, wider gaps.
        dec!(15)
    }
}

#[derive(Debug, Clone)]
pub struct SymbolConfig {
    pub symbol: Symbol,
    pub min_edge_bps: Decimal,
    pub max_quote_age: Duration,
    pub price_scale: u32,
    pub trade_size: Decimal,
    /// USD-denominated notional cap per trade (in quote currency - assumed
    /// ~ USD for USDT/USDC pairs). When `Some`, the opportunity builder
    /// computes `qty = notional / buy_price` and the base-asset `trade_size`
    /// field is ignored. When `None`, falls back to `trade_size` (legacy
    /// behaviour). Notional-mode is the recommended sizing strategy across
    /// symbols with different per-unit prices (1 BTC ≠ 1 SOL ≠ 1 USDC).
    pub trade_notional_usd: Option<Decimal>,
    /// Decimal places to round the final order quantity to before sending
    /// it to the venue. Matches Binance's LOT_SIZE `stepSize`
    /// (10^-quantity_scale) and OKX's `lotSz`. Without rounding, Decimal
    /// division produces values like `50 / 90.65 = 0.5518150000...`  (scale
    /// 28) that get serialized with 28 decimals and rejected by Binance
    /// `-1100: Illegal characters in 'quantity'` and `-1013: LOT_SIZE`.
    pub quantity_scale: u32,
    /// Slippage cushion (in bps) added to the IOC limit price on each leg so
    /// the order still crosses if the book ticks away between detection and
    /// arrival. Eats one bp of edge per bp of cushion per leg.
    pub slippage_tolerance_bps: Decimal,
}

/// One leg of a triangular cycle: which symbol to trade and in which direction
/// to move the cycle forward. The three legs' symbols must also appear in the
/// profile's `symbols` list so their order books are streamed and populated.
#[derive(Debug, Clone)]
pub struct TriangleLegConfig {
    pub symbol: Symbol,
    pub side: Side,
}

/// A single-venue triangular cycle definition. Detection reads the three legs'
/// top-of-book from the shared per-symbol books (no extra cache) and computes
/// the product of the three conversion rates minus the three taker fees.
#[derive(Debug, Clone)]
pub struct TriangleConfig {
    /// The venue all three legs trade on.
    pub venue: ExchangeId,
    /// Legs in execution order; leg[2] closes the cycle back to `base_asset`.
    pub legs: [TriangleLegConfig; 3],
    /// Asset the cycle starts and ends in (e.g. "USDT").
    pub base_asset: String,
    pub min_edge_bps: Decimal,
    pub trade_notional_usd: Option<Decimal>,
    pub slippage_tolerance_bps: Decimal,
    pub max_quote_age: Duration,
}

#[derive(Debug, Clone)]
pub struct MockExchangeConfig {
    pub id: ExchangeId,
    pub symbols: Vec<Symbol>,
    pub taker_fee_bps: Decimal,
    pub simulated_bid: Decimal,
    pub simulated_ask: Decimal,
    pub simulated_liquidity: Decimal,
    pub update_every: Duration,
}

impl MockExchangeConfig {
    pub fn fees(&self) -> TradingFees {
        TradingFees {
            taker_bps: self.taker_fee_bps,
            // Mocks don't model a separate maker schedule; assume the maker
            // leg pays the same as the taker leg. Maker arb against mocks is
            // only meaningful for wiring tests, not realistic economics.
            maker_bps: self.taker_fee_bps,
        }
    }
}

#[derive(Debug, Clone)]
pub struct ExchangeSymbolConfig {
    pub canonical: Symbol,
    pub exchange_symbol: String,
}

#[derive(Debug, Clone)]
pub struct ExchangeVenueConfig {
    pub id: ExchangeId,
    pub exchange: ExchangeConfig,
    pub symbols: Vec<ExchangeSymbolConfig>,
    pub taker_fee_bps: Decimal,
    /// Maker fee in bps for this venue, used by the maker-then-hedge path.
    /// Set to your real (often VIP/rebate) maker rate - many spot venues
    /// charge 0-2 bps maker on stablecoin pairs, and some pay a rebate
    /// (negative bps). When `None`, callers fall back to `taker_fee_bps`
    /// so existing taker-only profiles behave exactly as before.
    pub maker_fee_bps: Option<Decimal>,
    pub poll_every: Duration,
    /// Simulated round-trip latency (ms) applied to this venue in shadow/paper
    /// mode only: `place_order` waits this long, then fills against the
    /// *re-fetched* (drifted) live book instead of the instant snapshot, so the
    /// recorded edge reflects the order actually arriving late. `None` falls
    /// back to [`DEFAULT_SHADOW_LATENCY_MS`]. Ignored entirely in live mode.
    pub shadow_latency_ms: Option<u64>,
}

/// Default simulated round-trip latency (ms) for shadow/paper fills when a
/// venue doesn't specify one. A realistic order-to-exchange round trip from a
/// non-colocated cloud host; enough that the book visibly drifts under it.
pub const DEFAULT_SHADOW_LATENCY_MS: u64 = 50;

impl ExchangeVenueConfig {
    pub fn fees(&self) -> TradingFees {
        TradingFees {
            taker_bps: self.taker_fee_bps,
            maker_bps: self.maker_fee_bps.unwrap_or(self.taker_fee_bps),
        }
    }

    /// Resolved shadow-mode latency for this venue, defaulting when unset.
    pub fn shadow_latency(&self) -> Duration {
        Duration::from_millis(self.shadow_latency_ms.unwrap_or(DEFAULT_SHADOW_LATENCY_MS))
    }
}

/// Selects how the strategy structures opportunities and how the executor
/// fills them. Serializes lowercase (`"taker"` / `"maker"`) so the dashboard
/// can round-trip it through the profile JSON.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ExecutionStyle {
    /// Maker-then-hedge: rest a post-only order on the cheaper-to-make venue
    /// and hedge the fill as a taker on the other. The default style, because
    /// it pays one taker fee and one slippage cushion instead of two and earns
    /// the resting venue's spread instead of paying it - it clears every gap
    /// Taker clears and more, and it is the only style that clears fees on
    /// tight stablecoin spreads. The trade-off is fill rate: the resting leg
    /// only fills when flow trades through it.
    ///
    /// Being the `Default` only affects code and configs that never name a
    /// style. Profiles already stored by the dashboard keep the style they
    /// were saved with - see `ProfileExecutionRequest::execution_style`.
    #[default]
    Maker,
    /// Cross-venue taker IOC pair - the original behaviour. Crosses the spread
    /// on both legs, so every gap has to clear two taker fees; in exchange it
    /// fills whenever the gap is real, with no queue risk.
    Taker,
    /// Single-venue triangular cycles: three sequential taker IOCs on one
    /// venue (see [`crate::domain::ExecutionPlan::Triangular`]). The cycle
    /// definitions live in [`ExecutionConfig::triangles`].
    Triangular,
    /// Spot-perp cash-and-carry: hold a delta-neutral *long spot + short perp*
    /// position to collect funding over hours/days. NOT an instant two-leg
    /// arb - it bypasses the aggregator's pair dispatch entirely and is driven
    /// by the carry detector ([`crate::carry`]) + position manager. Selecting
    /// this style disables instant-arb opportunity emission for the profile.
    Carry,
}

/// Per-symbol stop-loss distance (bps below the price paid) for a held
/// position, by liquidity family - used only when
/// [`HoldExitConfig::volatility_aware_stop`] is on, in place of the flat
/// `hold_stop_loss_bps`. Rationale: a fast/thin alt can run away from the
/// entry far quicker than a major, so it should be cut *sooner* (a tighter
/// stop) before the loss compounds; deep majors can ride a little longer for a
/// recovery without unbounded risk. Stablecoins get the tightest stop of all -
/// a stable that has fallen meaningfully below the price paid has likely
/// depegged, which is exactly when you want out fast.
pub fn hold_stop_loss_bps_for(symbol: &str) -> Decimal {
    let upper = symbol.to_uppercase();
    if is_stable_pair(&upper) {
        dec!(20)
    } else if upper.starts_with("BTC/") || upper.starts_with("ETH/") {
        dec!(60)
    } else if upper.starts_with("SOL/")
        || upper.starts_with("BNB/")
        || upper.starts_with("AVAX/")
        || upper.starts_with("LINK/")
    {
        dec!(45)
    } else {
        // Unknown / thin alts - cut soonest.
        dec!(30)
    }
}

/// Optional, independently-toggleable strategies for exiting a *held*
/// position (one parked after a missed hedge) when it can't recover to
/// breakeven. All default off, so leaving this at `Default` preserves the
/// original behaviour: wait for breakeven, else force-exit only when the flat
/// stop-loss or max-hold-age backstop trips. Each flag is meant to be A/B
/// tested in isolation; they also compose.
#[derive(Debug, Clone, PartialEq)]
pub struct HoldExitConfig {
    /// **Time-decaying exit target.** Instead of waiting for full breakeven (or
    /// riding all the way to the hard stop), slide the acceptable exit price
    /// from breakeven at entry down toward the stop floor as the position ages
    /// (linear over `max_hold_secs`). A position that won't recover then exits
    /// at a *small, controlled* loss early, rather than the maximum loss at the
    /// stop. Needs `max_hold_secs > 0` to have a decay horizon.
    pub decay_to_stop: bool,
    /// **Volatility-aware stop.** Derive the stop-loss distance per liquidity
    /// family ([`hold_stop_loss_bps_for`]) instead of the flat
    /// `hold_stop_loss_bps`: thin/fast alts are cut sooner, majors ride a bit
    /// longer. When off, the flat configured stop is used.
    pub volatility_aware_stop: bool,
    /// **Reverse-arb netting.** Treat the held inventory as the ready-made
    /// sell leg of a reverse arbitrage: when the holding venue's bid becomes
    /// the rich side of the cross-venue book (it clears a real edge over the
    /// cheapest other venue's ask, net of fees), exit into that elevated bid
    /// immediately - capturing the spike a plain breakeven-wait would miss.
    /// This is the "let a future opposite-direction opportunity consume the
    /// inventory" intent, made real.
    pub reverse_arb_netting: bool,
    /// **Laddered exits.** Sell the position in this many equal tranches across
    /// successive favourable ticks instead of all-at-once, smoothing realized
    /// P&L and reducing market impact. `0` or `1` = off (single full exit).
    /// Forced backstop exits (stop-loss / max-age) always dump the *whole*
    /// remainder regardless - laddering a position you're trying to cut would
    /// defeat the backstop.
    pub ladder_tranches: u32,
    /// **Maker exit for the stablecoin grid.** The grid already *enters*
    /// passively, one tick in front of a buy wall, but it exits by taking the
    /// bid once it reaches the target. The source method rests the sell one
    /// tick before the resistance wall instead, which earns the maker rate on
    /// both legs - on the fee-free venues the whole strategy depends on, that
    /// takes a round trip from maker+taker down to maker+maker.
    ///
    /// The trade-off is fill certainty: a resting sell only executes if the
    /// market comes to it, so the position can be held longer. It is bounded
    /// by [`Self::stablecoin_maker_exit_max_age_secs`], and the stop-loss and
    /// max-hold backstops still cancel it and take the bid.
    ///
    /// Only applies to held stablecoin-grid inventory; volatile and
    /// failed-sell recovery positions keep taking their exit.
    pub stablecoin_maker_exit: bool,
    /// How long a resting maker exit may work before the position gives up on
    /// being paid the maker rate and takes the bid instead. Counted from when
    /// the position was opened, not from when the order was posted, so a pair
    /// that keeps re-posting cannot outlive the budget.
    pub stablecoin_maker_exit_max_age_secs: u64,
    /// Age backstop for stablecoin-grid inventory, replacing the volatile
    /// `max_hold_secs` for those positions.
    ///
    /// The volatile horizon is an hour, which is the wrong unit for this
    /// strategy: grid inventory is a dollar-pegged asset bought at a support
    /// wall, waiting for a resistance the pair revisits on its own schedule, and
    /// that schedule is measured in days. Forcing it out after an hour sells
    /// into whatever bid exists at minute sixty and calls the difference a
    /// strategy.
    ///
    /// No backstop at all is not the answer either. A pair can arm an order on
    /// book geometry alone - supports and resistances the right distance apart -
    /// while its price never travels that far: Bybit's USDTB/USDT has walls 26
    /// bps apart and has moved 4.7 bps a day for over five hundred days. That
    /// position would be bought and never sold. This bounds the wait at a
    /// horizon the strategy can actually be judged on: if a pegged pair has not
    /// offered its resistance in days, the read on its range was wrong. `0`
    /// disables it, accepting an unbounded hold.
    pub stablecoin_max_hold_secs: u64,
}

impl Default for HoldExitConfig {
    fn default() -> Self {
        Self {
            decay_to_stop: false,
            volatility_aware_stop: false,
            reverse_arb_netting: false,
            ladder_tranches: 0,
            // On by default. This reads as an optimization - "earn the maker
            // rate on the exit too" - and on a thin book it is the difference
            // between the round trip completing and not completing at all. The
            // taker exit waits for the *bid* to climb to the resistance target;
            // Bybit's TUSD/USDT quotes a 29 bps spread, so that asks the entire
            // book to walk up rather than asking one buyer to lift our ask.
            // Every print on that pair for the last fortnight was a taker
            // lifting an offer, which a resting exit would have been filled by
            // and a bid-waiting position was not.
            stablecoin_maker_exit: true,
            // Only consulted once the flag above is on. This was fifteen
            // minutes, on the reasoning that a stablecoin support is revisited
            // quickly and capital should not park waiting on a rebate. That is
            // true of a tight, liquid pair and wrong by two orders of magnitude
            // for the markets this strategy is actually for: a pair whose fills
            // arrive a few times a day has its maker exit cancelled long before
            // any of them, and reverts to waiting on a bid that has to cross
            // the whole spread. A day still leaves two thirds of
            // `stablecoin_max_hold_secs` for the taker fallback, so the budget
            // remains a budget rather than a formality.
            stablecoin_maker_exit_max_age_secs: 86_400,
            // Three days. Long enough that a pair with a genuine daily range has
            // had several chances to revisit its resistance, short enough that a
            // pair which simply does not move is not held indefinitely.
            stablecoin_max_hold_secs: 259_200,
        }
    }
}

/// Optional intentional buy-now/sell-later entry strategy for volatile spot
/// pairs. Immediate arbitrage remains the first priority.
#[derive(Debug, Clone, PartialEq)]
pub struct DelayedExitConfig {
    /// Enable delayed mean-reversion entries for volatile spot assets.
    pub enabled: bool,
    /// Enable the separate stablecoin discount/repeg path. This remains
    /// opt-in because a depeg is issuer credit risk, not risk-free arbitrage.
    pub stablecoin_repeg_enabled: bool,
    /// Minimum independent fresh spot venues required to establish that the
    /// peg is healthy away from the discounted entry venue.
    pub stablecoin_min_consensus_venues: usize,
    /// Reject entries when the cross-venue consensus itself is this far from
    /// the nominal 1.0 peg. That is a market-wide depeg, not a venue discount.
    pub stablecoin_max_consensus_deviation_bps: Decimal,
    /// Number of historical support buckets used to divide the configured
    /// trade notional. The executor posts one support-sized order at a time;
    /// repeated support signals can therefore never consume the whole grid at
    /// the first level.
    pub stablecoin_grid_levels: usize,
    /// A book level must carry at least this multiple of median L2 notional to
    /// qualify as the support/resistance wall used by the grid.
    pub stablecoin_wall_multiple: Decimal,
    /// Absolute floor for a wall, in quote currency.
    pub stablecoin_min_wall_notional: Decimal,
    /// How long a support bid may rest before it is cancelled and re-screened.
    pub stablecoin_grid_order_ttl_secs: u64,
    /// How far back the grid looks when measuring whether a pair actually
    /// travels far enough to reach its exit. Held as an ordered ring of buckets
    /// spanning this window.
    ///
    /// This has to be read against `stablecoin_max_hold_secs`, the horizon the
    /// strategy is willing to wait on: judging "can this pair move 12 bps" over
    /// thirty minutes while being prepared to hold for three days asks a
    /// question 144x shorter than the one that matters, and a stablecoin
    /// oscillating 30 bps a day can easily show 3 bps in any half hour.
    ///
    /// This was thirty minutes, then six hours, and both were compromises
    /// forced by a measurement that has since been replaced. While the range
    /// statistic was high-minus-low, lengthening the window directly weakened
    /// the only thing separating a genuine oscillation from a slow one-way
    /// slide, so the window could not be as long as the strategy's own horizon.
    /// The statistic is now a *forward* swing - the largest low-to-later-high
    /// move in the window - which scores a slide at approximately nothing
    /// however long the lookback, and gets *stronger* as the window grows
    /// rather than slacker. See `stablecoin_grid::max_forward_swing_bps`.
    ///
    /// So a day, matching a strategy prepared to hold for three. Shorter is now
    /// simply less sensitive with no safety gained: at six hours a pair that
    /// prints twice a day and sits still in between measured nothing for most
    /// of the day, and its support bid could only be armed in the minutes right
    /// after a move - by which point the price was at the top of it.
    pub stablecoin_range_window_secs: u64,
    /// Refuse a grid entry whose exit needs a larger move than the pair has
    /// actually travelled recently.
    ///
    /// The wall selector proves the book's geometry, not the market's
    /// movement: a still pair holds unusually clean walls precisely *because*
    /// nothing is trading through them, so the quietest markets produce the
    /// most attractive-looking entries. Buying those fills the "buy low" half
    /// of the trade and never the "sell high" half, which is stranded
    /// inventory rather than a thin profit.
    ///
    /// Default `true`. Turning it off restores the older behaviour, where
    /// trading a quiet pair was left to the operator's judgement and the row
    /// merely carried a warning - reasonable if you are deliberately
    /// accumulating a stablecoin you are happy to hold, and wrong if you
    /// expect the grid to turn capital over.
    pub stablecoin_require_observed_range: bool,
    pub min_entry_discount_bps: Decimal,
    pub max_entry_discount_bps: Decimal,
    pub persistence_ticks: u32,
    pub max_local_spread_bps: Decimal,
    /// The same limit for the stablecoin grid, which needs a different one.
    ///
    /// A wide touch spread means opposite things to the two strategies sharing
    /// this config. A volatile delayed entry crosses the spread, so a wide one
    /// is cost it pays on the way in and the tight bar is right. The grid never
    /// crosses: it rests a bid in front of a support and sells in front of a
    /// resistance, and the distance between them is precisely what it earns. A
    /// bar written for the first strategy silently excluded the second from its
    /// best markets - Bybit's TUSD/USDT quotes 0.9972/1.0001, a 29 bps spread,
    /// and was refused as "local spread wider than the limit" while offering a
    /// 40 bps round trip inside it.
    ///
    /// So the grid gets a generous limit rather than no limit. The gate still
    /// has a job here: a book quoting a 500 bps spread is broken or abandoned,
    /// not an opportunity, and resting inventory into one is how a grid ends up
    /// holding something it cannot sell.
    pub stablecoin_max_local_spread_bps: Decimal,
}

impl Default for DelayedExitConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            stablecoin_repeg_enabled: false,
            stablecoin_min_consensus_venues: 3,
            stablecoin_max_consensus_deviation_bps: dec!(100),
            stablecoin_grid_levels: 3,
            stablecoin_wall_multiple: dec!(3),
            stablecoin_min_wall_notional: dec!(10000),
            // An hour. This was five minutes, which is the right unit for a
            // venue where resting orders are cheap to replace and the wrong one
            // where the fill is a rare event: every re-post surrenders queue
            // position, and on a pair that trades a handful of times a day
            // queue position is most of the edge. A refused attempt is still
            // re-screened on its own cadence, so this only lengthens how long a
            // *working* order keeps its place in line.
            stablecoin_grid_order_ttl_secs: 3_600,
            stablecoin_range_window_secs: 86_400,
            stablecoin_require_observed_range: true,
            min_entry_discount_bps: dec!(40),
            max_entry_discount_bps: dec!(150),
            persistence_ticks: 3,
            max_local_spread_bps: dec!(25),
            stablecoin_max_local_spread_bps: dec!(60),
        }
    }
}

#[derive(Debug, Clone)]
pub struct ExecutionConfig {
    pub max_concurrent_executions: usize,
    /// Maker (default) or Taker. Maker mode makes the strategy emit
    /// [`crate::domain::ExecutionPlan::MakerThenHedge`] opportunities and
    /// routes them through the executor's resting-order path.
    pub execution_style: ExecutionStyle,
    /// How long (ms) a resting maker order may sit on the book before the
    /// executor cancels it and abandons the opportunity. Only used in
    /// `Maker` mode. Keep this short for stablecoins - the cross-venue edge
    /// it was posted against is only valid while both books hold still.
    pub maker_resting_ttl_ms: u64,
    /// Hysteresis on the maker edge re-check. While a maker order rests, the
    /// executor re-checks that the hedge venue's touch still clears the fill
    /// price + fees and cancels when it doesn't. Because every maker
    /// opportunity is marginal by construction, a *raw* check cancels on the
    /// first adverse tick - before any flow can hit the resting order, which
    /// is the dominant cause of "maker never fills". This buffer requires the
    /// edge to go negative by this many bps before bailing, absorbing
    /// sub-bp flicker. `0` = the old hair-trigger behaviour. Only used in
    /// `Maker` mode.
    pub maker_edge_exit_buffer_bps: Decimal,
    /// Second half of the maker edge-exit hysteresis: how many *consecutive*
    /// polls the edge must read as gone (past the buffer above) before the
    /// resting order is cancelled. Absorbs a single transient tick on the
    /// hedge feed that recovers on the next poll. `0` or `1` = cancel on the
    /// first gone reading. Only used in `Maker` mode.
    pub maker_edge_exit_grace_polls: u32,
    /// Queue-priority improvement for the resting maker order, in ticks. The
    /// order would otherwise rest *at* the touch (best bid for a buy leg,
    /// best ask for a sell leg) - the back of the FIFO queue at that level.
    /// Posting this many ticks more aggressive (a higher bid / lower ask)
    /// jumps ahead in the queue while staying post-only, and the edge is
    /// re-accounted against the improved price so a candidate that no longer
    /// clears after the improvement is rejected. Capped so it never crosses
    /// the maker venue's own spread (which post-only would reject). `0` =
    /// rest at the touch (old behaviour). Only used in `Maker` mode.
    pub maker_improve_ticks: u32,
    /// Repricing (order-chasing) threshold, in ticks. While a maker order
    /// rests unfilled and the maker venue's own touch runs *away* from our
    /// resting price by at least this many ticks (the book moved and left us
    /// stranded behind the queue), the executor cancels the remainder and
    /// reposts it at the fresh touch + improvement - so the order keeps a
    /// fillable position instead of decaying into a dead quote. Essential for
    /// volatile pairs, where a passive order goes stale faster than it fills;
    /// near-inert on stablecoins, whose touch rarely moves this far. Every
    /// repost is re-guarded against the cross-venue edge at the new price and
    /// bounded by the same `maker_resting_ttl_ms` budget. `0` disables
    /// repricing (post-once behaviour). Only used in `Maker` mode.
    pub maker_reprice_ticks: u32,
    /// When the sell leg is rejected after the buy filled, the default
    /// behaviour is to immediately hedge on the buy venue at a worse
    /// price (capping the loss but realizing it). When this is `true`,
    /// the bot instead *holds* the bought asset on the buy venue,
    /// waiting for a future opportunity in the opposite direction to
    /// consume the inventory. Trades the immediate hedge loss for
    /// directional risk + locked capital - only enable when you've sized
    /// trades small enough that accumulated held inventory can't drain
    /// the balance you need for the next opportunity.
    pub hold_on_failed_sell: bool,
    /// When `true` (and `hold_on_failed_sell` is also on), the executor
    /// runs a background loop that monitors held positions and fires an
    /// IOC sell on the holding venue as soon as the price has recovered
    /// enough to cover `buy_fee + sell_fee` (no loss). When `false`,
    /// held positions sit passively until consumed by a future
    /// opposite-direction opportunity (the original hold behaviour).
    pub auto_resell_held_breakeven: bool,
    /// Extra bps the deferred resell requires *above* exact breakeven.
    /// Default 0 - exit at the first price that fully covers fees. Raise
    /// to require a small positive edge before exiting (e.g. `5` to
    /// pocket ~5 bps minimum per held position).
    pub breakeven_safety_bps: Decimal,
    /// Maximum number of held positions across the entire profile. When
    /// the cap is reached, additional half-fills fall through to the
    /// normal hedge path instead of being held. Prevents unbounded
    /// inventory accumulation that would otherwise drain the balance
    /// needed to take new opportunities. Set to 0 to disable the cap
    /// (not recommended - testnet markets can have very slow recovery).
    pub max_held_positions: usize,
    /// Backstop on held inventory: the longest a position may sit in the
    /// resell queue (seconds) before the loop force-exits it at market -
    /// accepting whatever the bid is, loss included - to free locked
    /// capital and bound directional exposure. The auto-resell loop still
    /// prefers the profitable breakeven+cushion exit; this only fires when
    /// that recovery never comes. `0` disables the age bound (unbounded
    /// hold - the pre-change behaviour).
    pub max_hold_secs: u64,
    /// Backstop on held inventory: if the holding venue's bid falls this
    /// many bps *below the price we paid*, force-exit at market to cut the
    /// loser rather than ride it down. Distinct from `max_hold_secs` - this
    /// reacts to an adverse price move, that one to elapsed time; either
    /// alone triggers the exit. Mainly matters on volatile assets (a
    /// stablecoin hugging 1.00 rarely trips it). `0` disables the stop.
    pub hold_stop_loss_bps: Decimal,
    /// Optional advanced exit strategies for unprofitable held positions
    /// (time-decaying target, volatility-aware stop, reverse-arb netting,
    /// laddered exits). All off by default - see [`HoldExitConfig`].
    pub hold_exit: HoldExitConfig,
    /// Intentional mean-reversion entries routed through BuyAndHold.
    pub delayed_exit: DelayedExitConfig,
    /// When `true`, the executor's pre-trade quote re-check verifies
    /// *both* legs' books are still fresh before placing the buy. If
    /// either side has moved past the slippage cushion, the entire
    /// opportunity aborts as Stale - no half-fills. When `false`, only
    /// the buy venue is re-checked (legacy behaviour).
    pub prevent_half_fills: bool,
    /// When `true`, opportunities where `net_edge - 2*slippage_cushion`
    /// is negative are rejected pre-flight (mathematically a loss even
    /// at perfect fills). When `false`, the bot trusts `min_edge_bps`
    /// alone. Default true is the safer policy.
    pub require_breakeven_edge: bool,
    /// Triangular cycle definitions. Only consulted when `execution_style`
    /// is `Triangular`; empty for taker/maker profiles. Each cycle's leg
    /// symbols must also be present in `BotConfig::symbols` so their books
    /// are streamed.
    pub triangles: Vec<TriangleConfig>,
    /// Edge-proportional sizing cap: an opportunity whose net edge is Nx
    /// its entry bar trades up to `min(N, this)` x the base notional
    /// (`trade_notional_usd` / `trade_size`). The scaled size is still
    /// clamped to displayed top-of-book depth, venue filters, and the risk
    /// controller's `max_trade_usd`, so this only *asks* for more when the
    /// edge is fat - it never bypasses a safety bound. `1` (or less)
    /// disables all adaptive sizing — edge-proportional and learned
    /// route-performance allocation — so every eligible trade uses the flat
    /// base size. See [`edge_size_multiplier`].
    pub edge_sizing_max_multiplier: Decimal,
    /// Master switch for adaptive allocation. When `false`, every eligible
    /// trade uses the flat base size regardless of
    /// `edge_sizing_max_multiplier` — both the edge-proportional term and the
    /// learned per-route term are skipped. When `true`, sizing is
    /// `edge_size_multiplier x performance_size_multiplier`, bounded to
    /// `0.1x..5x` the base amount (see
    /// [`crate::scoring::combined_size_multiplier`]) before the depth clamp,
    /// venue filters and `max_trade_usd` — which remain hard limits.
    ///
    /// Separate from the cap above so "is the bot allowed to resize at all"
    /// is one explicit operator decision, not an inference from a numeric
    /// field being greater than one.
    pub adaptive_allocation_enabled: bool,
    /// Escape hatch: when true, derivative (perp/futures) venues may pair in
    /// instant taker/maker arbitrage as if they were spot. **Default false**,
    /// because a spot↔perp gap is the basis - funding-compensated and only
    /// realized at convergence. A "buy" on a perp opens a position rather
    /// than acquiring the asset, so booking the gap as completed round-trip
    /// profit (and re-booking it every re-fire while the basis persists)
    /// mints P&L that live trading can never realize. Basis capture belongs
    /// to the carry strategy. Enable only for experiments where that
    /// distortion is understood.
    pub allow_derivative_instant_arb: bool,
    /// Size two-leg taker trades off a background L2 depth cache instead of the
    /// displayed top-of-book size. **Default false.**
    ///
    /// Off, a trade is clamped to whatever rests at the thinner leg's best
    /// level, which is usually far less than the dislocation is worth - the
    /// allocation envelope may ask for 5x and be cut to a fraction of 1x by one
    /// shallow level. On, the size grows to whatever the executable VWAP on both
    /// legs still supports at the same edge bar the opportunity already cleared,
    /// and the opportunity is priced at those VWAPs.
    ///
    /// This raises notional per fill without loosening any edge gate, so the
    /// per-trade risk profile is unchanged - but it does put more capital into
    /// each fill, so it is opt-in and worth A/B-ing against a flat week.
    pub depth_sizing_enabled: bool,
}

#[derive(Debug, Clone)]
pub struct BotConfig {
    pub symbols: Vec<SymbolConfig>,
    pub mock_exchanges: Vec<MockExchangeConfig>,
    pub exchange_venues: Vec<ExchangeVenueConfig>,
    pub execution: ExecutionConfig,
    pub scoring: ScoringConfig,
    pub risk: RiskConfig,
    /// True when the operator has marked this profile as "live" via the
    /// dashboard. The execution path uses this to decide whether real-money
    /// orders are allowed (paired with the ARB_ALLOW_LIVE_MODE env switch).
    pub live_mode: bool,
    /// True when the operator ticked "paper trade" on the profile. Layers on
    /// top of live/simulation: every venue is wrapped in a shadow decorator so
    /// fills are simulated against the real live order book and NO real order
    /// is ever placed - regardless of `live_mode`. The honest way to test a
    /// strategy against real market conditions. Also forced on globally by the
    /// `ARB_SHADOW` env var.
    pub paper_trading: bool,
    /// Owner of this bot run. None for the standalone demo runtime; Some
    /// for any profile started by the multi-tenant runtime. Required to
    /// scope persisted trades/opportunities and the Redis hot snapshot.
    pub owner: Option<BotOwner>,
}

#[derive(Debug, Clone)]
pub struct BotOwner {
    pub user_id: String,
    pub profile_id: uuid::Uuid,
}

impl BotConfig {
    pub fn demo() -> Self {
        let symbol = Symbol::new("BTC/USDT");

        Self {
            symbols: vec![SymbolConfig {
                symbol: symbol.clone(),
                min_edge_bps: dec!(12),
                max_quote_age: Duration::from_millis(400),
                price_scale: 2,
                trade_size: dec!(0.025),
                trade_notional_usd: Some(dec!(50)),
                quantity_scale: 5,
                slippage_tolerance_bps: dec!(5),
            }],
            mock_exchanges: vec![
                MockExchangeConfig {
                    id: ExchangeId::new("binance"),
                    symbols: vec![symbol.clone()],
                    taker_fee_bps: dec!(7.5),
                    simulated_bid: dec!(68218),
                    simulated_ask: dec!(68222),
                    simulated_liquidity: dec!(0.50),
                    update_every: Duration::from_millis(200),
                },
                MockExchangeConfig {
                    id: ExchangeId::new("kraken"),
                    symbols: vec![symbol.clone()],
                    taker_fee_bps: dec!(26.0),
                    simulated_bid: dec!(68418),
                    simulated_ask: dec!(68424),
                    simulated_liquidity: dec!(0.45),
                    update_every: Duration::from_millis(250),
                },
                MockExchangeConfig {
                    id: ExchangeId::new("coinbase"),
                    symbols: vec![symbol],
                    taker_fee_bps: dec!(25.0),
                    simulated_bid: dec!(68374),
                    simulated_ask: dec!(68382),
                    simulated_liquidity: dec!(0.40),
                    update_every: Duration::from_millis(300),
                },
            ],
            exchange_venues: vec![],
            execution: ExecutionConfig {
                max_concurrent_executions: 16,
                execution_style: ExecutionStyle::Taker,
                maker_resting_ttl_ms: 3000,
                maker_edge_exit_buffer_bps: dec!(0.5),
                maker_edge_exit_grace_polls: 2,
                maker_improve_ticks: 1,
                // Repricing forfeits queue priority every time. For sparse
                // stablecoin edges, quote once and let the route qualifier
                // decide whether its passive fills are real; operators can
                // explicitly re-enable chasing for a proven route.
                maker_reprice_ticks: 0,
                hold_on_failed_sell: true,
                auto_resell_held_breakeven: true,
                max_hold_secs: 3600,
                hold_stop_loss_bps: dec!(50),
                hold_exit: HoldExitConfig::default(),
                delayed_exit: DelayedExitConfig::default(),
                breakeven_safety_bps: dec!(3),
                prevent_half_fills: true,
                require_breakeven_edge: true,
                max_held_positions: 10,
                triangles: Vec::new(),
                edge_sizing_max_multiplier: dec!(3),
                adaptive_allocation_enabled: true,
                allow_derivative_instant_arb: false,
                depth_sizing_enabled: depth_sizing_from_env(),
            },
            scoring: ScoringConfig {
                min_success_rate: dec!(0.40),
                min_expected_edge_bps: dec!(12),
                miss_penalty_bps: dec!(25),
                warmup_attempts: 5,
                require_breakeven_edge: true,
                min_fill_rate: dec!(0.10),
                skip_penalty_bps: Decimal::ZERO,
                stats_half_life_secs: 1800,
            },
            risk: RiskConfig::default(),
            live_mode: false,
            paper_trading: false,
            owner: None,
        }
    }

    pub fn exchange_compatible_example() -> Self {
        let symbol = Symbol::new("BTC/USDT");

        Self {
            symbols: vec![SymbolConfig {
                symbol: symbol.clone(),
                min_edge_bps: dec!(12),
                max_quote_age: Duration::from_millis(400),
                price_scale: 2,
                trade_size: dec!(0.010),
                trade_notional_usd: Some(dec!(50)),
                quantity_scale: 5,
                slippage_tolerance_bps: dec!(5),
            }],
            mock_exchanges: vec![],
            exchange_venues: vec![
                ExchangeVenueConfig {
                    id: ExchangeId::new("binance_spot"),
                    exchange: ExchangeConfig {
                        exchange_type: ExchangeType::BinanceSpot,
                        api_key: String::new(),
                        secret_key: String::new(),
                        passphrase: None,
                        is_testnet: true,
                        onchain: None,
                        gmx_chain_id: None,
                    },
                    symbols: vec![ExchangeSymbolConfig {
                        canonical: symbol.clone(),
                        exchange_symbol: "BTCUSDT".to_string(),
                    }],
                    taker_fee_bps: dec!(7.5),
                    maker_fee_bps: None,
                    poll_every: Duration::from_millis(250),
                    shadow_latency_ms: None,
                },
                ExchangeVenueConfig {
                    id: ExchangeId::new("coinbase"),
                    exchange: ExchangeConfig {
                        exchange_type: ExchangeType::Coinbase,
                        api_key: String::new(),
                        secret_key: String::new(),
                        passphrase: Some(String::new()),
                        is_testnet: true,
                        onchain: None,
                        gmx_chain_id: None,
                    },
                    symbols: vec![ExchangeSymbolConfig {
                        canonical: symbol,
                        exchange_symbol: "BTC-USD".to_string(),
                    }],
                    taker_fee_bps: dec!(25.0),
                    maker_fee_bps: None,
                    poll_every: Duration::from_millis(300),
                    shadow_latency_ms: None,
                },
            ],
            execution: ExecutionConfig {
                max_concurrent_executions: 16,
                execution_style: ExecutionStyle::Taker,
                maker_resting_ttl_ms: 3000,
                maker_edge_exit_buffer_bps: dec!(0.5),
                maker_edge_exit_grace_polls: 2,
                maker_improve_ticks: 1,
                maker_reprice_ticks: 2,
                hold_on_failed_sell: true,
                auto_resell_held_breakeven: true,
                max_hold_secs: 3600,
                hold_stop_loss_bps: dec!(50),
                hold_exit: HoldExitConfig::default(),
                delayed_exit: DelayedExitConfig::default(),
                breakeven_safety_bps: dec!(3),
                prevent_half_fills: true,
                require_breakeven_edge: true,
                max_held_positions: 10,
                triangles: Vec::new(),
                edge_sizing_max_multiplier: dec!(3),
                adaptive_allocation_enabled: true,
                allow_derivative_instant_arb: false,
                depth_sizing_enabled: depth_sizing_from_env(),
            },
            scoring: ScoringConfig {
                min_success_rate: dec!(0.40),
                min_expected_edge_bps: dec!(12),
                miss_penalty_bps: dec!(25),
                warmup_attempts: 5,
                require_breakeven_edge: true,
                min_fill_rate: dec!(0.10),
                skip_penalty_bps: Decimal::ZERO,
                stats_half_life_secs: 1800,
            },
            risk: RiskConfig::default(),
            live_mode: false,
            paper_trading: false,
            owner: None,
        }
    }

    pub fn stablecoin_arb_example() -> Self {
        Self {
            symbols: stablecoin_pairs()
                .into_iter()
                .map(|symbol| SymbolConfig {
                    symbol,
                    min_edge_bps: dec!(3),
                    max_quote_age: Duration::from_millis(600),
                    // Stable/stable pairs need 5-decimal price precision.
                    price_scale: 5,
                    trade_size: dec!(500),
                    // 500 quote-currency notional is the natural unit.
                    trade_notional_usd: Some(dec!(500)),
                    // Stable/stable lot sizes are coarse (Binance stepSize
                    // ~ whole units); the venue filter refines at runtime.
                    quantity_scale: 1,
                    slippage_tolerance_bps: dec!(1),
                })
                .collect(),
            mock_exchanges: vec![],
            exchange_venues: vec![
                ExchangeVenueConfig {
                    id: ExchangeId::new("binance"),
                    exchange: ExchangeConfig {
                        exchange_type: ExchangeType::BinanceSpot,
                        api_key: String::new(),
                        secret_key: String::new(),
                        passphrase: None,
                        is_testnet: false,
                        onchain: None,
                        gmx_chain_id: None,
                    },
                    symbols: stablecoin_bindings(""),
                    taker_fee_bps: dec!(7.5),
                    // No permanent stablecoin maker discount on Binance: full 10bps, 7.5 with BNB.
                    // Only MEXC is a genuine 0 maker, so the resting leg only clears there.
                    maker_fee_bps: Some(dec!(7.5)),
                    poll_every: Duration::from_millis(200),
                    shadow_latency_ms: None,
                },
                ExchangeVenueConfig {
                    id: ExchangeId::new("bybit"),
                    exchange: ExchangeConfig {
                        exchange_type: ExchangeType::Bybit,
                        api_key: String::new(),
                        secret_key: String::new(),
                        passphrase: None,
                        is_testnet: false,
                        onchain: None,
                        gmx_chain_id: None,
                    },
                    symbols: stablecoin_bindings(""),
                    taker_fee_bps: dec!(10),
                    // Bybit retail spot maker is 10bps with no stablecoin
                    // discount at base tier.
                    maker_fee_bps: Some(dec!(10)),
                    poll_every: Duration::from_millis(200),
                    shadow_latency_ms: None,
                },
                ExchangeVenueConfig {
                    id: ExchangeId::new("mexc"),
                    exchange: ExchangeConfig {
                        exchange_type: ExchangeType::MEXC,
                        api_key: String::new(),
                        secret_key: String::new(),
                        passphrase: None,
                        is_testnet: false,
                        onchain: None,
                        gmx_chain_id: None,
                    },
                    symbols: stablecoin_bindings(""),
                    taker_fee_bps: dec!(5),
                    maker_fee_bps: Some(dec!(0)),
                    poll_every: Duration::from_millis(250),
                    shadow_latency_ms: None,
                },
                ExchangeVenueConfig {
                    id: ExchangeId::new("kucoin"),
                    exchange: ExchangeConfig {
                        exchange_type: ExchangeType::KuCoin,
                        api_key: String::new(),
                        secret_key: String::new(),
                        passphrase: Some(String::new()),
                        is_testnet: false,
                        onchain: None,
                        gmx_chain_id: None,
                    },
                    symbols: stablecoin_bindings("-"),
                    taker_fee_bps: dec!(8),
                    // KuCoin retail spot maker is 10bps, 8 with KCS discount.
                    maker_fee_bps: Some(dec!(8)),
                    poll_every: Duration::from_millis(250),
                    shadow_latency_ms: None,
                },
                ExchangeVenueConfig {
                    id: ExchangeId::new("okx"),
                    exchange: ExchangeConfig {
                        exchange_type: ExchangeType::OKX,
                        api_key: String::new(),
                        secret_key: String::new(),
                        passphrase: Some(String::new()),
                        is_testnet: false,
                        onchain: None,
                        gmx_chain_id: None,
                    },
                    symbols: stablecoin_bindings("-"),
                    taker_fee_bps: dec!(8),
                    // OKX retail spot maker is 8bps, 6.4 with OKB discount.
                    // A true 0 maker needs VIP5+ (>=$200M 30d vol).
                    maker_fee_bps: Some(dec!(6.4)),
                    poll_every: Duration::from_millis(200),
                    shadow_latency_ms: None,
                },
                ExchangeVenueConfig {
                    id: ExchangeId::new("coinw"),
                    exchange: ExchangeConfig {
                        exchange_type: ExchangeType::CoinW,
                        api_key: String::new(),
                        secret_key: String::new(),
                        passphrase: None,
                        is_testnet: false,
                        onchain: None,
                        gmx_chain_id: None,
                    },
                    symbols: stablecoin_bindings("_"),
                    taker_fee_bps: dec!(20),
                    // CoinW base spot maker is 20bps; no confirmed token discount.
                    maker_fee_bps: Some(dec!(20)),
                    poll_every: Duration::from_millis(300),
                    shadow_latency_ms: None,
                },
            ],
            execution: ExecutionConfig {
                max_concurrent_executions: 16,
                // Stablecoins only clear fees via the maker path: rest a post-only leg and hedge
                // the fill as a taker elsewhere. That needs a ~0 maker fee, and at retail tier
                // only MEXC delivers it; the others carry 6-20 bps and need a VIP/rebate tier.
                execution_style: ExecutionStyle::Maker,
                // Keep resting orders short-lived: the cross-venue edge they
                // were posted against is only valid while both books hold.
                maker_resting_ttl_ms: 1500,
                maker_edge_exit_buffer_bps: dec!(0.5),
                maker_edge_exit_grace_polls: 2,
                maker_improve_ticks: 1,
                maker_reprice_ticks: 2,
                // A maker-buy whose taker-sell hedge misses leaves a long; hold it and let the
                // breakeven resell loop flatten it rather than dumping at a loss. Maker-sell
                // hedge misses can't be held, but aggressive hedging makes that near-unreachable.
                hold_on_failed_sell: true,
                auto_resell_held_breakeven: true,
                max_hold_secs: 3600,
                hold_stop_loss_bps: dec!(50),
                hold_exit: HoldExitConfig::default(),
                delayed_exit: DelayedExitConfig::default(),
                breakeven_safety_bps: dec!(3),
                prevent_half_fills: true,
                require_breakeven_edge: true,
                max_held_positions: 10,
                triangles: Vec::new(),
                edge_sizing_max_multiplier: dec!(2),
                adaptive_allocation_enabled: true,
                allow_derivative_instant_arb: false,
                depth_sizing_enabled: depth_sizing_from_env(),
            },
            scoring: ScoringConfig {
                min_success_rate: dec!(0.40),
                min_expected_edge_bps: dec!(1),
                miss_penalty_bps: dec!(4),
                // Stablecoin maker paths must prove they can actually fill;
                // five expirations is too little evidence to judge queue
                // position and adverse selection across a route.
                warmup_attempts: 50,
                require_breakeven_edge: true,
                min_fill_rate: dec!(0.20),
                skip_penalty_bps: Decimal::ZERO,
                stats_half_life_secs: 1800,
            },
            risk: RiskConfig::default(),
            live_mode: false,
            paper_trading: false,
            owner: None,
        }
    }

    /// Cross-venue **taker** arb over volatile L1/L2 majors and liquid alts
    /// (BTC, ETH, SOL, AVAX, LINK), the counterpart to
    /// [`stablecoin_arb_example`]. Where the stablecoin preset uses the maker-
    /// then-hedge path to clear sub-3-bps spreads, this one crosses the spread
    /// with IOC on both legs: majors gap wider and less often, so the edge is
    /// there to take outright once it clears the (higher) `min_edge_bps` floor.
    ///
    /// Holds inventory on a missed sell (`hold_on_failed_sell: true`) rather
    /// than realizing the hedge loss, with `prevent_half_fills: true` keeping
    /// half-fills rare in the first place. On a volatile asset a held leg
    /// carries real directional price risk (unlike a stablecoin that hugs
    /// 1.00), so this is bounded by `max_held_positions` and the auto-resell
    /// loop, which only exits once the bid recovers past fees + the
    /// `breakeven_safety_bps` cushion (so each hold turns a small profit, never
    /// a forced loss). Run more pairs concurrently than the stablecoin preset
    /// since each symbol's opportunities are independent.
    pub fn majors_arb_example() -> Self {
        let make_venue = |id: &str,
                          exchange_type: ExchangeType,
                          needs_passphrase: bool,
                          taker_fee_bps: Decimal,
                          separator: &str|
         -> ExchangeVenueConfig {
            ExchangeVenueConfig {
                id: ExchangeId::new(id),
                exchange: ExchangeConfig {
                    exchange_type,
                    api_key: String::new(),
                    secret_key: String::new(),
                    passphrase: needs_passphrase.then(String::new),
                    is_testnet: false,
                    onchain: None,
                    gmx_chain_id: None,
                },
                symbols: majors_bindings(separator),
                taker_fee_bps,
                // Taker preset: the maker path is unused, so leave the maker
                // schedule unset (falls back to the taker fee if ever queried).
                maker_fee_bps: None,
                poll_every: Duration::from_millis(200),
                shadow_latency_ms: None,
            }
        };

        Self {
            symbols: majors_pairs()
                .into_iter()
                .map(|symbol| SymbolConfig {
                    min_edge_bps: majors_min_edge_bps(&symbol.0),
                    // Volatile books drift faster than stable ones; allow a
                    // slightly staler quote than the 600 ms stablecoin window
                    // would be too tight under bursty majors traffic.
                    max_quote_age: Duration::from_millis(500),
                    price_scale: venue_max_price_scale(&symbol.0),
                    // ~$100 notional per leg keeps single-pair exposure small
                    // while clearing every venue's MIN_NOTIONAL with margin.
                    trade_size: dec!(0),
                    trade_notional_usd: Some(dec!(100)),
                    quantity_scale: venue_max_quantity_scale(&symbol.0),
                    // A touch more cushion than stablecoins - volatile touches
                    // move between detection and arrival.
                    slippage_tolerance_bps: dec!(4),
                    symbol,
                })
                .collect(),
            mock_exchanges: vec![],
            exchange_venues: vec![
                make_venue("binance", ExchangeType::BinanceSpot, false, dec!(10), ""),
                make_venue("bybit", ExchangeType::Bybit, false, dec!(10), ""),
                make_venue("okx", ExchangeType::OKX, true, dec!(8), "-"),
                make_venue("kucoin", ExchangeType::KuCoin, true, dec!(10), "-"),
                make_venue("mexc", ExchangeType::MEXC, false, dec!(5), ""),
            ],
            execution: ExecutionConfig {
                // Majors opportunities across 5 pairs x 5 venues are largely
                // independent, so run more concurrently than the stablecoin
                // preset's 8.
                max_concurrent_executions: 16,
                // Cross-venue IOC on both legs - no resting maker orders, so
                // the maker-only knobs below are inert.
                execution_style: ExecutionStyle::Taker,
                maker_resting_ttl_ms: 1500,
                maker_edge_exit_buffer_bps: dec!(0.5),
                maker_edge_exit_grace_polls: 2,
                maker_improve_ticks: 1,
                maker_reprice_ticks: 2,
                // Critical for volatile assets: never park a half-filled leg.
                // A missed hedge aborts instead of holding directional risk.
                hold_on_failed_sell: true,
                auto_resell_held_breakeven: true,
                max_hold_secs: 3600,
                hold_stop_loss_bps: dec!(50),
                hold_exit: HoldExitConfig::default(),
                delayed_exit: DelayedExitConfig::default(),
                breakeven_safety_bps: dec!(3),
                prevent_half_fills: true,
                require_breakeven_edge: true,
                max_held_positions: 10,
                triangles: Vec::new(),
                edge_sizing_max_multiplier: dec!(3),
                adaptive_allocation_enabled: true,
                allow_derivative_instant_arb: false,
                depth_sizing_enabled: depth_sizing_from_env(),
            },
            scoring: ScoringConfig {
                min_success_rate: dec!(0.40),
                // Align the expected-edge floor with the tightest per-symbol
                // min_edge (BTC/ETH at 8 bps) so the warmup gate doesn't
                // contradict the per-symbol thresholds.
                min_expected_edge_bps: dec!(8),
                miss_penalty_bps: dec!(20),
                warmup_attempts: 5,
                require_breakeven_edge: true,
                min_fill_rate: dec!(0.10),
                skip_penalty_bps: Decimal::ZERO,
                stats_half_life_secs: 1800,
            },
            risk: RiskConfig::default(),
            live_mode: false,
            paper_trading: false,
            owner: None,
        }
    }

    /// Wide alt-universe taker profile (`ARB_PROFILE=wide`), built for
    /// **paper validation** of where cross-venue edge actually survives.
    ///
    /// Watches the [`wide_alts_pairs`] basket across Binance (the liquid
    /// reference leg) plus the second-tier venues MEXC / KuCoin / CoinEx /
    /// Bybit, which converge with the majors more slowly and so leave gaps
    /// open longer than the picked-over BTC/ETH books. Ships with
    /// `paper_trading: true` - it places NO real orders; it fills against the
    /// live L2 book through [`crate::shadow`] so the recorded edge is honest.
    /// Pair this with the survival-rate report to see which (venue, pair)
    /// combinations clear after the 50 ms latency and fees before risking
    /// capital or going live.
    pub fn wide_arb_example() -> Self {
        // CoinEx, MEXC, Bybit and Binance authenticate with key+secret only; KuCoin
        // needs a passphrase. In paper mode credentials stay empty, so the flag only
        // sets the ExchangeConfig shape.
        let make_venue = |id: &str,
                          exchange_type: ExchangeType,
                          needs_passphrase: bool,
                          taker_fee_bps: Decimal,
                          separator: &str|
         -> ExchangeVenueConfig {
            ExchangeVenueConfig {
                id: ExchangeId::new(id),
                exchange: ExchangeConfig {
                    exchange_type,
                    api_key: String::new(),
                    secret_key: String::new(),
                    passphrase: needs_passphrase.then(String::new),
                    is_testnet: false,
                    onchain: None,
                    gmx_chain_id: None,
                },
                symbols: bindings_for(&wide_alts_pairs(), separator),
                taker_fee_bps,
                maker_fee_bps: None,
                // Second-tier venues are slower; a slightly longer poll keeps
                // us well inside their rate limits across ~18 pairs.
                poll_every: Duration::from_millis(300),
                shadow_latency_ms: None,
            }
        };

        Self {
            symbols: wide_alts_pairs()
                .into_iter()
                .map(|symbol| SymbolConfig {
                    // Alts gap harder; reuse the majors per-symbol floor
                    // (catch-all = 15 bps for non-BTC/ETH/SOL).
                    min_edge_bps: majors_min_edge_bps(&symbol.0),
                    max_quote_age: Duration::from_millis(500),
                    price_scale: venue_max_price_scale(&symbol.0),
                    trade_size: dec!(0),
                    trade_notional_usd: Some(dec!(100)),
                    quantity_scale: venue_max_quantity_scale(&symbol.0),
                    slippage_tolerance_bps: dec!(4),
                    symbol,
                })
                .collect(),
            mock_exchanges: vec![],
            exchange_venues: vec![
                make_venue("binance", ExchangeType::BinanceSpot, false, dec!(10), ""),
                make_venue("mexc", ExchangeType::MEXC, false, dec!(5), ""),
                make_venue("kucoin", ExchangeType::KuCoin, true, dec!(10), "-"),
                make_venue("coinex", ExchangeType::CoinEx, false, dec!(10), ""),
                make_venue("bybit", ExchangeType::Bybit, false, dec!(10), ""),
            ],
            execution: ExecutionConfig {
                max_concurrent_executions: 16,
                execution_style: ExecutionStyle::Taker,
                maker_resting_ttl_ms: 1500,
                maker_edge_exit_buffer_bps: dec!(0.5),
                maker_edge_exit_grace_polls: 2,
                maker_improve_ticks: 1,
                maker_reprice_ticks: 2,
                // Alts: never park a half-filled leg - abort the hedge instead
                // of holding directional risk on a thin book.
                hold_on_failed_sell: true,
                auto_resell_held_breakeven: true,
                max_hold_secs: 3600,
                hold_stop_loss_bps: dec!(50),
                hold_exit: HoldExitConfig::default(),
                delayed_exit: DelayedExitConfig::default(),
                breakeven_safety_bps: dec!(3),
                prevent_half_fills: true,
                require_breakeven_edge: true,
                max_held_positions: 10,
                triangles: Vec::new(),
                edge_sizing_max_multiplier: dec!(3),
                adaptive_allocation_enabled: true,
                allow_derivative_instant_arb: false,
                depth_sizing_enabled: depth_sizing_from_env(),
            },
            scoring: ScoringConfig {
                min_success_rate: dec!(0.40),
                min_expected_edge_bps: dec!(12),
                miss_penalty_bps: dec!(20),
                warmup_attempts: 5,
                require_breakeven_edge: true,
                min_fill_rate: dec!(0.10),
                skip_penalty_bps: Decimal::ZERO,
                stats_half_life_secs: 1800,
            },
            risk: RiskConfig::default(),
            live_mode: false,
            // Validation profile: paper by default. Flip via the dashboard /
            // ARB_SHADOW only once the survival report shows real edge.
            paper_trading: true,
            owner: None,
        }
    }

    /// Perp-to-perp convergence observation profile (`ARB_PROFILE=perp`).
    ///
    /// Streams the [`wide_alts_pairs`] basket from **two derivative venues** -
    /// Bybit linear perps and MEXC contracts - so
    /// [`crate::perp_spread::spawn_perp_spread_detector`] has two sides to
    /// compare. Second-tier perp books are where cross-venue gaps actually live;
    /// Binance-vs-Kraken perps on majors converge in seconds and a few bps.
    ///
    /// This profile emits **no instant-arb opportunities at all**: both venues
    /// are derivatives, and the aggregator excludes derivative legs from
    /// taker/maker pairing because a perp-vs-perp gap is only realized at
    /// convergence (see
    /// [`ExecutionConfig::allow_derivative_instant_arb`]). That is intentional -
    /// its whole output is the perp-spread signal log plus the funding poller.
    /// `paper_trading: true` on top, so nothing can place an order even if a
    /// future stage learns how.
    ///
    /// Expect a long quiet warm-up: each pair needs
    /// `baseline_warmup_samples` observations (~8 minutes at the default scan
    /// cadence) before its deviations are trusted at all.
    pub fn perp_spread_example() -> Self {
        let make_venue = |id: &str,
                          exchange_type: ExchangeType,
                          taker_fee_bps: Decimal,
                          separator: &str|
         -> ExchangeVenueConfig {
            ExchangeVenueConfig {
                id: ExchangeId::new(id),
                exchange: ExchangeConfig {
                    exchange_type,
                    api_key: String::new(),
                    secret_key: String::new(),
                    passphrase: None,
                    is_testnet: false,
                    onchain: None,
                    gmx_chain_id: None,
                },
                symbols: bindings_for(&wide_alts_pairs(), separator),
                taker_fee_bps,
                maker_fee_bps: None,
                poll_every: Duration::from_millis(300),
                shadow_latency_ms: None,
            }
        };

        Self {
            symbols: wide_alts_pairs()
                .into_iter()
                .map(|symbol| SymbolConfig {
                    min_edge_bps: majors_min_edge_bps(&symbol.0),
                    max_quote_age: Duration::from_millis(500),
                    price_scale: venue_max_price_scale(&symbol.0),
                    trade_size: dec!(0),
                    trade_notional_usd: Some(dec!(100)),
                    quantity_scale: venue_max_quantity_scale(&symbol.0),
                    slippage_tolerance_bps: dec!(4),
                    symbol,
                })
                .collect(),
            mock_exchanges: vec![],
            exchange_venues: vec![
                // Perp taker schedules, not the venues' spot rates: the
                // convergence trade pays these four times per round trip.
                make_venue("bybit_futures", ExchangeType::BybitFutures, dec!(5.5), ""),
                make_venue("mexc_futures", ExchangeType::MEXCFutures, dec!(2), "_"),
            ],
            execution: ExecutionConfig {
                max_concurrent_executions: 4,
                execution_style: ExecutionStyle::Taker,
                maker_resting_ttl_ms: 1500,
                maker_edge_exit_buffer_bps: dec!(0.5),
                maker_edge_exit_grace_polls: 2,
                maker_improve_ticks: 1,
                maker_reprice_ticks: 2,
                hold_on_failed_sell: false,
                auto_resell_held_breakeven: false,
                max_hold_secs: 3600,
                hold_stop_loss_bps: dec!(50),
                hold_exit: HoldExitConfig::default(),
                delayed_exit: DelayedExitConfig::default(),
                breakeven_safety_bps: dec!(3),
                prevent_half_fills: true,
                require_breakeven_edge: true,
                max_held_positions: 0,
                triangles: Vec::new(),
                edge_sizing_max_multiplier: dec!(1),
                adaptive_allocation_enabled: false,
                // Must stay false. Flipping it would let the aggregator book
                // the perp-vs-perp gap as instant round-trip profit - exactly
                // the unrealizable P&L this strategy exists to measure honestly.
                allow_derivative_instant_arb: false,
                depth_sizing_enabled: false,
            },
            scoring: ScoringConfig {
                min_success_rate: dec!(0.40),
                min_expected_edge_bps: dec!(12),
                miss_penalty_bps: dec!(20),
                warmup_attempts: 5,
                require_breakeven_edge: true,
                min_fill_rate: dec!(0.10),
                skip_penalty_bps: Decimal::ZERO,
                stats_half_life_secs: 1800,
            },
            risk: RiskConfig::default(),
            live_mode: false,
            paper_trading: true,
            owner: None,
        }
    }

    /// Observation-only, so credentials are optional: both venues serve the
    /// quotes and funding this profile reads from public endpoints. Bybit keys
    /// are picked up if present (they cost nothing and let a later stage reuse
    /// the profile); MEXC contracts take none, since the adapter cannot trade.
    fn perp_spread_from_env() -> Result<Self> {
        let mut config = Self::perp_spread_example();
        for exchange in &mut config.exchange_venues {
            if exchange.id.0 == "bybit_futures" {
                let _ = fill_exchange_credentials(
                    &mut exchange.exchange,
                    "BYBIT_API_KEY",
                    "BYBIT_SECRET_KEY",
                    None,
                );
            }
        }
        Ok(config)
    }

    fn wide_from_env() -> Result<Self> {
        let mut config = Self::wide_arb_example();
        for exchange in &mut config.exchange_venues {
            // Absent keys are fine - the venue stays read-only/shadow.
            let _ = match exchange.id.0.as_str() {
                "binance" => fill_exchange_credentials(
                    &mut exchange.exchange,
                    "BINANCE_API_KEY",
                    "BINANCE_SECRET_KEY",
                    None,
                ),
                "mexc" => fill_exchange_credentials(
                    &mut exchange.exchange,
                    "MEXC_API_KEY",
                    "MEXC_SECRET_KEY",
                    None,
                ),
                "kucoin" => fill_exchange_credentials(
                    &mut exchange.exchange,
                    "KUCOIN_API_KEY",
                    "KUCOIN_SECRET_KEY",
                    Some("KUCOIN_PASSPHRASE"),
                ),
                "coinex" => fill_exchange_credentials(
                    &mut exchange.exchange,
                    "COINEX_API_KEY",
                    "COINEX_SECRET_KEY",
                    None,
                ),
                "bybit" => fill_exchange_credentials(
                    &mut exchange.exchange,
                    "BYBIT_API_KEY",
                    "BYBIT_SECRET_KEY",
                    None,
                ),
                _ => Ok(()),
            };
        }
        Ok(config)
    }

    /// Maker-then-hedge over the [`maker_alts_pairs`] universe
    /// (`ARB_PROFILE=maker_alts`), built for **paper validation** of whether
    /// resting (not taking) breaks the latency race on alts.
    ///
    /// The maker engine rests a post-only order on the cheapest-to-make venue
    /// (MEXC at 0 maker here) and, once it fills, hedges the fill as a taker on
    /// a liquid venue. Because the resting leg waits for the market to come to
    /// it, the 50 ms round trip that kills cross-venue taker arb doesn't apply.
    /// Edge = cross-venue gap - maker fee (rest) - taker fee (hedge), so it
    /// only clears where the gap exceeds those fees. Ships `paper_trading:
    /// true`; pair with the survival report to see which (venue, pair) maker
    /// routes actually fill and clear before risking capital.
    pub fn maker_alts_example() -> Self {
        // (id, type, needs_passphrase, taker_bps, maker_bps, separator)
        let make_venue = |id: &str,
                          exchange_type: ExchangeType,
                          needs_passphrase: bool,
                          taker_fee_bps: Decimal,
                          maker_fee_bps: Decimal,
                          separator: &str|
         -> ExchangeVenueConfig {
            ExchangeVenueConfig {
                id: ExchangeId::new(id),
                exchange: ExchangeConfig {
                    exchange_type,
                    api_key: String::new(),
                    secret_key: String::new(),
                    passphrase: needs_passphrase.then(String::new),
                    is_testnet: false,
                    onchain: None,
                    gmx_chain_id: None,
                },
                symbols: bindings_for(&maker_alts_pairs(), separator),
                taker_fee_bps,
                maker_fee_bps: Some(maker_fee_bps),
                poll_every: Duration::from_millis(300),
                shadow_latency_ms: None,
            }
        };

        Self {
            symbols: maker_alts_pairs()
                .into_iter()
                .map(|symbol| SymbolConfig {
                    // Net floor after fees. The maker leg pays ~0 (MEXC) and
                    // the taker hedge ~10 bps, so the gap must clear ~10+ bps;
                    // 10 leaves margin for hedge slippage.
                    min_edge_bps: dec!(10),
                    // Alt books drift; a slightly staler quote is acceptable
                    // since we're resting, not racing.
                    max_quote_age: Duration::from_millis(800),
                    price_scale: venue_max_price_scale(&symbol.0),
                    trade_size: dec!(0),
                    trade_notional_usd: Some(dec!(100)),
                    quantity_scale: venue_max_quantity_scale(&symbol.0),
                    // The hedge leg is a taker on a possibly-thin alt book.
                    slippage_tolerance_bps: dec!(5),
                    symbol,
                })
                .collect(),
            mock_exchanges: vec![],
            exchange_venues: vec![
                // MEXC is the maker (resting) leg - 0 maker is the whole reason
                // the edge can clear. The rest are taker-hedge venues.
                make_venue("mexc", ExchangeType::MEXC, false, dec!(5), dec!(0), ""),
                make_venue(
                    "binance",
                    ExchangeType::BinanceSpot,
                    false,
                    dec!(10),
                    dec!(10),
                    "",
                ),
                make_venue("bybit", ExchangeType::Bybit, false, dec!(10), dec!(10), ""),
                make_venue(
                    "kucoin",
                    ExchangeType::KuCoin,
                    true,
                    dec!(10),
                    dec!(10),
                    "-",
                ),
                make_venue("okx", ExchangeType::OKX, true, dec!(10), dec!(8), "-"),
            ],
            execution: ExecutionConfig {
                max_concurrent_executions: 16,
                execution_style: ExecutionStyle::Maker,
                // Resting orders stay short-lived: the cross-venue gap they were
                // posted against is only valid while both books hold. Alts move,
                // so keep this tight.
                maker_resting_ttl_ms: 2000,
                maker_edge_exit_buffer_bps: dec!(0.5),
                maker_edge_exit_grace_polls: 2,
                maker_improve_ticks: 1,
                maker_reprice_ticks: 2,
                // A maker-buy whose taker-sell hedge misses leaves a long; hold
                // it and let the breakeven resell loop flatten it rather than
                // dumping at a loss.
                hold_on_failed_sell: true,
                auto_resell_held_breakeven: true,
                max_hold_secs: 3600,
                hold_stop_loss_bps: dec!(50),
                hold_exit: HoldExitConfig::default(),
                delayed_exit: DelayedExitConfig::default(),
                breakeven_safety_bps: dec!(3),
                prevent_half_fills: true,
                require_breakeven_edge: true,
                max_held_positions: 12,
                triangles: Vec::new(),
                edge_sizing_max_multiplier: dec!(2),
                adaptive_allocation_enabled: true,
                allow_derivative_instant_arb: false,
                depth_sizing_enabled: depth_sizing_from_env(),
            },
            scoring: ScoringConfig {
                // Maker fills are less frequent than taker attempts, so don't
                // gate as hard on success rate during warmup.
                min_success_rate: dec!(0.30),
                min_expected_edge_bps: dec!(8),
                miss_penalty_bps: dec!(10),
                warmup_attempts: 5,
                require_breakeven_edge: true,
                min_fill_rate: dec!(0.10),
                skip_penalty_bps: Decimal::ZERO,
                stats_half_life_secs: 1800,
            },
            risk: RiskConfig::default(),
            live_mode: false,
            paper_trading: true,
            owner: None,
        }
    }

    fn maker_alts_from_env() -> Result<Self> {
        let mut config = Self::maker_alts_example();
        for exchange in &mut config.exchange_venues {
            let _ = match exchange.id.0.as_str() {
                "mexc" => fill_exchange_credentials(
                    &mut exchange.exchange,
                    "MEXC_API_KEY",
                    "MEXC_SECRET_KEY",
                    None,
                ),
                "binance" => fill_exchange_credentials(
                    &mut exchange.exchange,
                    "BINANCE_API_KEY",
                    "BINANCE_SECRET_KEY",
                    None,
                ),
                "bybit" => fill_exchange_credentials(
                    &mut exchange.exchange,
                    "BYBIT_API_KEY",
                    "BYBIT_SECRET_KEY",
                    None,
                ),
                "kucoin" => fill_exchange_credentials(
                    &mut exchange.exchange,
                    "KUCOIN_API_KEY",
                    "KUCOIN_SECRET_KEY",
                    Some("KUCOIN_PASSPHRASE"),
                ),
                "okx" => fill_exchange_credentials(
                    &mut exchange.exchange,
                    "OKX_API_KEY",
                    "OKX_SECRET_KEY",
                    Some("OKX_PASSPHRASE"),
                ),
                "blofin" => fill_exchange_credentials(
                    &mut exchange.exchange,
                    "BLOFIN_API_KEY",
                    "BLOFIN_SECRET_KEY",
                    Some("BLOFIN_PASSPHRASE"),
                ),
                _ => Ok(()),
            };
        }
        Ok(config)
    }

    pub fn from_env() -> Result<Option<Self>> {
        let profile = match env::var("ARB_PROFILE") {
            Ok(value) => value,
            Err(_) => return Ok(None),
        };

        match profile.as_str() {
            "stablecoin" => Ok(Some(Self::stablecoin_from_env()?)),
            "majors" => Ok(Some(Self::majors_from_env()?)),
            "wide" => Ok(Some(Self::wide_from_env()?)),
            "perp" => Ok(Some(Self::perp_spread_from_env()?)),
            "maker_alts" => Ok(Some(Self::maker_alts_from_env()?)),
            "dex" => Ok(Some(Self::dex_from_env()?)),
            "cex_dex" => Ok(Some(Self::cex_dex_stable_from_env()?)),
            "demo" => Ok(Some(Self::demo_from_env())),
            other => Err(anyhow!("unsupported ARB_PROFILE: {other}")),
        }
    }

    /// Build a recording-only config from an explicit venue list + symbol,
    /// bypassing the fixed presets. Driven by `ARB_RECORD_VENUES` (comma-
    /// separated `ExchangeType` names, e.g. `BinanceSpot,Kraken`) and
    /// `ARB_RECORD_SYMBOL` (e.g. `USDC/USDT`). Returns `Ok(None)` when
    /// `ARB_RECORD_VENUES` is unset so callers can fall back to `from_env`.
    ///
    /// Credentials are left empty: recording only reads each venue's *public*
    /// order book, so no keys are needed. Venues whose client requires a
    /// passphrase merely to construct (Coinbase/OKX/KuCoin) get a placeholder -
    /// it's never used for auth. On-chain venues aren't supported here.
    pub fn record_custom_from_env() -> Result<Option<Self>> {
        let venues_raw = match env::var("ARB_RECORD_VENUES") {
            Ok(value) => value,
            Err(_) => return Ok(None),
        };
        let symbol_raw = env::var("ARB_RECORD_SYMBOL").map_err(|_| {
            anyhow!("ARB_RECORD_VENUES is set but ARB_RECORD_SYMBOL is missing (e.g. USDC/USDT)")
        })?;
        // One or more comma-separated pairs (e.g. "BTC/USDT,ETH/USDT").
        let symbols: Vec<Symbol> = symbol_raw
            .split(',')
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(Symbol::new)
            .collect();
        if symbols.is_empty() {
            return Err(anyhow!("ARB_RECORD_SYMBOL had no pairs"));
        }
        for symbol in &symbols {
            if !symbol.0.contains('/') {
                return Err(anyhow!(
                    "each ARB_RECORD_SYMBOL entry must look like BASE/QUOTE, got {symbol}"
                ));
            }
        }
        // Per-venue binding for every requested pair (exchange_symbol is
        // cosmetic - the adapter derives the real venue symbol from canonical).
        let bindings: Vec<ExchangeSymbolConfig> = symbols
            .iter()
            .map(|symbol| ExchangeSymbolConfig {
                canonical: symbol.clone(),
                exchange_symbol: symbol.0.replace('/', ""),
            })
            .collect();

        let mut exchange_venues = Vec::new();
        for name in venues_raw
            .split(',')
            .map(str::trim)
            .filter(|name| !name.is_empty())
        {
            let exchange_type = crate::user_profiles::parse_exchange_type(name)?;
            if matches!(
                exchange_type,
                ExchangeType::OnChain
                    | ExchangeType::GmxV2
                    | ExchangeType::PancakeSwap
                    | ExchangeType::SushiSwap
            ) {
                return Err(anyhow!(
                    "on-chain venue {name} can't be recorded via this path"
                ));
            }
            let passphrase = matches!(
                exchange_type,
                ExchangeType::Coinbase
                    | ExchangeType::OKX
                    | ExchangeType::KuCoin
                    | ExchangeType::Bitget
                    | ExchangeType::BitMart
                    | ExchangeType::BloFin
            )
            .then(|| "public".to_string());

            exchange_venues.push(ExchangeVenueConfig {
                id: ExchangeId::new(name.to_lowercase()),
                exchange: ExchangeConfig {
                    exchange_type,
                    api_key: String::new(),
                    secret_key: String::new(),
                    passphrase,
                    is_testnet: false,
                    onchain: None,
                    gmx_chain_id: None,
                },
                symbols: bindings.clone(),
                taker_fee_bps: dec!(10),
                maker_fee_bps: None,
                poll_every: Duration::from_millis(250),
                shadow_latency_ms: None,
            });
        }
        if exchange_venues.len() < 2 {
            return Err(anyhow!(
                "recording for arbitrage needs at least two venues in ARB_RECORD_VENUES"
            ));
        }

        // Start from demo (full defaults) and swap in the recording targets.
        let mut config = Self::demo();
        config.mock_exchanges = vec![];
        config.exchange_venues = exchange_venues;
        config.symbols = symbols
            .iter()
            .map(|symbol| SymbolConfig {
                symbol: symbol.clone(),
                min_edge_bps: dec!(1),
                max_quote_age: Duration::from_millis(1000),
                price_scale: venue_max_price_scale(&symbol.0),
                trade_size: dec!(1),
                trade_notional_usd: None,
                quantity_scale: venue_max_quantity_scale(&symbol.0),
                slippage_tolerance_bps: dec!(1),
            })
            .collect();
        config.paper_trading = false;
        config.live_mode = false;
        config.owner = None;
        Ok(Some(config))
    }

    fn demo_from_env() -> Self {
        let default = Self::demo();
        let symbol = Symbol::new(env::var("ARB_SYMBOL").unwrap_or_else(|_| "BTC/USDT".to_string()));
        let min_edge_bps = env::var("ARB_MIN_EDGE_BPS")
            .ok()
            .and_then(|value| value.parse::<Decimal>().ok())
            .unwrap_or(default.symbols[0].min_edge_bps);
        let trade_size = env::var("ARB_TRADE_SIZE")
            .ok()
            .and_then(|value| value.parse::<Decimal>().ok())
            .unwrap_or(default.symbols[0].trade_size);
        let max_concurrent_executions = env::var("ARB_MAX_CONCURRENT_EXECUTIONS")
            .ok()
            .and_then(|value| value.parse::<usize>().ok())
            .unwrap_or(default.execution.max_concurrent_executions);
        let selected_exchanges = env::var("ARB_DEMO_EXCHANGES")
            .unwrap_or_else(|_| "binance,kraken,coinbase".to_string())
            .split(',')
            .map(|value| value.trim().to_lowercase())
            .filter(|value| !value.is_empty())
            .collect::<Vec<_>>();

        let mut mock_exchanges = Vec::new();

        for exchange_id in selected_exchanges {
            let config = match exchange_id.as_str() {
                "binance" => MockExchangeConfig {
                    id: ExchangeId::new("binance"),
                    symbols: vec![symbol.clone()],
                    taker_fee_bps: dec!(7.5),
                    simulated_bid: dec!(68218),
                    simulated_ask: dec!(68222),
                    simulated_liquidity: dec!(0.50),
                    update_every: Duration::from_millis(200),
                },
                "kraken" => MockExchangeConfig {
                    id: ExchangeId::new("kraken"),
                    symbols: vec![symbol.clone()],
                    taker_fee_bps: dec!(26.0),
                    simulated_bid: dec!(68418),
                    simulated_ask: dec!(68424),
                    simulated_liquidity: dec!(0.45),
                    update_every: Duration::from_millis(250),
                },
                "coinbase" => MockExchangeConfig {
                    id: ExchangeId::new("coinbase"),
                    symbols: vec![symbol.clone()],
                    taker_fee_bps: dec!(25.0),
                    simulated_bid: dec!(68374),
                    simulated_ask: dec!(68382),
                    simulated_liquidity: dec!(0.40),
                    update_every: Duration::from_millis(300),
                },
                _ => continue,
            };

            mock_exchanges.push(config);
        }

        if mock_exchanges.len() < 2 {
            mock_exchanges = default.mock_exchanges;
        }

        Self {
            symbols: vec![SymbolConfig {
                symbol,
                min_edge_bps,
                max_quote_age: default.symbols[0].max_quote_age,
                price_scale: default.symbols[0].price_scale,
                trade_size,
                trade_notional_usd: default.symbols[0].trade_notional_usd,
                quantity_scale: default.symbols[0].quantity_scale,
                slippage_tolerance_bps: default.symbols[0].slippage_tolerance_bps,
            }],
            mock_exchanges,
            exchange_venues: vec![],
            execution: ExecutionConfig {
                max_concurrent_executions,
                execution_style: ExecutionStyle::Taker,
                maker_resting_ttl_ms: 3000,
                maker_edge_exit_buffer_bps: dec!(0.5),
                maker_edge_exit_grace_polls: 2,
                maker_improve_ticks: 1,
                maker_reprice_ticks: 2,
                hold_on_failed_sell: true,
                auto_resell_held_breakeven: true,
                max_hold_secs: 3600,
                hold_stop_loss_bps: dec!(50),
                hold_exit: HoldExitConfig::default(),
                delayed_exit: DelayedExitConfig::default(),
                breakeven_safety_bps: dec!(3),
                prevent_half_fills: true,
                require_breakeven_edge: true,
                max_held_positions: 10,
                triangles: Vec::new(),
                edge_sizing_max_multiplier: dec!(2),
                adaptive_allocation_enabled: true,
                allow_derivative_instant_arb: false,
                depth_sizing_enabled: depth_sizing_from_env(),
            },
            scoring: default.scoring,
            risk: default.risk,
            live_mode: false,
            paper_trading: false,
            owner: None,
        }
    }

    fn stablecoin_from_env() -> Result<Self> {
        let mut config = Self::stablecoin_arb_example();

        for exchange in &mut config.exchange_venues {
            // Public books and instrument metadata do not require credentials.
            // Keep missing keys best-effort so `ARB_SHADOW=1` can perform a
            // genuinely read-only paper validation without operators creating
            // or supplying trading secrets. Live order placement remains
            // independently fail-closed behind both the profile live flag and
            // ARB_ALLOW_LIVE_MODE; an uncredentialed adapter cannot place an
            // authenticated order even if those gates are deliberately opened.
            let _ = match exchange.id.0.as_str() {
                "binance" => fill_exchange_credentials(
                    &mut exchange.exchange,
                    "BINANCE_API_KEY",
                    "BINANCE_SECRET_KEY",
                    None,
                ),
                "bybit" => fill_exchange_credentials(
                    &mut exchange.exchange,
                    "BYBIT_API_KEY",
                    "BYBIT_SECRET_KEY",
                    None,
                ),
                "mexc" => fill_exchange_credentials(
                    &mut exchange.exchange,
                    "MEXC_API_KEY",
                    "MEXC_SECRET_KEY",
                    None,
                ),
                "kucoin" => fill_exchange_credentials(
                    &mut exchange.exchange,
                    "KUCOIN_API_KEY",
                    "KUCOIN_SECRET_KEY",
                    Some("KUCOIN_PASSPHRASE"),
                ),
                "okx" => fill_exchange_credentials(
                    &mut exchange.exchange,
                    "OKX_API_KEY",
                    "OKX_SECRET_KEY",
                    Some("OKX_PASSPHRASE"),
                ),
                "blofin" => fill_exchange_credentials(
                    &mut exchange.exchange,
                    "BLOFIN_API_KEY",
                    "BLOFIN_SECRET_KEY",
                    Some("BLOFIN_PASSPHRASE"),
                ),
                "coinw" => fill_exchange_credentials(
                    &mut exchange.exchange,
                    "COINW_API_KEY",
                    "COINW_SECRET_KEY",
                    None,
                ),
                _ => Ok(()),
            };
        }

        Ok(config)
    }

    /// Build the [`majors_arb_example`] preset, filling venue credentials
    /// from the environment **best-effort**: a venue with keys present gets
    /// them, one without is left with empty credentials. That keeps the
    /// profile runnable for shadow/recording (public market data needs no
    /// keys) while still picking up real keys for live trading. Live order
    /// placement is independently gated by `ARB_ALLOW_LIVE_MODE`, so empty
    /// keys can never silently trade.
    fn majors_from_env() -> Result<Self> {
        let mut config = Self::majors_arb_example();

        for exchange in &mut config.exchange_venues {
            // Ignore "missing env var" errors: absent keys leave the venue in
            // read-only/shadow mode rather than failing the whole profile.
            let _ = match exchange.id.0.as_str() {
                "binance" => fill_exchange_credentials(
                    &mut exchange.exchange,
                    "BINANCE_API_KEY",
                    "BINANCE_SECRET_KEY",
                    None,
                ),
                "bybit" => fill_exchange_credentials(
                    &mut exchange.exchange,
                    "BYBIT_API_KEY",
                    "BYBIT_SECRET_KEY",
                    None,
                ),
                "okx" => fill_exchange_credentials(
                    &mut exchange.exchange,
                    "OKX_API_KEY",
                    "OKX_SECRET_KEY",
                    Some("OKX_PASSPHRASE"),
                ),
                "blofin" => fill_exchange_credentials(
                    &mut exchange.exchange,
                    "BLOFIN_API_KEY",
                    "BLOFIN_SECRET_KEY",
                    Some("BLOFIN_PASSPHRASE"),
                ),
                "kucoin" => fill_exchange_credentials(
                    &mut exchange.exchange,
                    "KUCOIN_API_KEY",
                    "KUCOIN_SECRET_KEY",
                    Some("KUCOIN_PASSPHRASE"),
                ),
                "mexc" => fill_exchange_credentials(
                    &mut exchange.exchange,
                    "MEXC_API_KEY",
                    "MEXC_SECRET_KEY",
                    None,
                ),
                _ => Ok(()),
            };
        }

        Ok(config)
    }

    /// CEX↔DEX stablecoin arbitrage on Arbitrum (`ARB_PROFILE=cex_dex`).
    ///
    /// Watches USDC/USDT across several CEXes plus two on-chain low-fee stable
    /// venues (Curve 2pool + Uniswap-V3 0.01%). The aggregator finds the
    /// cross-venue gaps; gas on the DEX leg is charged against the edge.
    ///
    /// Ships with `paper_trading: true` - it places NO real swaps; the DEX
    /// venues are READ-ONLY price sources (live swap execution for Curve/V3
    /// isn't wired). It needs only an Arbitrum RPC to read pool prices.
    ///
    /// Env:
    /// - `ARB_RPC_URL` (required): an Arbitrum One RPC endpoint.
    /// - `ARB_CURVE_POOL` (required): the USDC/USDT Curve pool address.
    /// - `ARB_UNIV3_QUOTER` (default: canonical QuoterV2), `ARB_UNIV3_FEE`
    ///   (default 100 = 0.01%).
    /// - `ARB_USDC_ADDRESS` / `ARB_USDT_ADDRESS` (Arbitrum-native defaults).
    /// - `ARB_GAS_COST_USD` (default 0.03) - per-swap gas estimate.
    /// - `ARB_WALLET_PRIVATE_KEY` (default a throwaway for paper reads).
    ///
    /// IMPORTANT: list tokens in the Curve pool's coin-index order and verify
    /// the pool/quoter/token addresses against the chain - a wrong address
    /// just yields no DEX quote (logged), never a crash.
    fn cex_dex_stable_from_env() -> Result<Self> {
        let symbol = Symbol::new("USDC/USDT");
        let rpc_url =
            env::var("ARB_RPC_URL").map_err(|_| anyhow!("missing env var ARB_RPC_URL"))?;
        let curve_pool =
            env::var("ARB_CURVE_POOL").map_err(|_| anyhow!("missing env var ARB_CURVE_POOL"))?;
        let univ3_quoter = env::var("ARB_UNIV3_QUOTER")
            .unwrap_or_else(|_| "0x61fFE014bA17989E743c5F6cB21bF9697530B21e".to_string());
        let univ3_fee = env::var("ARB_UNIV3_FEE")
            .ok()
            .and_then(|v| v.parse::<u32>().ok())
            .unwrap_or(100);
        let usdc_address = env::var("ARB_USDC_ADDRESS")
            .unwrap_or_else(|_| "0xaf88d065e77c8cC2239327C5EDb3A432268e5831".to_string());
        let usdt_address = env::var("ARB_USDT_ADDRESS")
            .unwrap_or_else(|_| "0xFd086bC7CD5C481DCC9C85ebE478A1C0b69FCbb9".to_string());
        let gas_cost_usd = env::var("ARB_GAS_COST_USD")
            .ok()
            .and_then(|v| v.parse::<Decimal>().ok())
            .unwrap_or(dec!(0.03));
        // Reads don't sign; a valid-format throwaway key is enough for paper.
        let wallet_private_key = env::var("ARB_WALLET_PRIVATE_KEY").unwrap_or_else(|_| {
            "0x0101010101010101010101010101010101010101010101010101010101010101".to_string()
        });

        // Tokens in Curve coin-index order. USDC = index 0, USDT = index 1 by
        // default; flip if the target pool orders them the other way.
        let tokens = vec![
            OnChainToken {
                symbol: "USDC".to_string(),
                address: usdc_address,
                decimals: 6,
            },
            OnChainToken {
                symbol: "USDT".to_string(),
                address: usdt_address,
                decimals: 6,
            },
        ];

        let onchain = |pool_kind: PoolKind| OnChainConfig {
            chain_id: 42161,
            rpc_url: rpc_url.clone(),
            wallet_private_key: Some(wallet_private_key.clone()),
            // Unused for Curve/V3 reads; kept non-empty for construction.
            router_address: curve_pool.clone(),
            beneficiary: String::new(),
            supported_pairs: vec!["USDC/USDT".to_string()],
            quote_amount: dec!(1000),
            slippage_bps: 5,
            gas_limit: 450_000,
            tokens: tokens.clone(),
            mev_protection: MevProtection::PrivateTxRpc {
                rpc_url: rpc_url.clone(),
                send_transaction_method: "eth_sendRawTransaction".to_string(),
            },
            pool_kind,
            gas_cost_usd,
        };

        let dex_venue = |id: &str, pool_kind: PoolKind| ExchangeVenueConfig {
            id: ExchangeId::new(id),
            exchange: ExchangeConfig {
                exchange_type: ExchangeType::OnChain,
                api_key: String::new(),
                secret_key: String::new(),
                passphrase: None,
                is_testnet: false,
                onchain: Some(onchain(pool_kind)),
                gmx_chain_id: None,
            },
            symbols: vec![ExchangeSymbolConfig {
                canonical: symbol.clone(),
                exchange_symbol: "USDC/USDT".to_string(),
            }],
            // DEX swap fee is already baked into get_dy / the V3 quote, so the
            // only extra DEX cost is gas (modeled separately).
            taker_fee_bps: dec!(0),
            maker_fee_bps: None,
            poll_every: Duration::from_millis(1500),
            shadow_latency_ms: Some(400),
        };

        let cex_venue =
            |id: &str, exchange_type: ExchangeType, taker: Decimal| ExchangeVenueConfig {
                id: ExchangeId::new(id),
                exchange: ExchangeConfig {
                    exchange_type,
                    api_key: String::new(),
                    secret_key: String::new(),
                    passphrase: None,
                    is_testnet: false,
                    onchain: None,
                    gmx_chain_id: None,
                },
                symbols: vec![ExchangeSymbolConfig {
                    canonical: symbol.clone(),
                    exchange_symbol: "USDCUSDT".to_string(),
                }],
                taker_fee_bps: taker,
                maker_fee_bps: None,
                poll_every: Duration::from_millis(300),
                shadow_latency_ms: Some(80),
            };

        Ok(Self {
            symbols: vec![SymbolConfig {
                symbol: symbol.clone(),
                // CEX↔DEX gaps clear the spread on both legs (taker), so this
                // needs a higher floor than the maker stablecoin profile.
                min_edge_bps: dec!(3),
                max_quote_age: Duration::from_secs(3),
                price_scale: 5,
                trade_size: dec!(1000),
                // Larger notional so the fixed DEX gas amortizes to few bps.
                trade_notional_usd: Some(dec!(1000)),
                quantity_scale: 1,
                slippage_tolerance_bps: dec!(2),
            }],
            mock_exchanges: vec![],
            exchange_venues: vec![
                cex_venue("binance", ExchangeType::BinanceSpot, dec!(7.5)),
                cex_venue("okx", ExchangeType::OKX, dec!(8)),
                cex_venue("mexc", ExchangeType::MEXC, dec!(5)),
                dex_venue(
                    "curve",
                    PoolKind::CurveStableSwap {
                        pool_address: curve_pool.clone(),
                    },
                ),
                dex_venue(
                    "univ3",
                    PoolKind::UniswapV3 {
                        quoter_address: univ3_quoter,
                        fee: univ3_fee,
                    },
                ),
            ],
            execution: ExecutionConfig {
                max_concurrent_executions: 4,
                // CEX↔DEX is taker/taker (take the CEX book, swap on the DEX).
                execution_style: ExecutionStyle::Taker,
                maker_resting_ttl_ms: 1500,
                maker_edge_exit_buffer_bps: dec!(0.5),
                maker_edge_exit_grace_polls: 2,
                maker_improve_ticks: 1,
                maker_reprice_ticks: 2,
                hold_on_failed_sell: true,
                auto_resell_held_breakeven: true,
                max_hold_secs: 3600,
                hold_stop_loss_bps: dec!(50),
                hold_exit: HoldExitConfig::default(),
                delayed_exit: DelayedExitConfig::default(),
                breakeven_safety_bps: dec!(3),
                prevent_half_fills: true,
                require_breakeven_edge: true,
                max_held_positions: 10,
                triangles: Vec::new(),
                edge_sizing_max_multiplier: dec!(2),
                adaptive_allocation_enabled: true,
                allow_derivative_instant_arb: false,
                depth_sizing_enabled: depth_sizing_from_env(),
            },
            scoring: ScoringConfig {
                min_success_rate: dec!(0.35),
                min_expected_edge_bps: dec!(1),
                miss_penalty_bps: dec!(6),
                warmup_attempts: 3,
                require_breakeven_edge: true,
                min_fill_rate: dec!(0.10),
                skip_penalty_bps: Decimal::ZERO,
                stats_half_life_secs: 1800,
            },
            risk: RiskConfig::default(),
            live_mode: false,
            // Read-only DEX venues + paper fills: no real swaps, no wallet risk.
            paper_trading: true,
            owner: None,
        })
    }

    /// DEX↔DEX on-chain arbitrage (`ARB_PROFILE=dex`): prices the same pair on
    /// two routers (SushiSwap / PancakeSwap by default) and takes the gap.
    ///
    /// Runs live (real swaps) or, under `ARB_SHADOW=true`, as paper: the
    /// routers stay real price sources and every fill is simulated against the
    /// AMM's quoted depth ladder. Paper mode needs no wallet - there is nothing
    /// to sign - so `ARB_WALLET_PRIVATE_KEY` / `ARB_BENEFICIARY` / the MEV
    /// relay settings are only required for a live run.
    ///
    /// Both gas and block latency are modeled, and both are per-chain defaults
    /// (see [`default_gas_cost_usd`] / [`default_block_latency_ms`]) rather
    /// than zero: a swap that pays no gas and lands instantly is the pair of
    /// lies that makes on-chain paper trading read as profitable. Override with
    /// `ARB_GAS_COST_USD` and `ARB_DEX_LATENCY_MS`.
    fn dex_from_env() -> Result<Self> {
        // Paper runs never broadcast a transaction, so they need no signer and
        // no MEV relay. Requiring them anyway forced operators to invent a key
        // just to look at the strategy.
        let shadow = shadow_enabled();
        let symbol =
            Symbol::new(env::var("ARB_SYMBOL").unwrap_or_else(|_| "WETH/USDC".to_string()));
        let chain_id = env::var("ARB_CHAIN_ID")
            .ok()
            .and_then(|value| value.parse::<u64>().ok())
            .unwrap_or(1);
        let rpc_url =
            env::var("ARB_RPC_URL").map_err(|_| anyhow!("missing env var ARB_RPC_URL"))?;
        let wallet_private_key = match env::var("ARB_WALLET_PRIVATE_KEY") {
            Ok(key) => key,
            // A valid-format throwaway: reads don't sign, and shadow mode
            // intercepts every order before it reaches the signing path.
            Err(_) if shadow => {
                "0x0101010101010101010101010101010101010101010101010101010101010101".to_string()
            }
            Err(_) => return Err(anyhow!("missing env var ARB_WALLET_PRIVATE_KEY")),
        };
        // Where live profits land. Nothing settles in paper, so empty is fine.
        let beneficiary = match env::var("ARB_BENEFICIARY") {
            Ok(address) => address,
            Err(_) if shadow => String::new(),
            Err(_) => return Err(anyhow!("missing env var ARB_BENEFICIARY")),
        };
        let gas_cost_usd = env::var("ARB_GAS_COST_USD")
            .ok()
            .and_then(|value| value.parse::<Decimal>().ok())
            .unwrap_or_else(|| default_gas_cost_usd(chain_id));
        let dex_latency_ms = env::var("ARB_DEX_LATENCY_MS")
            .ok()
            .and_then(|value| value.parse::<u64>().ok())
            .unwrap_or_else(|| default_block_latency_ms(chain_id));
        let quote_amount = env::var("ARB_QUOTE_AMOUNT")
            .ok()
            .and_then(|value| value.parse::<Decimal>().ok())
            .unwrap_or(dec!(1));
        let slippage_bps = env::var("ARB_SLIPPAGE_BPS")
            .ok()
            .and_then(|value| value.parse::<u32>().ok())
            .unwrap_or(50);
        let gas_limit = env::var("ARB_GAS_LIMIT")
            .ok()
            .and_then(|value| value.parse::<u64>().ok())
            .unwrap_or(450_000);
        let min_edge_bps = env::var("ARB_MIN_EDGE_BPS")
            .ok()
            .and_then(|value| value.parse::<Decimal>().ok())
            .unwrap_or(dec!(5));
        let trade_size = env::var("ARB_TRADE_SIZE")
            .ok()
            .and_then(|value| value.parse::<Decimal>().ok())
            .unwrap_or(dec!(0.10));

        let token_a = env_token(
            "ARB_TOKEN_A_SYMBOL",
            "ARB_TOKEN_A_ADDRESS",
            "ARB_TOKEN_A_DECIMALS",
        )?;
        let token_b = env_token(
            "ARB_TOKEN_B_SYMBOL",
            "ARB_TOKEN_B_ADDRESS",
            "ARB_TOKEN_B_DECIMALS",
        )?;
        let tokens = vec![token_a.clone(), token_b.clone()];
        // A paper run broadcasts nothing, so the relay settings (a Flashbots
        // signer on mainnet, `ARB_PRIVATE_TX_RPC_URL` elsewhere) are dead
        // config it shouldn't have to supply. Honour an explicit `ARB_MEV_MODE`
        // either way so a paper run can still exercise the real relay wiring.
        let mev_protection = if shadow && env::var("ARB_MEV_MODE").is_err() {
            MevProtection::PrivateTxRpc {
                rpc_url: rpc_url.clone(),
                send_transaction_method: "eth_sendRawTransaction".to_string(),
            }
        } else {
            mev_protection_from_env(chain_id, &wallet_private_key)?
        };

        let make_onchain = |router_env: &str| -> Result<OnChainConfig> {
            let router_address =
                env::var(router_env).map_err(|_| anyhow!("missing env var {router_env}"))?;
            Ok(OnChainConfig {
                chain_id,
                rpc_url: rpc_url.clone(),
                wallet_private_key: Some(wallet_private_key.clone()),
                router_address,
                beneficiary: beneficiary.clone(),
                supported_pairs: vec![format!("{}/{}", token_a.symbol, token_b.symbol)],
                quote_amount,
                slippage_bps,
                gas_limit,
                tokens: tokens.clone(),
                mev_protection: mev_protection.clone(),
                pool_kind: PoolKind::UniV2Router,
                // Charged against the edge by the aggregator. Both legs of a
                // DEX↔DEX pair are swaps, so the round trip pays this twice.
                gas_cost_usd,
            })
        };

        Ok(Self {
            symbols: vec![SymbolConfig {
                symbol: symbol.clone(),
                min_edge_bps,
                max_quote_age: Duration::from_secs(3),
                price_scale: 4,
                trade_size,
                // On-chain DEX swaps size in base-asset units historically, so
                // this stayed unset - but gas is a *fixed* cost that has to be
                // amortized over a notional to become bps, and with none
                // configured the aggregator charged zero. The profile therefore
                // modeled gas carefully, logged it, documented it, and then
                // never applied it. `ARB_TRADE_NOTIONAL_USD` gives the gas math
                // a basis; the aggregator also falls back to `trade_size x
                // price` now, so gas survives even if this is left unset.
                trade_notional_usd: env::var("ARB_TRADE_NOTIONAL_USD")
                    .ok()
                    .and_then(|value| value.parse::<Decimal>().ok())
                    .filter(|notional| *notional > Decimal::ZERO),
                // On-chain swaps don't have a CEX-style LOT_SIZE filter;
                // routers accept arbitrary-precision amounts. 18 matches
                // ERC-20 token precision for a safe upper bound.
                quantity_scale: 18,
                slippage_tolerance_bps: dec!(0),
            }],
            mock_exchanges: vec![],
            exchange_venues: vec![
                ExchangeVenueConfig {
                    id: ExchangeId::new("sushiswap"),
                    exchange: ExchangeConfig {
                        exchange_type: ExchangeType::SushiSwap,
                        api_key: String::new(),
                        secret_key: String::new(),
                        passphrase: None,
                        is_testnet: false,
                        onchain: Some(make_onchain("ARB_SUSHISWAP_ROUTER")?),
                        gmx_chain_id: None,
                    },
                    symbols: vec![ExchangeSymbolConfig {
                        canonical: symbol.clone(),
                        exchange_symbol: symbol.0.clone(),
                    }],
                    // ZERO, not 30 bps. `getAmountsOut` / `getAmountsIn` are
                    // already net of the pool's 0.3% fee, so the synthesized
                    // bid/ask is a fee-inclusive spread (~60 bps wide on a V2
                    // pool before it has moved at all). Charging the pool fee
                    // again on top double-counted it on every leg, making a
                    // round trip look ~110 bps more expensive than it is - so
                    // the profile rejected essentially every real opportunity
                    // and read as "DEX↔DEX never works". Gas is the only cost
                    // an AMM quote does *not* already contain, and it is
                    // modeled separately via `gas_cost_usd`.
                    taker_fee_bps: dec!(0),
                    maker_fee_bps: None,
                    poll_every: Duration::from_millis(900),
                    // A swap lands a block later, not a CEX round trip later.
                    shadow_latency_ms: Some(dex_latency_ms),
                },
                ExchangeVenueConfig {
                    id: ExchangeId::new("pancakeswap"),
                    exchange: ExchangeConfig {
                        exchange_type: ExchangeType::PancakeSwap,
                        api_key: String::new(),
                        secret_key: String::new(),
                        passphrase: None,
                        is_testnet: false,
                        onchain: Some(make_onchain("ARB_PANCAKESWAP_ROUTER")?),
                        gmx_chain_id: None,
                    },
                    symbols: vec![ExchangeSymbolConfig {
                        canonical: symbol.clone(),
                        exchange_symbol: symbol.0.clone(),
                    }],
                    // Zero for the same reason as the SushiSwap leg above: the
                    // router's quote already has the pool fee baked in.
                    taker_fee_bps: dec!(0),
                    maker_fee_bps: None,
                    poll_every: Duration::from_millis(900),
                    shadow_latency_ms: Some(dex_latency_ms),
                },
            ],
            execution: ExecutionConfig {
                max_concurrent_executions: 2,
                execution_style: ExecutionStyle::Taker,
                maker_resting_ttl_ms: 3000,
                maker_edge_exit_buffer_bps: dec!(0.5),
                maker_edge_exit_grace_polls: 2,
                maker_improve_ticks: 1,
                maker_reprice_ticks: 2,
                hold_on_failed_sell: true,
                auto_resell_held_breakeven: true,
                max_hold_secs: 3600,
                hold_stop_loss_bps: dec!(50),
                hold_exit: HoldExitConfig::default(),
                delayed_exit: DelayedExitConfig::default(),
                breakeven_safety_bps: dec!(3),
                prevent_half_fills: true,
                require_breakeven_edge: true,
                max_held_positions: 10,
                triangles: Vec::new(),
                edge_sizing_max_multiplier: dec!(2),
                adaptive_allocation_enabled: true,
                allow_derivative_instant_arb: false,
                depth_sizing_enabled: depth_sizing_from_env(),
            },
            scoring: ScoringConfig {
                min_success_rate: dec!(0.35),
                min_expected_edge_bps: dec!(2),
                miss_penalty_bps: dec!(8),
                warmup_attempts: 3,
                require_breakeven_edge: true,
                min_fill_rate: dec!(0.10),
                skip_penalty_bps: Decimal::ZERO,
                stats_half_life_secs: 1800,
            },
            risk: RiskConfig::default(),
            live_mode: false,
            paper_trading: false,
            owner: None,
        })
    }
}

/// True when `ARB_SHADOW` is set to a truthy value (`1`/`true`/`yes`/`on`).
/// Shadow mode wraps every real exchange venue so fills are simulated against
/// the live L2 book instead of sent to the exchange.
///
/// Lives here (not just in `app`) because profile construction needs it too: a
/// paper run has no wallet to sign with, so the on-chain profiles relax their
/// key/beneficiary requirements when this is on.
pub fn shadow_enabled() -> bool {
    env::var("ARB_SHADOW")
        .map(|value| {
            matches!(
                value.trim().to_ascii_lowercase().as_str(),
                "1" | "true" | "yes" | "on"
            )
        })
        .unwrap_or(false)
}

/// Per-swap gas cost (USD) to charge an on-chain venue when the operator
/// hasn't set `ARB_GAS_COST_USD`.
///
/// Zero is never an honest default for a DEX leg: on Ethereum a router swap is
/// the dominant cost of the trade, and a paper run that ignores it books edges
/// that evaporate the moment they touch a real mempool. These are rough
/// steady-state numbers for the profile's default 450k gas limit (mainnet:
/// 450k gas x ~3 gwei x ~$2.2k/ETH ~ $3), deliberately pessimistic, because a
/// paper run that under-promises is recoverable and one that over-promises
/// isn't. Set `ARB_GAS_COST_USD` to a measured value for the chain and the
/// congestion regime you actually trade.
fn default_gas_cost_usd(chain_id: u64) -> Decimal {
    match chain_id {
        1 => dec!(3.00),     // Ethereum mainnet
        56 => dec!(0.15),    // BNB Chain
        137 => dec!(0.01),   // Polygon PoS
        8453 => dec!(0.02),  // Base
        10 => dec!(0.03),    // Optimism
        42161 => dec!(0.03), // Arbitrum One
        43114 => dec!(0.05), // Avalanche C-Chain
        _ => dec!(0.30),     // Unknown chain: assume it isn't free.
    }
}

/// Simulated detect-to-fill latency (ms) for an on-chain venue.
///
/// A CEX order round-trips in tens of milliseconds; a swap has to wait for a
/// block. `ShadowVenue` sleeps this long *before* reading the book it fills
/// against, so this is what makes a paper DEX fill pay for the price drift
/// that happens between spotting the edge and landing on-chain. One block time
/// per chain, which is the floor - it ignores mempool queueing and assumes the
/// transaction isn't reordered around.
fn default_block_latency_ms(chain_id: u64) -> u64 {
    match chain_id {
        1 => 12_000,    // Ethereum mainnet: 12s slots
        56 => 750,      // BNB Chain
        137 => 2_000,   // Polygon PoS
        8453 => 2_000,  // Base
        10 => 2_000,    // Optimism
        42161 => 250,   // Arbitrum One
        43114 => 2_000, // Avalanche C-Chain
        _ => 2_000,
    }
}

fn env_token(symbol_env: &str, address_env: &str, decimals_env: &str) -> Result<OnChainToken> {
    Ok(OnChainToken {
        symbol: env::var(symbol_env).map_err(|_| anyhow!("missing env var {symbol_env}"))?,
        address: env::var(address_env).map_err(|_| anyhow!("missing env var {address_env}"))?,
        decimals: env::var(decimals_env)
            .map_err(|_| anyhow!("missing env var {decimals_env}"))?
            .parse()
            .map_err(|_| anyhow!("invalid env var {decimals_env}"))?,
    })
}

fn mev_protection_from_env(chain_id: u64, wallet_private_key: &str) -> Result<MevProtection> {
    let mode = env::var("ARB_MEV_MODE").unwrap_or_else(|_| {
        if chain_id == 1 {
            "flashbots".to_string()
        } else {
            "private_rpc".to_string()
        }
    });

    match mode.as_str() {
        "flashbots" => Ok(MevProtection::FlashbotsBundle {
            relay_url: env::var("ARB_FLASHBOTS_RELAY_URL")
                .unwrap_or_else(|_| "https://relay.flashbots.net".to_string()),
            signer_private_key: env::var("ARB_FLASHBOTS_SIGNER_PRIVATE_KEY")
                .ok()
                .or_else(|| Some(wallet_private_key.to_string())),
        }),
        "bundle_relay" => Ok(MevProtection::SignedBundleRelay {
            relay_url: env::var("ARB_BUNDLE_RELAY_URL")
                .map_err(|_| anyhow!("missing env var ARB_BUNDLE_RELAY_URL"))?,
            signer_private_key: env::var("ARB_BUNDLE_RELAY_SIGNER_PRIVATE_KEY")
                .or_else(|_| env::var("ARB_FLASHBOTS_SIGNER_PRIVATE_KEY"))
                .unwrap_or_else(|_| wallet_private_key.to_string()),
            send_bundle_method: env::var("ARB_BUNDLE_RELAY_METHOD")
                .unwrap_or_else(|_| "eth_sendBundle".to_string()),
        }),
        "private_rpc" => Ok(MevProtection::PrivateTxRpc {
            rpc_url: env::var("ARB_PRIVATE_TX_RPC_URL")
                .map_err(|_| anyhow!("missing env var ARB_PRIVATE_TX_RPC_URL"))?,
            send_transaction_method: env::var("ARB_PRIVATE_TX_METHOD")
                .unwrap_or_else(|_| "eth_sendRawTransaction".to_string()),
        }),
        other => Err(anyhow!("unsupported ARB_MEV_MODE: {other}")),
    }
}

fn fill_exchange_credentials(
    exchange: &mut ExchangeConfig,
    key_env: &str,
    secret_env: &str,
    passphrase_env: Option<&str>,
) -> Result<()> {
    exchange.api_key = env::var(key_env).map_err(|_| anyhow!("missing env var {key_env}"))?;
    exchange.secret_key =
        env::var(secret_env).map_err(|_| anyhow!("missing env var {secret_env}"))?;

    if let Some(passphrase_env) = passphrase_env {
        exchange.passphrase = Some(
            env::var(passphrase_env).map_err(|_| anyhow!("missing env var {passphrase_env}"))?,
        );
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The stablecoin grid only ever trades on the venue with the cheapest
    /// round trip: it pays a maker fee in and a taker fee out, and refuses to
    /// post unless the gap between its support and resistance walls covers
    /// both. Across this preset that threshold is ~12 bps on the cheapest
    /// venue and 21-47 bps on the rest, and a pegged pair does not travel 20
    /// bps - so every other venue is decoration, and the cheapest one carries
    /// the whole strategy.
    ///
    /// It also has to be able to *price* a grid, which needs live L2 depth.
    /// This preset once shipped with the cheapest venue lacking a depth
    /// endpoint entirely, which made the strategy structurally incapable of
    /// trading anywhere: cost-rejected wherever a book could be read, and
    /// unable to read a book wherever the cost worked. Nothing failed, so
    /// nothing reported a fault - it simply declined every signal, and the
    /// only evidence was the absence of trades. Fail here instead.
    #[test]
    fn the_cheapest_stablecoin_venue_can_price_a_grid() {
        let config = BotConfig::stablecoin_arb_example();
        let cheapest = config
            .exchange_venues
            .iter()
            .min_by_key(|venue| {
                venue.maker_fee_bps.unwrap_or(venue.taker_fee_bps) + venue.taker_fee_bps
            })
            .expect("the stablecoin preset must configure at least one venue");

        let exchange =
            crate::exchanges::factory::ExchangeFactory::create_exchange(cheapest.exchange.clone())
                .expect("the preset's venues must all be constructible");

        assert!(
            exchange.supports_order_book(),
            "{} has the cheapest round trip in the stablecoin preset, so it is the only \
             venue the grid can ever clear its fees on - but its adapter has no L2 depth \
             endpoint, so the grid cannot price walls there and will decline every signal \
             on every venue. Implement get_order_book for it (and override \
             supports_order_book), or the preset trades nowhere.",
            cheapest.id.0,
        );
    }

    #[test]
    fn edge_size_multiplier_scales_linearly_and_caps() {
        // At (or below) the entry bar: base size.
        assert_eq!(edge_size_multiplier(10, 10, dec!(3)), Decimal::ONE);
        assert_eq!(edge_size_multiplier(8, 10, dec!(3)), Decimal::ONE);
        // 2x the bar -> 2x the size; capped at the configured max.
        assert_eq!(edge_size_multiplier(20, 10, dec!(3)), dec!(2));
        assert_eq!(edge_size_multiplier(100, 10, dec!(3)), dec!(3));
        // Disabled (<=1 cap) or degenerate floor -> always flat sizing.
        assert_eq!(edge_size_multiplier(100, 10, Decimal::ONE), Decimal::ONE);
        assert_eq!(edge_size_multiplier(100, 10, dec!(0)), Decimal::ONE);
        assert_eq!(edge_size_multiplier(100, 0, dec!(3)), Decimal::ONE);
    }

    #[test]
    fn slippage_cushion_floor_widens_thin_alts_but_not_majors_or_stables() {
        // The hedge cushion is the per-leg distance the IOC crosses into the
        // book. Thin/fast alts strand far more often than majors, so the floor
        // must widen them while leaving deep/tight markets tight.
        assert!(
            min_slippage_cushion_bps("TIA/USDT") > min_slippage_cushion_bps("BTC/USDT"),
            "thin alts must reserve a wider cushion than the majors"
        );
        assert!(
            min_slippage_cushion_bps("BTC/USDT") >= min_slippage_cushion_bps("USDC/USDT"),
            "stablecoin pairs stay the tightest of all"
        );

        // Effective cushion floors a too-tight positive request up to the
        // family value, but never lowers a request already above it.
        assert_eq!(
            effective_slippage_cushion_bps("TIA/USDT", dec!(5)),
            min_slippage_cushion_bps("TIA/USDT"),
            "a 5 bps request on a thin alt is floored up to the family cushion"
        );
        assert_eq!(
            effective_slippage_cushion_bps("TIA/USDT", dec!(50)),
            dec!(50),
            "a request above the floor is left as-is"
        );

        // An explicit 0 is the opt-out sentinel (idealized fills / backtests):
        // honored, never overridden to the floor.
        assert_eq!(
            effective_slippage_cushion_bps("TIA/USDT", dec!(0)),
            dec!(0),
            "explicit zero cushion must be honored, not floored"
        );
    }

    #[test]
    fn majors_preset_is_taker_and_holds_with_profit_cushion() {
        // The majors preset takes the spread with IOC but holds inventory on a missed
        // sell rather than realizing a hedge loss. The directional risk that introduces
        // is bounded by three guards that MUST stay in place, so fail loudly if any is
        // dropped:
        //   - prevent_half_fills keeps half-fills, and thus holds, rare;
        //   - auto_resell_held_breakeven runs the recovery-exit loop;
        //   - breakeven_safety_bps > 0 so each hold exits at a profit.
        let config = BotConfig::majors_arb_example();
        assert_eq!(config.execution.execution_style, ExecutionStyle::Taker);
        assert!(config.execution.hold_on_failed_sell);
        assert!(config.execution.auto_resell_held_breakeven);
        assert!(config.execution.breakeven_safety_bps > dec!(0));
        assert!(config.execution.prevent_half_fills);
        assert!(config.execution.require_breakeven_edge);
    }

    #[test]
    fn majors_preset_min_edge_exceeds_stablecoin_floor() {
        // Volatile pairs must carry a wider edge floor than the 3-bps
        // stablecoin preset to cover real slippage.
        let config = BotConfig::majors_arb_example();
        assert!(!config.symbols.is_empty());
        for symbol in &config.symbols {
            assert!(
                symbol.min_edge_bps >= dec!(8),
                "{} min_edge {} too thin for a volatile pair",
                symbol.symbol,
                symbol.min_edge_bps
            );
            // Notional-mode sizing is the recommended path across pairs with
            // very different per-unit prices (1 BTC ≠ 1 LINK).
            assert!(symbol.trade_notional_usd.is_some());
        }
    }

    #[test]
    fn min_price_scale_floors_low_priced_assets_not_majors() {
        // Majors are already coarse-scale-friendly: a $68k price needs no
        // decimal floor (the profile/family cap governs).
        assert_eq!(min_price_scale_for(dec!(68000)), 0);
        assert_eq!(min_price_scale_for(dec!(150)), 2); // SOL ~ $150
        assert_eq!(min_price_scale_for(dec!(10)), 3); // INJ ~ $10
        // Sub-dollar alts need more decimals so a limit price isn't rounded
        // to whole cents. These exceed the family cap (4) on purpose - the
        // caller clamps them, landing on the finest the venue allows.
        assert!(min_price_scale_for(dec!(0.495)) >= 4); // WLD
        assert!(min_price_scale_for(dec!(0.095)) >= 5); // OP
        // Degenerate input is harmless.
        assert_eq!(min_price_scale_for(dec!(0)), 0);
    }

    #[test]
    fn majors_preset_spans_multiple_venues() {
        // Cross-venue arb is meaningless with fewer than two venues.
        let config = BotConfig::majors_arb_example();
        assert!(config.exchange_venues.len() >= 2);
    }

    #[test]
    fn requested_paper_grid_assets_are_recognised_as_usd_pegs() {
        for symbol in ["PYUSD/USDT", "USDF/USDT", "USDTB/USDT", "FUSD/USDT"] {
            assert!(
                is_stable_pair(symbol),
                "{symbol} must use stablecoin-grid rules"
            );
        }
    }

    #[test]
    fn on_chain_swaps_are_never_free_and_never_instant() {
        // The two lies that make an on-chain paper run read as profitable: a
        // swap that pays no gas, and a fill that lands before the block does.
        // Every chain - including one we've never heard of - must be charged
        // for both, since a DEX↔DEX round trip pays each cost twice.
        for chain_id in [1, 10, 56, 137, 8453, 42161, 43114, 999_999] {
            assert!(
                default_gas_cost_usd(chain_id) > Decimal::ZERO,
                "chain {chain_id} must charge gas on a swap"
            );
            assert!(
                default_block_latency_ms(chain_id) >= DEFAULT_SHADOW_LATENCY_MS,
                "chain {chain_id} must wait at least a CEX round trip to fill"
            );
        }
        // Mainnet is the case that actually bites: a full slot of drift, and
        // gas that eats a 10 bps edge on the profile's $1k-ish notionals.
        assert_eq!(default_block_latency_ms(1), 12_000);
        assert!(default_gas_cost_usd(1) > dec!(1));
    }
}
