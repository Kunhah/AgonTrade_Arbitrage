//! Live gas pricing for on-chain venues.
//!
//! # Why a static gas number is not good enough
//!
//! A swap's gas cost is not a property of the venue - it is a property of the
//! *moment*. Ethereum base fees move by an order of magnitude between a quiet
//! Sunday and an NFT mint; an L2's cost tracks the L1 blob market. A config
//! constant is therefore right only by accident, and it is wrong in the
//! direction that matters: the number is set once, during a calm period, by
//! someone sanity-checking their setup - and then quietly under-charges every
//! trade during exactly the congested windows when spreads look widest and the
//! bot most wants to trade.
//!
//! That is the failure this module removes. Gas is read from the chain, priced
//! through the gas token's live USD quote, and refreshed on a timer, so the
//! edge gate is charged what a swap costs *now*.
//!
//! # What it deliberately does not model
//!
//! Priority fees under contention, MEV backrunning, and the L1 data component
//! of an L2 transaction all make a real swap cost more than
//! `gas_price x gas_limit`. This module is therefore a floor, not a ceiling,
//! and the per-chain fallbacks it degrades to are set deliberately high. When
//! the live path fails, the operator gets the pessimistic number rather than an
//! optimistic one - a paper run that under-promises is recoverable, and one
//! that over-promises is not.

use std::collections::HashMap;
use std::sync::{Arc, RwLock};
use std::time::Duration;

use rust_decimal::Decimal;
use serde_json::Value;
use tracing::{debug, info, warn};

use crate::domain::ExchangeId;
use crate::exchanges::http_client::build_low_latency_client;

/// How often to re-read gas. Frequent enough to track a fee spike, infrequent
/// enough that it is a rounding error against the quote polling the bot already
/// does.
pub const DEFAULT_REFRESH_INTERVAL: Duration = Duration::from_secs(60);

/// Wei in one unit of a gas token (`10^18`). Written out rather than computed
/// because `Decimal` carries only 28-29 significant digits and this sits close
/// enough to that ceiling to be worth pinning exactly.
/// 10^18 = 0x0DE0B6B3_A7640000, split into `Decimal`'s low/mid/high words.
const WEI_PER_NATIVE: Decimal = Decimal::from_parts(0xA764_0000, 0x0DE0_B6B3, 0, false, 0);

/// USD cost of one swap: `gas_price_wei x gas_limit`, converted through the gas
/// token's USD price.
///
/// Returns `None` only when the arithmetic overflows a `Decimal`, which needs
/// an absurd gas price - the caller then falls back to the chain's static
/// estimate rather than silently charging zero.
pub fn swap_gas_cost_usd(
    gas_price_wei: u128,
    gas_limit: u64,
    native_price_usd: Decimal,
) -> Option<Decimal> {
    if native_price_usd <= Decimal::ZERO {
        return None;
    }
    let gas_price = Decimal::from_i128_with_scale(i128::try_from(gas_price_wei).ok()?, 0);
    let total_wei = gas_price.checked_mul(Decimal::from(gas_limit))?;
    let native_spent = total_wei.checked_div(WEI_PER_NATIVE)?;
    native_spent.checked_mul(native_price_usd)
}

/// Per-venue gas cost (USD per fill), shared between the refresher that writes
/// it and the aggregator that charges it.
///
/// A plain `HashMap` snapshot was fine while gas was a config constant. Now
/// that it tracks the chain, the gate has to read the *current* number rather
/// than whatever was true at startup, which is what this handle provides.
#[derive(Debug, Default)]
pub struct GasCosts {
    inner: RwLock<HashMap<ExchangeId, Decimal>>,
}

impl GasCosts {
    pub fn new(initial: HashMap<ExchangeId, Decimal>) -> Self {
        Self {
            inner: RwLock::new(initial),
        }
    }

    /// Gas for one fill on `venue`, or zero for a CEX (which has none).
    ///
    /// A poisoned lock degrades to zero gas, which is the optimistic direction.
    /// It is chosen anyway because the alternative - propagating an error into
    /// the hot detection path - would take the bot down over a bookkeeping
    /// mutex, and a poisoned lock here means the process is already in trouble.
    pub fn get(&self, venue: &ExchangeId) -> Decimal {
        self.inner
            .read()
            .map(|map| map.get(venue).copied().unwrap_or(Decimal::ZERO))
            .unwrap_or(Decimal::ZERO)
    }

    pub fn set(&self, venue: ExchangeId, cost_usd: Decimal) {
        if let Ok(mut map) = self.inner.write() {
            map.insert(venue, cost_usd);
        }
    }

    /// True when no venue in this bot pays gas - i.e. a pure-CEX profile. Lets
    /// callers skip spawning a refresher that would have nothing to do.
    pub fn is_empty(&self) -> bool {
        self.inner.read().map(|map| map.is_empty()).unwrap_or(true)
    }

    pub fn snapshot(&self) -> HashMap<ExchangeId, Decimal> {
        self.inner.read().map(|map| map.clone()).unwrap_or_default()
    }
}

/// What the refresher needs to re-price one on-chain venue.
#[derive(Debug, Clone)]
pub struct GasVenue {
    pub venue_id: ExchangeId,
    pub chain_id: u64,
    pub rpc_url: String,
    pub gas_limit: u64,
    /// Charged when the live read fails. Never zero - see the module header.
    pub fallback_gas_cost_usd: Decimal,
}

/// Poll `eth_gasPrice` for `rpc_url`.
async fn fetch_gas_price_wei(client: &reqwest::Client, rpc_url: &str) -> Option<u128> {
    let response: Value = client
        .post(rpc_url)
        .json(&serde_json::json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "eth_gasPrice",
            "params": [],
        }))
        .send()
        .await
        .ok()?
        .json()
        .await
        .ok()?;
    let hex = response.get("result")?.as_str()?;
    u128::from_str_radix(hex.trim_start_matches("0x"), 16).ok()
}

/// A public spot-ticker endpoint that can price a gas token in USD.
///
/// One source is one outage away from silence, and silence here is not benign:
/// losing the price does not stop the venue being priced, it makes it fall back
/// to the chain's *static* estimate - which is set deliberately pessimistic, is
/// what the operator then reads as the venue's gas in bps, and is the number
/// that decides whether the venue looks tradeable at all. A $50 trade on
/// Ethereum reads 600 bps a swap on the static figure. So a lookup that quietly
/// fails does not produce a missing number, it produces a wrong-looking venue,
/// and the operator has no way to tell the two apart.
///
/// Hence a chain of independent venues. Notably they need not be venues the
/// profile trades, or holds keys for - these are all public, unauthenticated
/// ticker reads.
#[derive(Debug, Clone)]
struct NativePriceSource {
    name: &'static str,
    venue: crate::exchanges::traits::ExchangeType,
    default_base: &'static str,
    shape: TickerShape,
}

/// How one venue spells a spot ticker request and its reply. Kept as data
/// rather than five near-identical functions so adding a source is one line.
#[derive(Debug, Clone, Copy)]
enum TickerShape {
    /// `/api/v3/ticker/price?symbol=ETHUSDT` -> `{"price":"..."}`. Binance's
    /// shape, which MEXC serves verbatim.
    BinancePrice,
    /// `{"data":[{"last":"..."}]}`.
    OkxLast,
    /// `{"result":{"list":[{"lastPrice":"..."}]}}`.
    BybitLast,
    /// `{"data":{"price":"..."}}`.
    KuCoinLevel1,
}

impl TickerShape {
    fn path(self, base: &str, quote: &str) -> String {
        match self {
            Self::BinancePrice => format!("/api/v3/ticker/price?symbol={base}{quote}"),
            Self::OkxLast => format!("/api/v5/market/ticker?instId={base}-{quote}"),
            Self::BybitLast => {
                format!("/v5/market/tickers?category=spot&symbol={base}{quote}")
            }
            Self::KuCoinLevel1 => {
                format!("/api/v1/market/orderbook/level1?symbol={base}-{quote}")
            }
        }
    }

    fn parse(self, body: &Value) -> Option<Decimal> {
        let raw = match self {
            Self::BinancePrice => body.get("price")?.as_str()?,
            Self::OkxLast => body.get("data")?.get(0)?.get("last")?.as_str()?,
            Self::BybitLast => body
                .get("result")?
                .get("list")?
                .get(0)?
                .get("lastPrice")?
                .as_str()?,
            Self::KuCoinLevel1 => body.get("data")?.get("price")?.as_str()?,
        };
        raw.parse::<Decimal>().ok()
    }
}

/// Asked in order. Binance leads because it is the deepest book and the bot
/// already races its regional hosts; the rest are there for the days Binance
/// answers 451 to the deployment region, which is a thing that happens to a
/// whole datacentre at once and would otherwise take every chain's gas pricing
/// with it.
const NATIVE_PRICE_SOURCES: &[NativePriceSource] = &[
    NativePriceSource {
        name: "Binance",
        venue: crate::exchanges::traits::ExchangeType::BinanceSpot,
        default_base: "https://api.binance.com",
        shape: TickerShape::BinancePrice,
    },
    NativePriceSource {
        name: "MEXC",
        venue: crate::exchanges::traits::ExchangeType::MEXC,
        default_base: "https://api.mexc.com",
        shape: TickerShape::BinancePrice,
    },
    NativePriceSource {
        name: "OKX",
        venue: crate::exchanges::traits::ExchangeType::OKX,
        default_base: "https://www.okx.com",
        shape: TickerShape::OkxLast,
    },
    NativePriceSource {
        name: "Bybit",
        venue: crate::exchanges::traits::ExchangeType::Bybit,
        default_base: "https://api.bybit.com",
        shape: TickerShape::BybitLast,
    },
    NativePriceSource {
        name: "KuCoin",
        venue: crate::exchanges::traits::ExchangeType::KuCoin,
        default_base: "https://api.kucoin.com",
        shape: TickerShape::KuCoinLevel1,
    },
];

/// Budget for the whole fallback walk on the refresh loop. Generous against a
/// 60 s tick, and short enough that a stalled source cannot delay the venues
/// queued behind it.
const REFRESH_PRICE_BUDGET: Duration = Duration::from_secs(15);

/// Budget for the walk during an operator-initiated check. Larger, because the
/// operator is waiting for a correct answer rather than a quick one - but still
/// bounded, because the plan that calls it has an HTTP deadline of its own and
/// a plan that times out tells the operator nothing at all.
const VERIFY_PRICE_BUDGET: Duration = Duration::from_secs(25);

/// Spot price of a gas token in USD, trying each public source in turn.
///
/// Sequential rather than concurrent: the first source answers virtually
/// always, and firing five venues on every refresh to save a round trip we do
/// not need would be rude to endpoints the trading path depends on too.
async fn fetch_native_price_usd(
    client: &reqwest::Client,
    symbol: &str,
    budget: Duration,
) -> Option<Decimal> {
    let (base, quote) = symbol.split_once('/')?;
    let deadline = std::time::Instant::now() + budget;
    let mut attempted: Vec<String> = Vec::new();

    for source in NATIVE_PRICE_SOURCES {
        if std::time::Instant::now() >= deadline {
            break;
        }
        let host = crate::exchanges::endpoints::resolve_base_url(
            source.venue.clone(),
            source.default_base,
        );
        let url = format!("{host}{}", source.shape.path(base, quote));
        let price = match client.get(&url).send().await {
            Ok(response) if response.status().is_success() => response
                .json::<Value>()
                .await
                .ok()
                .and_then(|body| source.shape.parse(&body)),
            Ok(response) => {
                attempted.push(format!("{}: HTTP {}", source.name, response.status()));
                continue;
            }
            Err(error) => {
                attempted.push(format!("{}: {error}", source.name));
                continue;
            }
        };

        match price {
            // Zero is not a price. A venue that delists the pair can answer
            // 200 with an empty or zeroed ticker, and letting that through
            // would charge every swap on the chain no gas at all - the one
            // wrong answer this module exists to never give.
            Some(price) if price > Decimal::ZERO => {
                if !attempted.is_empty() {
                    debug!(
                        symbol,
                        source = source.name,
                        skipped = %attempted.join("; "),
                        "priced gas token from a fallback source"
                    );
                }
                return Some(price);
            }
            _ => attempted.push(format!("{}: no usable price in reply", source.name)),
        }
    }

    warn!(
        symbol,
        tried = %attempted.join("; "),
        "no public source priced this gas token; the chain's static estimate will be charged"
    );
    None
}

/// One-shot USD price for a gas token, for callers outside the refresh loop.
/// Builds its own client, so prefer [`spawn_gas_refresher`] when pricing
/// repeatedly.
pub async fn native_price_usd(symbol: &str) -> Option<Decimal> {
    fetch_native_price_usd(&build_low_latency_client(), symbol, REFRESH_PRICE_BUDGET).await
}

/// The same lookup for an operator-initiated venue check.
///
/// Worth its own entry point because of what failing costs here. On the trading
/// loop a missed price is re-fetched seconds later, so a tight timeout is free.
/// During verification it is not re-tried: the check falls back to the chain's
/// *static* gas estimate and says so, and that estimate is what the operator
/// then reads as the venue's gas in bps - a number that decides whether the
/// venue looks tradeable at all. Losing it to a slow connect turns a timeout
/// into a wrong-looking venue.
pub async fn native_price_usd_verifying(symbol: &str) -> Option<Decimal> {
    fetch_native_price_usd(
        &crate::exchanges::http_client::build_patient_client(),
        symbol,
        VERIFY_PRICE_BUDGET,
    )
    .await
}

/// Re-price every on-chain venue's gas on a timer.
///
/// Best-effort by design: a venue whose RPC or price lookup fails keeps its
/// previous (or fallback) value rather than dropping to zero, because a venue
/// that appears to pay no gas is the single most dangerous state this system
/// can be in - it makes every gas-losing swap look profitable.
pub fn spawn_gas_refresher(
    costs: Arc<GasCosts>,
    venues: Vec<GasVenue>,
    interval: Duration,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let client = build_low_latency_client();
        let mut ticker = tokio::time::interval(interval);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            ticker.tick().await;

            // One price lookup per distinct gas token, not per venue: six
            // Arbitrum venues all pay in ETH.
            let mut native_prices: HashMap<u64, Option<Decimal>> = HashMap::new();
            for venue in &venues {
                if !native_prices.contains_key(&venue.chain_id) {
                    let price = match crate::dex_catalog::native_price_symbol(venue.chain_id) {
                        Some(symbol) => {
                            fetch_native_price_usd(&client, symbol, REFRESH_PRICE_BUDGET).await
                        }
                        None => None,
                    };
                    native_prices.insert(venue.chain_id, price);
                }
            }

            for venue in &venues {
                let native_price = native_prices.get(&venue.chain_id).copied().flatten();
                let live = match (
                    fetch_gas_price_wei(&client, &venue.rpc_url).await,
                    native_price,
                ) {
                    (Some(gas_price_wei), Some(price)) => {
                        swap_gas_cost_usd(gas_price_wei, venue.gas_limit, price)
                    }
                    _ => None,
                };

                match live {
                    Some(cost) => {
                        debug!(
                            venue = %venue.venue_id,
                            chain_id = venue.chain_id,
                            gas_cost_usd = %cost.round_dp(4),
                            "refreshed live gas cost"
                        );
                        costs.set(venue.venue_id.clone(), cost);
                    }
                    None => {
                        // Keep whatever is already there; only seed the
                        // fallback if this venue has never been priced.
                        if costs.get(&venue.venue_id) <= Decimal::ZERO {
                            warn!(
                                venue = %venue.venue_id,
                                chain_id = venue.chain_id,
                                fallback_usd = %venue.fallback_gas_cost_usd,
                                "live gas unavailable; charging the chain's static estimate"
                            );
                            costs.set(venue.venue_id.clone(), venue.fallback_gas_cost_usd);
                        }
                    }
                }
            }
        }
    })
}

/// Log the gas each on-chain venue will be charged, and what that means in bps
/// against the configured notional.
///
/// Printed at startup because "is this strategy even viable on this chain" is a
/// question best answered before the run, not after a week of no fills. A
/// mainnet venue at a $50 notional is paying 600 bps a swap, and seeing that
/// number once is worth more than any amount of dashboard archaeology.
pub fn log_gas_budget(costs: &GasCosts, trade_notional_usd: Option<Decimal>) {
    let snapshot = costs.snapshot();
    if snapshot.is_empty() {
        return;
    }
    for (venue, cost) in snapshot {
        match trade_notional_usd {
            Some(notional) if notional > Decimal::ZERO => {
                let bps = (cost / notional) * Decimal::from(10_000);
                info!(
                    venue = %venue,
                    gas_cost_usd = %cost.round_dp(4),
                    gas_bps = %bps.round_dp(2),
                    round_trip_gas_bps = %(bps * Decimal::TWO).round_dp(2),
                    "on-chain venue gas budget"
                );
            }
            _ => warn!(
                venue = %venue,
                gas_cost_usd = %cost.round_dp(4),
                "on-chain venue has gas but the profile sets no USD notional - gas cannot be \
                 amortized and will be charged as ZERO. Set a trade notional."
            ),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;
    use serde_json::json;

    /// Print live gas across every catalog chain.
    ///
    /// Ignored by default (needs the public internet). Useful for sanity-
    /// checking the per-chain fallbacks in `dex_catalog`, which should sit
    /// *above* a typical reading:
    ///
    /// ```text
    /// cargo test --lib gas_oracle::tests::live_gas_probe -- --ignored --nocapture
    /// ```
    #[tokio::test]
    #[ignore = "hits live public endpoints"]
    async fn live_gas_probe() {
        for chain_id in [1u64, 42161, 8453, 10, 56, 137] {
            let symbol = crate::dex_catalog::native_price_symbol(chain_id).unwrap();
            let price = native_price_usd(symbol).await;
            let info = crate::dex_catalog::chain(chain_id).unwrap();
            let rpc = crate::dex_catalog::default_rpc_url(chain_id);
            let client = build_low_latency_client();
            let gas_price = fetch_gas_price_wei(&client, rpc).await;
            let cost = match (gas_price, price) {
                (Some(g), Some(p)) => swap_gas_cost_usd(g, 180_000, p),
                _ => None,
            };
            println!(
                "{:<14} {:<9} price={:?} gas_price_wei={:?} swap_cost_usd={:?} fallback={}",
                info.name, symbol, price, gas_price, cost, info.fallback_gas_cost_usd
            );
        }
    }

    /// Each venue spells the same number differently, and a shape that parses
    /// to `None` is indistinguishable at the call site from a venue being down
    /// - it just silently advances to the next source and, if it is the last
    /// one, charges the static estimate. So the shapes get pinned against real
    /// reply bodies rather than trusted.
    #[test]
    fn every_ticker_shape_reads_its_venues_reply() {
        let cases = [
            (
                TickerShape::BinancePrice,
                json!({"symbol": "BNBUSDT", "price": "625.12000000"}),
                dec!(625.12),
            ),
            (
                TickerShape::OkxLast,
                json!({"code": "0", "data": [{"instId": "BNB-USDT", "last": "625.2"}]}),
                dec!(625.2),
            ),
            (
                TickerShape::BybitLast,
                json!({"result": {"list": [{"symbol": "BNBUSDT", "lastPrice": "624.9"}]}}),
                dec!(624.9),
            ),
            (
                TickerShape::KuCoinLevel1,
                json!({"code": "200000", "data": {"price": "625.165"}}),
                dec!(625.165),
            ),
        ];
        for (shape, body, expected) in cases {
            assert_eq!(shape.parse(&body), Some(expected), "{shape:?}");
            // A reply from the wrong venue must not half-parse into a number.
            assert!(shape.parse(&json!({"unrelated": "shape"})).is_none());
        }
    }

    /// The pair is spelled differently too, and a wrong path is a 400 that
    /// looks exactly like the venue being unreachable.
    #[test]
    fn every_ticker_shape_spells_its_venues_pair() {
        assert_eq!(
            TickerShape::BinancePrice.path("ETH", "USDT"),
            "/api/v3/ticker/price?symbol=ETHUSDT"
        );
        assert_eq!(
            TickerShape::OkxLast.path("ETH", "USDT"),
            "/api/v5/market/ticker?instId=ETH-USDT"
        );
        assert_eq!(
            TickerShape::BybitLast.path("ETH", "USDT"),
            "/v5/market/tickers?category=spot&symbol=ETHUSDT"
        );
        assert_eq!(
            TickerShape::KuCoinLevel1.path("ETH", "USDT"),
            "/api/v1/market/orderbook/level1?symbol=ETH-USDT"
        );
    }

    /// Every chain that names a gas-price symbol must be priceable, and the
    /// fallback chain only helps if the sources are genuinely independent -
    /// five hostnames at one operator share one outage and one geo-block.
    #[test]
    fn the_price_fallback_chain_is_deep_and_independent() {
        assert!(
            NATIVE_PRICE_SOURCES.len() >= 3,
            "one or two sources is not a fallback chain"
        );
        let venues: std::collections::HashSet<String> = NATIVE_PRICE_SOURCES
            .iter()
            .map(|source| format!("{:?}", source.venue))
            .collect();
        assert_eq!(
            venues.len(),
            NATIVE_PRICE_SOURCES.len(),
            "a venue is listed twice, so it is one source wearing two names"
        );
    }

    /// Walk the real fallback chain for every gas token.
    ///
    /// Ignored by default (needs the public internet):
    ///
    /// ```text
    /// cargo test --lib gas_oracle::tests::live_native_price_probe -- --ignored --nocapture
    /// ```
    #[tokio::test]
    #[ignore = "hits live public endpoints"]
    async fn live_native_price_probe() {
        let client = build_low_latency_client();
        for chain_id in [1u64, 42161, 8453, 10, 56, 137, 43114] {
            let symbol = crate::dex_catalog::native_price_symbol(chain_id).unwrap();
            let (base, quote) = symbol.split_once('/').unwrap();
            for source in NATIVE_PRICE_SOURCES {
                let url = format!("{}{}", source.default_base, source.shape.path(base, quote));
                let price = match client.get(&url).send().await {
                    Ok(response) if response.status().is_success() => response
                        .json::<Value>()
                        .await
                        .ok()
                        .and_then(|body| source.shape.parse(&body)),
                    Ok(response) => {
                        println!("{symbol:<10} {:<8} HTTP {}", source.name, response.status());
                        continue;
                    }
                    Err(error) => {
                        println!("{symbol:<10} {:<8} {error}", source.name);
                        continue;
                    }
                };
                println!("{symbol:<10} {:<8} {price:?}", source.name);
            }
        }
    }

    #[test]
    fn the_wei_constant_is_actually_ten_to_the_eighteenth() {
        // Hand-split into 32-bit words above, so it gets an explicit guard:
        // a wrong constant would scale every gas figure by a power of ten.
        assert_eq!(WEI_PER_NATIVE, dec!(1_000_000_000_000_000_000));
    }

    #[test]
    fn prices_a_mainnet_swap_at_a_plausible_number() {
        // 20 gwei x 180k gas x $2,500/ETH = $9.
        let cost = swap_gas_cost_usd(20_000_000_000, 180_000, dec!(2500)).unwrap();
        assert_eq!(cost, dec!(9));
    }

    #[test]
    fn prices_an_l2_swap_in_fractions_of_a_cent() {
        // Arbitrum: 0.01 gwei x 180k gas x $2,500/ETH = $0.0045.
        let cost = swap_gas_cost_usd(10_000_000, 180_000, dec!(2500)).unwrap();
        assert_eq!(cost, dec!(0.0045));
    }

    #[test]
    fn refuses_to_price_without_a_native_quote() {
        // Zero would read as "this swap is free", which is the one answer that
        // must never come out of this function.
        assert!(swap_gas_cost_usd(20_000_000_000, 180_000, Decimal::ZERO).is_none());
        assert!(swap_gas_cost_usd(20_000_000_000, 180_000, dec!(-1)).is_none());
    }

    #[test]
    fn a_zero_gas_price_chain_is_free_but_representable() {
        // Some chains genuinely quote zero; that is a real answer, not a
        // failure, and is distinct from "we could not find out".
        assert_eq!(
            swap_gas_cost_usd(0, 180_000, dec!(2500)),
            Some(Decimal::ZERO)
        );
    }

    #[test]
    fn unknown_venues_have_no_gas() {
        let costs = GasCosts::new(HashMap::new());
        assert_eq!(costs.get(&ExchangeId::new("binance")), Decimal::ZERO);
        assert!(costs.is_empty());
    }

    #[test]
    fn live_updates_replace_the_seeded_estimate() {
        let mut initial = HashMap::new();
        initial.insert(ExchangeId::new("univ3"), dec!(3.00));
        let costs = GasCosts::new(initial);
        assert_eq!(costs.get(&ExchangeId::new("univ3")), dec!(3.00));

        costs.set(ExchangeId::new("univ3"), dec!(0.42));
        assert_eq!(costs.get(&ExchangeId::new("univ3")), dec!(0.42));
        assert!(!costs.is_empty());
    }
}
