//! DEX vs CEX arbitrage screener: the same token priced on-chain (through a
//! DEX aggregator, across every pool on the chain) and on centralized spot
//! venues.
//!
//! # Prices are quotes for a real size
//!
//! Every DEX price here is the output of an aggregator quote for the
//! configured trade size - KyberSwap on the EVM chains, Jupiter on Solana - so
//! slippage and pool depth are already in it, and the EVM quotes carry the
//! aggregator's own gas estimate in USD. A pool's spot price is never used; a
//! thin pool's spot price is exactly the number that misleads.
//!
//! # Tokens
//!
//! The EVM universe is the curated catalog in [`crate::dex_catalog`]: fixed
//! addresses, so a scam token sharing a ticker can never be quoted. Solana uses
//! a short fixed list of mints checked against Jupiter's verified registry.
//!
//! # What is assumed
//!
//! Both directions assume inventory already sits on both sides (stablecoins on
//! the chain, the token or USDT on the exchange). Rebalancing - a withdrawal
//! or deposit, with its fee and its wait - is not charged, and whether the
//! exchange supports the chain for deposits is not checked. That is the
//! standard shape of this trade, and also its main cost in practice.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use chrono::{DateTime, Utc};
use reqwest::Client;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::sync::{RwLock, Semaphore};
use tokio::task::JoinSet;
use tokio::time::MissedTickBehavior;
use tracing::{info, warn};

use crate::exchanges::http_client::{apply_egress_policy, json_decimal, json_or_status};
use crate::market_universe::{MarketReader, SPOT_VENUES, SpotQuote, spot_taker_bps};

type FetchResult<T> = Result<T, Box<dyn std::error::Error + Send + Sync>>;

#[derive(Debug, Clone)]
pub struct DexCexConfig {
    pub enabled: bool,
    pub interval: Duration,
    pub notional_usd: Decimal,
    pub min_cex_volume_usd: Decimal,
    /// DEX and CEX disagreeing by more than this is a different token or a
    /// broken route, not an opportunity.
    pub max_price_mismatch_bps: Decimal,
    pub min_net_bps: Decimal,
    /// Solana does not report a fee in the quote; this flat figure stands in.
    pub solana_fee_usd: Decimal,
    pub kyber_client_id: String,
    pub max_results: usize,
}

impl Default for DexCexConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            interval: Duration::from_secs(300),
            notional_usd: dec!(1000),
            min_cex_volume_usd: dec!(100000),
            max_price_mismatch_bps: dec!(2000),
            min_net_bps: dec!(20),
            solana_fee_usd: dec!(0.01),
            kyber_client_id: "epochalquant".to_string(),
            max_results: 30,
        }
    }
}

impl DexCexConfig {
    pub fn from_env() -> Self {
        let base = Self::default();
        let env_dec = |k: &str, f: Decimal| {
            std::env::var(k)
                .ok()
                .and_then(|v| v.trim().parse().ok())
                .unwrap_or(f)
        };
        Self {
            enabled: std::env::var("DEX_CEX_SCREENER_ENABLED")
                .ok()
                .map(|v| {
                    !matches!(
                        v.trim().to_ascii_lowercase().as_str(),
                        "0" | "false" | "no" | "off"
                    )
                })
                .unwrap_or(base.enabled),
            interval: Duration::from_secs(
                std::env::var("DEX_CEX_SCREENER_INTERVAL_SECS")
                    .ok()
                    .and_then(|v| v.trim().parse().ok())
                    .unwrap_or(base.interval.as_secs())
                    .clamp(60, 3600),
            ),
            notional_usd: env_dec("DEX_CEX_NOTIONAL_USD", base.notional_usd)
                .clamp(dec!(50), dec!(100000)),
            min_net_bps: env_dec("DEX_CEX_MIN_NET_BPS", base.min_net_bps),
            kyber_client_id: std::env::var("KYBERSWAP_CLIENT_ID").unwrap_or(base.kyber_client_id),
            ..base
        }
    }
}

fn bps(numerator: Decimal, denominator: Decimal) -> Decimal {
    if denominator <= Decimal::ZERO {
        Decimal::ZERO
    } else {
        numerator / denominator * dec!(10000)
    }
}

// ---------------------------------------------------------------------------
// Universe.
// ---------------------------------------------------------------------------

/// One token on one chain, with the stablecoin it is quoted against there.
#[derive(Debug, Clone)]
pub struct DexToken {
    pub chain: &'static str,
    pub chain_id: u64,
    pub symbol: String,
    /// The CEX ticker this token is the same asset as (`WETH` -> `ETH`).
    pub cex_base: String,
    pub address: String,
    pub decimals: u32,
    pub stable_symbol: String,
    pub stable_address: String,
    pub stable_decimals: u32,
}

/// KyberSwap's path segment for each catalog chain.
fn kyber_chain(chain_id: u64) -> Option<&'static str> {
    Some(match chain_id {
        1 => "ethereum",
        42161 => "arbitrum",
        8453 => "base",
        10 => "optimism",
        56 => "bsc",
        137 => "polygon",
        43114 => "avalanche",
        _ => return None,
    })
}

const STABLES: &[&str] = &[
    "USDC", "USDC.E", "USDT", "DAI", "FRAX", "CRVUSD", "GHO", "USDE", "FDUSD",
];

/// Wrapped and bridged tickers to the asset a CEX lists. `None` for tokens no
/// CEX lists as the same asset (liquid staking tokens price off their own
/// exchange rate, not the underlying).
fn cex_base_for(symbol: &str) -> Option<String> {
    let upper = symbol.trim_start_matches('$').to_ascii_uppercase();
    Some(match upper.as_str() {
        "WETH" | "WETH.E" => "ETH".into(),
        "WBTC" | "CBBTC" | "BTC.B" => "BTC".into(),
        "WBNB" => "BNB".into(),
        "WPOL" => "POL".into(),
        "WAVAX" => "AVAX".into(),
        "SAVAX" => return None,
        other => other.to_string(),
    })
}

/// Solana mints, each checked against Jupiter's verified token registry.
const SOLANA_TOKENS: &[(&str, &str, u32)] = &[
    ("SOL", "So11111111111111111111111111111111111111112", 9),
    ("JUP", "JUPyiwrYJFskUPiHa7hkeR8VUtAeFoSYbKedZNsDvCN", 6),
    ("BONK", "DezXAZ8z7PnrnRJjz3wXBoRgixCa6xjnB7YaB1pPB263", 5),
    ("WIF", "EKpQGSJtjMFqKZ9KQanSqYXRcF8fBopzLHYxdM65zcjm", 6),
    ("JTO", "jtojtomepa8beP8AuQc6eXt5FriJwfFMwQx2v2f9mCL", 9),
    ("PYTH", "HZ1JovNiVvGrGNiiYvEozEVgZ58xaU3RKwX8eACQBCt3", 6),
    ("RAY", "4k3Dyjzvzp8eMZWUXbBCjEvwSkkk59S5iCNLY3QrkX6R", 6),
    ("ORCA", "orcaEKTdK7LKz57vaAYr9QeNsVEPfiu6QeMU1kektZE", 6),
];
const SOLANA_USDC: &str = "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v";

pub fn universe() -> Vec<DexToken> {
    let mut out = Vec::new();
    for token in crate::dex_catalog::TOKENS {
        let Some(chain) = kyber_chain(token.chain_id) else {
            continue;
        };
        if STABLES.contains(&token.symbol.to_ascii_uppercase().as_str()) {
            continue;
        }
        let Some(cex_base) = cex_base_for(token.symbol) else {
            continue;
        };
        // Native USDC first; the bridged `USDC.e` pools are the thin ones.
        let Some(stable) = ["USDC", "USDT"]
            .iter()
            .find_map(|s| crate::dex_catalog::token(token.chain_id, s))
        else {
            continue;
        };
        out.push(DexToken {
            chain,
            chain_id: token.chain_id,
            symbol: token.symbol.to_string(),
            cex_base,
            address: token.address.to_string(),
            decimals: token.decimals as u32,
            stable_symbol: stable.symbol.to_string(),
            stable_address: stable.address.to_string(),
            stable_decimals: stable.decimals as u32,
        });
    }
    for (symbol, mint, decimals) in SOLANA_TOKENS {
        out.push(DexToken {
            chain: "solana",
            chain_id: 0,
            symbol: symbol.to_string(),
            cex_base: symbol.to_string(),
            address: mint.to_string(),
            decimals: *decimals,
            stable_symbol: "USDC".into(),
            stable_address: SOLANA_USDC.into(),
            stable_decimals: 6,
        });
    }
    out
}

// ---------------------------------------------------------------------------
// Aggregator quotes.
// ---------------------------------------------------------------------------

/// One aggregator answer: raw output units, gas in USD, and the venues used.
#[derive(Debug, Clone, PartialEq)]
pub struct SwapQuote {
    pub amount_out_raw: Decimal,
    pub gas_usd: Option<Decimal>,
    pub dexes: Vec<String>,
}

pub fn parse_kyber(payload: &Value) -> FetchResult<SwapQuote> {
    let code = payload.get("code").and_then(Value::as_i64).unwrap_or(-1);
    if code != 0 {
        return Err(format!("kyberswap returned code {code}: {}", payload["message"]).into());
    }
    let summary = payload
        .pointer("/data/routeSummary")
        .ok_or("kyberswap response has no routeSummary")?;
    let mut dexes: Vec<String> = summary
        .get("route")
        .and_then(Value::as_array)
        .map(|paths| {
            paths
                .iter()
                .flat_map(|p| p.as_array().cloned().unwrap_or_default())
                .filter_map(|hop| {
                    hop.get("exchange")
                        .and_then(Value::as_str)
                        .map(String::from)
                })
                .collect()
        })
        .unwrap_or_default();
    dexes.sort();
    dexes.dedup();
    Ok(SwapQuote {
        amount_out_raw: summary
            .get("amountOut")
            .and_then(json_decimal)
            .ok_or("kyberswap quote has no amountOut")?,
        gas_usd: summary.get("gasUsd").and_then(json_decimal),
        dexes,
    })
}

pub fn parse_jupiter(payload: &Value) -> FetchResult<SwapQuote> {
    if let Some(error) = payload.get("error") {
        return Err(format!("jupiter returned an error: {error}").into());
    }
    let mut dexes: Vec<String> = payload
        .get("routePlan")
        .and_then(Value::as_array)
        .map(|plan| {
            plan.iter()
                .filter_map(|step| step.pointer("/swapInfo/label").and_then(Value::as_str))
                .map(String::from)
                .collect()
        })
        .unwrap_or_default();
    dexes.sort();
    dexes.dedup();
    Ok(SwapQuote {
        amount_out_raw: payload
            .get("outAmount")
            .and_then(json_decimal)
            .ok_or("jupiter quote has no outAmount")?,
        gas_usd: None,
        dexes,
    })
}

fn scale(decimals: u32) -> Decimal {
    Decimal::from_i128_with_scale(10i128.pow(decimals.min(28)), 0)
}

// ---------------------------------------------------------------------------
// Scoring.
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Direction {
    /// Buy on the exchange, sell on-chain.
    CexToDex,
    /// Buy on-chain, sell on the exchange.
    DexToCex,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DexCexRoute {
    pub rank: usize,
    pub direction: Direction,
    pub token: String,
    pub chain: String,
    pub cex_venue: String,
    pub cex_symbol: String,
    pub cex_price: Decimal,
    pub dex_price: Decimal,
    pub notional_usd: Decimal,
    pub gas_usd: Decimal,
    pub cex_fee_bps: Decimal,
    pub gross_bps: Decimal,
    pub net_bps: Decimal,
    pub net_usd: Decimal,
    pub dexes: Vec<String>,
    pub flags: Vec<String>,
    pub reject_reason: Option<String>,
}

/// Best executable CEX ask and bid for one base asset across venues.
#[derive(Debug, Clone)]
struct CexBest {
    ask: SpotQuote,
    bid: SpotQuote,
    mid: Decimal,
}

fn cex_book(spots: &[SpotQuote], min_volume: Decimal) -> HashMap<String, CexBest> {
    let mut by_base: HashMap<String, Vec<&SpotQuote>> = HashMap::new();
    for q in spots.iter().filter(|q| q.volume_24h_usd >= min_volume) {
        by_base.entry(q.base.clone()).or_default().push(q);
    }
    by_base
        .into_iter()
        .filter_map(|(base, quotes)| {
            let mut mids: Vec<Decimal> = quotes
                .iter()
                .map(|q| (q.bid + q.ask) / Decimal::TWO)
                .collect();
            mids.sort();
            let median = mids[mids.len() / 2];
            // A venue far from the others is listing a different asset.
            let agreeing: Vec<&SpotQuote> = quotes
                .into_iter()
                .filter(|q| {
                    bps(((q.bid + q.ask) / Decimal::TWO - median).abs(), median) <= dec!(500)
                })
                .collect();
            let ask = agreeing.iter().min_by_key(|q| q.ask)?;
            let bid = agreeing.iter().max_by_key(|q| q.bid)?;
            Some((
                base,
                CexBest {
                    ask: (*ask).clone(),
                    bid: (*bid).clone(),
                    mid: median,
                },
            ))
        })
        .collect()
}

/// Score both directions for one token given its two aggregator quotes.
fn score_token(
    token: &DexToken,
    cex: &CexBest,
    buy: Option<&SwapQuote>,
    sell: Option<&SwapQuote>,
    token_qty_sold: Decimal,
    config: &DexCexConfig,
) -> Vec<DexCexRoute> {
    let notional = config.notional_usd;
    let gas_of = |q: &SwapQuote| {
        q.gas_usd.unwrap_or(if token.chain == "solana" {
            config.solana_fee_usd
        } else {
            Decimal::ZERO
        })
    };
    let mut out = Vec::new();
    let finish = |mut route: DexCexRoute, dex_mid_check: Decimal| {
        if bps((dex_mid_check - cex.mid).abs(), cex.mid) > config.max_price_mismatch_bps {
            route.reject_reason = Some(format!(
                "DEX and CEX prices disagree by {} bps (different asset or broken route)",
                bps((dex_mid_check - cex.mid).abs(), cex.mid).round_dp(0)
            ));
        } else if route.net_bps < config.min_net_bps {
            route.reject_reason = Some(format!("net below threshold ({} bps)", route.net_bps));
        }
        route
    };

    // Buy on the exchange at its best ask, sell the same quantity on-chain.
    if let Some(sell) = sell {
        let fee = spot_taker_bps(&cex.ask.venue);
        let proceeds = sell.amount_out_raw / scale(token.stable_decimals);
        let gas = gas_of(sell);
        let cost = token_qty_sold * cex.ask.ask * (Decimal::ONE + fee / dec!(10000));
        let dex_price = if token_qty_sold > Decimal::ZERO {
            proceeds / token_qty_sold
        } else {
            Decimal::ZERO
        };
        let net_usd = proceeds - gas - cost;
        out.push(finish(
            DexCexRoute {
                rank: 0,
                direction: Direction::CexToDex,
                token: token.symbol.clone(),
                chain: token.chain.to_string(),
                cex_venue: cex.ask.venue.clone(),
                cex_symbol: cex.ask.symbol.clone(),
                cex_price: cex.ask.ask,
                dex_price: dex_price.round_dp(8),
                notional_usd: cost.round_dp(2),
                gas_usd: gas.round_dp(4),
                cex_fee_bps: fee,
                gross_bps: bps(dex_price - cex.ask.ask, cex.ask.ask).round_dp(1),
                net_bps: bps(net_usd, cost).round_dp(1),
                net_usd: net_usd.round_dp(2),
                dexes: sell.dexes.clone(),
                flags: Vec::new(),
                reject_reason: None,
            },
            dex_price,
        ));
    }

    // Buy on-chain with the notional, sell what arrives at the best bid.
    if let Some(buy) = buy {
        let fee = spot_taker_bps(&cex.bid.venue);
        let qty = buy.amount_out_raw / scale(token.decimals);
        let gas = gas_of(buy);
        let proceeds = qty * cex.bid.bid * (Decimal::ONE - fee / dec!(10000));
        let dex_price = if qty > Decimal::ZERO {
            notional / qty
        } else {
            Decimal::ZERO
        };
        let cost = notional + gas;
        let net_usd = proceeds - cost;
        out.push(finish(
            DexCexRoute {
                rank: 0,
                direction: Direction::DexToCex,
                token: token.symbol.clone(),
                chain: token.chain.to_string(),
                cex_venue: cex.bid.venue.clone(),
                cex_symbol: cex.bid.symbol.clone(),
                cex_price: cex.bid.bid,
                dex_price: dex_price.round_dp(8),
                notional_usd: notional,
                gas_usd: gas.round_dp(4),
                cex_fee_bps: fee,
                gross_bps: bps(cex.bid.bid - dex_price, dex_price).round_dp(1),
                net_bps: bps(net_usd, cost).round_dp(1),
                net_usd: net_usd.round_dp(2),
                dexes: buy.dexes.clone(),
                flags: Vec::new(),
                reject_reason: None,
            },
            dex_price,
        ));
    }
    out
}

// ---------------------------------------------------------------------------
// Snapshot and worker.
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ChainStatus {
    pub chain: String,
    pub tokens: usize,
    pub quoted: usize,
    pub failures: usize,
    pub last_error: Option<String>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct DexCexSnapshot {
    pub screened_at: Option<DateTime<Utc>>,
    pub status: String,
    pub notional_usd: Decimal,
    pub tokens_quoted: usize,
    pub chains: Vec<ChainStatus>,
    pub routes: Vec<DexCexRoute>,
    pub closest: Vec<DexCexRoute>,
    pub methodology: String,
}

pub fn methodology(config: &DexCexConfig) -> String {
    format!(
        "Each token is quoted on-chain through a DEX aggregator for ${} in both directions \
         (KyberSwap on Ethereum, Arbitrum, Base, Optimism, BNB Chain, Polygon and Avalanche; \
         Jupiter on Solana), so pool depth and slippage are in the price and EVM gas is the \
         aggregator's own USD estimate (Solana is charged a flat ${}). The exchange side is the \
         best ask or bid across the spot venues with at least ${} of daily volume, plus that \
         venue's base-tier taker fee. Both directions assume inventory already sits on both \
         sides; withdrawal and deposit fees, bridge time, and whether the exchange supports the \
         chain are not charged. The DEX side is quoted in USDC and the exchange side in USDT.",
        config.notional_usd.normalize(),
        config.solana_fee_usd.normalize(),
        config.min_cex_volume_usd.normalize(),
    )
}

#[derive(Clone)]
pub struct DexCexScreener {
    inner: Arc<Inner>,
}

/// Spaces requests to one aggregator. Their free tiers rate-limit by caller,
/// and a five-minute cycle has no reason to burst.
struct Pacer {
    gap: Duration,
    next: tokio::sync::Mutex<Instant>,
}

impl Pacer {
    fn new(gap: Duration) -> Self {
        Self {
            gap,
            next: tokio::sync::Mutex::new(Instant::now()),
        }
    }

    async fn wait(&self) {
        let slot = {
            let mut next = self.next.lock().await;
            let slot = (*next).max(Instant::now());
            *next = slot + self.gap;
            slot
        };
        tokio::time::sleep_until(slot.into()).await;
    }
}

/// Backoffs before each retry after an HTTP 429.
const RATE_LIMIT_BACKOFF: &[Duration] = &[Duration::from_secs(2), Duration::from_secs(5)];

struct Inner {
    config: DexCexConfig,
    client: Client,
    kyber_pacer: Pacer,
    jupiter_pacer: Pacer,
    reader: MarketReader,
    latest: RwLock<DexCexSnapshot>,
}

impl DexCexScreener {
    pub fn from_env() -> Self {
        Self {
            inner: Arc::new(Inner {
                config: DexCexConfig::from_env(),
                client: apply_egress_policy(
                    Client::builder()
                        .timeout(Duration::from_secs(15))
                        .connect_timeout(Duration::from_secs(5))
                        .user_agent("Mozilla/5.0 (compatible; EpochalQuant screener)"),
                    None,
                )
                .build()
                .unwrap_or_default(),
                reader: MarketReader::new(),
                kyber_pacer: Pacer::new(Duration::from_millis(500)),
                jupiter_pacer: Pacer::new(Duration::from_millis(350)),
                latest: RwLock::new(DexCexSnapshot {
                    status: "warming_up".into(),
                    ..Default::default()
                }),
            }),
        }
    }

    pub async fn latest(&self) -> DexCexSnapshot {
        self.inner.latest.read().await.clone()
    }

    pub async fn screen_once(&self) -> DexCexSnapshot {
        let snapshot = self.run_cycle().await;
        *self.inner.latest.write().await = snapshot.clone();
        snapshot
    }

    pub fn spawn(&self) {
        if !self.inner.config.enabled {
            info!("dex-cex screener disabled (DEX_CEX_SCREENER_ENABLED)");
            return;
        }
        let worker = self.clone();
        tokio::spawn(async move {
            let mut ticker = tokio::time::interval(worker.inner.config.interval);
            ticker.set_missed_tick_behavior(MissedTickBehavior::Skip);
            loop {
                ticker.tick().await;
                let snapshot = worker.run_cycle().await;
                crate::telemetry::record_scanner_run("dex_cex");
                *worker.inner.latest.write().await = snapshot;
            }
        });
    }

    async fn quote(
        &self,
        token: &DexToken,
        sell_token: bool,
        amount_raw: Decimal,
    ) -> FetchResult<SwapQuote> {
        let (token_in, token_out) = if sell_token {
            (&token.address, &token.stable_address)
        } else {
            (&token.stable_address, &token.address)
        };
        let amount = amount_raw.trunc().normalize();
        let solana = token.chain == "solana";
        let (url, pacer) = if solana {
            (
                format!(
                    "https://lite-api.jup.ag/swap/v1/quote?inputMint={token_in}&outputMint={token_out}&amount={amount}&slippageBps=50"
                ),
                &self.inner.jupiter_pacer,
            )
        } else {
            (
                format!(
                    "https://aggregator-api.kyberswap.com/{}/api/v1/routes?tokenIn={token_in}&tokenOut={token_out}&amountIn={amount}&gasInclude=true",
                    token.chain
                ),
                &self.inner.kyber_pacer,
            )
        };
        let mut backoff = RATE_LIMIT_BACKOFF.iter();
        loop {
            pacer.wait().await;
            let response = self
                .inner
                .client
                .get(&url)
                .header("x-client-id", &self.inner.config.kyber_client_id)
                .send()
                .await?;
            if response.status() == reqwest::StatusCode::TOO_MANY_REQUESTS
                && let Some(pause) = backoff.next()
            {
                tokio::time::sleep(*pause).await;
                continue;
            }
            let payload = json_or_status(response).await?;
            return if solana {
                parse_jupiter(&payload)
            } else {
                parse_kyber(&payload)
            };
        }
    }

    async fn run_cycle(&self) -> DexCexSnapshot {
        let started = Instant::now();
        let config = &self.inner.config;

        // Exchange side first: the token quantity sold on-chain is sized from
        // the exchange mid.
        let mut spot_tasks = JoinSet::new();
        for venue in SPOT_VENUES {
            let this = self.clone();
            spot_tasks.spawn(async move {
                this.inner
                    .reader
                    .spots(venue)
                    .await
                    .map_err(|e| e.to_string())
            });
        }
        let mut spots = Vec::new();
        while let Some(joined) = spot_tasks.join_next().await {
            if let Ok(Ok(quotes)) = joined {
                spots.extend(quotes);
            }
        }
        let cex = Arc::new(cex_book(&spots, config.min_cex_volume_usd));

        let tokens: Vec<DexToken> = universe()
            .into_iter()
            .filter(|t| cex.contains_key(&t.cex_base))
            .collect();
        // Aggregators rate-limit by caller; a few in flight is plenty for a
        // five-minute cycle.
        let permits = Arc::new(Semaphore::new(3));
        let mut tasks = JoinSet::new();
        for token in tokens {
            let this = self.clone();
            let cex = Arc::clone(&cex);
            let permits = Arc::clone(&permits);
            tasks.spawn(async move {
                let _permit = permits.acquire_owned().await;
                let best = cex.get(&token.cex_base).cloned();
                let Some(best) = best else {
                    return (token, Vec::new(), None);
                };
                let config = &this.inner.config;
                let qty = (config.notional_usd / best.mid).round_dp(token.decimals.min(12));
                let buy_raw = config.notional_usd * scale(token.stable_decimals);
                let sell_raw = qty * scale(token.decimals);
                let (buy, sell) = tokio::join!(
                    this.quote(&token, false, buy_raw),
                    this.quote(&token, true, sell_raw)
                );
                let error = [&buy, &sell]
                    .iter()
                    .find_map(|r| r.as_ref().err().map(|e| e.to_string()));
                let routes = score_token(
                    &token,
                    &best,
                    buy.as_ref().ok(),
                    sell.as_ref().ok(),
                    qty,
                    config,
                );
                (token, routes, error)
            });
        }

        let mut chains: HashMap<String, ChainStatus> = HashMap::new();
        let mut all = Vec::new();
        let mut quoted = 0usize;
        while let Some(joined) = tasks.join_next().await {
            let Ok((token, routes, error)) = joined else {
                continue;
            };
            let status = chains
                .entry(token.chain.to_string())
                .or_insert_with(|| ChainStatus {
                    chain: token.chain.to_string(),
                    tokens: 0,
                    quoted: 0,
                    failures: 0,
                    last_error: None,
                });
            status.tokens += 1;
            if !routes.is_empty() {
                status.quoted += 1;
                quoted += 1;
            }
            if let Some(error) = error {
                status.failures += 1;
                status.last_error = Some(error);
            }
            all.extend(routes);
        }
        all.sort_by_key(|r| std::cmp::Reverse(r.net_bps));
        let (mut routes, mut closest): (Vec<_>, Vec<_>) =
            all.into_iter().partition(|r| r.reject_reason.is_none());
        routes.truncate(config.max_results);
        // Mismatches are not "close"; they are a different asset.
        closest.retain(|r| {
            !r.reject_reason
                .as_deref()
                .unwrap_or("")
                .starts_with("DEX and CEX")
        });
        closest.truncate(config.max_results);
        for list in [&mut routes, &mut closest] {
            for (i, r) in list.iter_mut().enumerate() {
                r.rank = i + 1;
            }
        }
        let mut chains: Vec<ChainStatus> = chains.into_values().collect();
        chains.sort_by(|a, b| a.chain.cmp(&b.chain));
        let failures: usize = chains.iter().map(|c| c.failures).sum();
        if failures > 0 {
            warn!(failures, "dex-cex screen had quote failures");
        }
        info!(
            quoted,
            qualified = routes.len(),
            elapsed_ms = started.elapsed().as_millis() as u64,
            "dex-cex screen complete"
        );
        DexCexSnapshot {
            screened_at: Some(Utc::now()),
            status: if quoted == 0 {
                "unavailable".into()
            } else if failures > 0 {
                "partial".into()
            } else {
                "ok".into()
            },
            notional_usd: config.notional_usd,
            tokens_quoted: quoted,
            chains,
            routes,
            closest,
            methodology: methodology(config),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn token() -> DexToken {
        DexToken {
            chain: "arbitrum",
            chain_id: 42161,
            symbol: "WETH".into(),
            cex_base: "ETH".into(),
            address: "0xweth".into(),
            decimals: 18,
            stable_symbol: "USDC".into(),
            stable_address: "0xusdc".into(),
            stable_decimals: 6,
        }
    }

    fn cex(bid: Decimal, ask: Decimal) -> CexBest {
        let q = |venue: &str| SpotQuote {
            venue: venue.into(),
            symbol: "ETHUSDT".into(),
            base: "ETH".into(),
            bid,
            ask,
            volume_24h_usd: dec!(1000000000),
        };
        CexBest {
            ask: q("okx"),
            bid: q("binance"),
            mid: (bid + ask) / Decimal::TWO,
        }
    }

    #[test]
    fn universe_maps_wrapped_tokens_and_skips_stables() {
        let all = universe();
        assert!(
            all.iter()
                .any(|t| t.symbol == "WETH" && t.cex_base == "ETH" && t.chain == "arbitrum")
        );
        assert!(
            all.iter()
                .any(|t| t.symbol == "cbBTC" && t.cex_base == "BTC")
        );
        assert!(!all.iter().any(|t| t.symbol == "USDC" || t.symbol == "DAI"));
        assert!(!all.iter().any(|t| t.symbol == "sAVAX"));
        assert!(
            all.iter()
                .any(|t| t.chain == "solana" && t.symbol == "BONK" && t.decimals == 5)
        );
        // Native USDC, not the bridged one.
        let arb = all.iter().find(|t| t.chain == "arbitrum").unwrap();
        assert_eq!(arb.stable_symbol, "USDC");
    }

    #[test]
    fn dex_to_cex_charges_gas_and_fee() {
        // $1000 of USDC buys 0.5 ETH on-chain ($2000 each); the exchange bids
        // $2030. Gross 1.5%; minus 10 bps fee and $1 gas.
        let buy = SwapQuote {
            amount_out_raw: dec!(500000000000000000),
            gas_usd: Some(dec!(1)),
            dexes: vec!["uniswap-v3".into()],
        };
        let routes = score_token(
            &token(),
            &cex(dec!(2030), dec!(2031)),
            Some(&buy),
            None,
            dec!(0.5),
            &DexCexConfig::default(),
        );
        let r = &routes[0];
        assert_eq!(r.direction, Direction::DexToCex);
        assert_eq!(r.dex_price, dec!(2000));
        assert_eq!(r.gross_bps, dec!(150.0));
        // 0.5 * 2030 * 0.999 = 1013.985; cost 1001 -> net 12.985, which
        // banker's rounding takes to the even cent.
        assert_eq!(r.net_usd, dec!(12.98));
        assert!(r.reject_reason.is_none());
    }

    #[test]
    fn cex_to_dex_sizes_from_the_exchange_ask() {
        // Sell 0.5 ETH on-chain for $1010 after buying at $2000 on the
        // exchange with a 10 bps fee: cost 1001, net 1010 - 0.5 - 1001.
        let sell = SwapQuote {
            amount_out_raw: dec!(1010000000),
            gas_usd: Some(dec!(0.5)),
            dexes: vec![],
        };
        let routes = score_token(
            &token(),
            &cex(dec!(1999), dec!(2000)),
            None,
            Some(&sell),
            dec!(0.5),
            &DexCexConfig::default(),
        );
        let r = &routes[0];
        assert_eq!(r.direction, Direction::CexToDex);
        assert_eq!(r.net_usd, dec!(8.50));
        assert_eq!(r.dex_price, dec!(2020));
    }

    #[test]
    fn a_wildly_different_dex_price_is_a_different_asset() {
        let buy = SwapQuote {
            amount_out_raw: dec!(5000000000000000000),
            gas_usd: Some(dec!(0.1)),
            dexes: vec![],
        };
        let routes = score_token(
            &token(),
            &cex(dec!(2030), dec!(2031)),
            Some(&buy),
            None,
            dec!(0.5),
            &DexCexConfig::default(),
        );
        assert!(
            routes[0]
                .reject_reason
                .as_deref()
                .unwrap()
                .starts_with("DEX and CEX prices disagree")
        );
    }

    #[test]
    fn cex_book_drops_a_venue_listing_another_asset() {
        let q = |venue: &str, px: Decimal| SpotQuote {
            venue: venue.into(),
            symbol: "XUSDT".into(),
            base: "X".into(),
            bid: px,
            ask: px + dec!(0.01),
            volume_24h_usd: dec!(1000000),
        };
        let book = cex_book(
            &[
                q("okx", dec!(10)),
                q("binance", dec!(10.01)),
                q("mexc", dec!(0.2)),
            ],
            dec!(1000),
        );
        assert_eq!(book["X"].ask.venue, "okx");
        assert_eq!(book["X"].bid.venue, "binance");
    }

    #[test]
    fn parses_aggregator_responses() {
        let kyber = json!({"code": 0, "data": {"routeSummary": {"amountOut": "372561809766170532",
            "gasUsd": "0.0303", "route": [[{"exchange": "uniswap-v3"}, {"exchange": "camelot"}], [{"exchange": "uniswap-v3"}]]}}});
        let q = parse_kyber(&kyber).unwrap();
        assert_eq!(q.amount_out_raw, dec!(372561809766170532));
        assert_eq!(q.gas_usd, Some(dec!(0.0303)));
        assert_eq!(q.dexes, vec!["camelot", "uniswap-v3"]);
        assert!(parse_kyber(&json!({"code": 4008, "message": "route not found"})).is_err());

        let jup =
            json!({"outAmount": "8472733174", "routePlan": [{"swapInfo": {"label": "Quantum"}}]});
        let q = parse_jupiter(&jup).unwrap();
        assert_eq!(q.gas_usd, None);
        assert_eq!(q.dexes, vec!["Quantum"]);
    }
}
