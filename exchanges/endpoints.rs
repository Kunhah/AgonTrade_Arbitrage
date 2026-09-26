//! Endpoint registry, per-host racing, and auto-adoption of the fastest
//! reachable endpoint per venue/chain.
//!
//! Two problems this solves:
//!   1. A venue may expose several regionally/CDN-distinct hostnames that all
//!      serve the same API (Binance `api`/`api-gcp`/`api1..4`, OKX
//!      `www`/`aws`, Bybit `api`/`bytick`). Which one is closest depends on
//!      where *this* host is deployed, so we can't hardcode a winner - we race
//!      them at runtime and adopt the fastest.
//!   2. On-chain latency should be measured against a *pool* of public RPCs per
//!      chain (plus whatever the user configured), and the bot should read
//!      through the fastest reachable one.
//!
//! Adoption is conservative and sticky: the venue's canonical endpoint (index
//! 0) is only replaced when an alternate is *clearly* faster and fully
//! reachable, so a marginally-quicker-but-flaky host never displaces a solid
//! default. Adoption is gated by `ARB_RACE_ENDPOINTS` (default on); when off,
//! probing still runs for the dashboard but `resolve_*` always returns the
//! caller's default.
//!
//! The winners live in process-global maps that adapters read at construction
//! time via [`resolve_base_url`]/[`resolve_rpc_url`]. Re-racing updates the maps
//! for *future* adapter construction; it never hot-swaps a live adapter's URL.

use std::collections::HashMap;
use std::sync::OnceLock;
use std::time::{Duration, Instant};

use parking_lot::RwLock;
use serde_json::Value;

use crate::exchanges::traits::ExchangeType;

/// How to read epoch-milliseconds out of a venue time-endpoint body, for the
/// clock-skew estimate. `None` means the probe path carries no timestamp - RTT
/// is still measured.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ServerTime {
    None,
    /// `{"serverTime": <ms>}` - Binance spot/futures and MEXC.
    BinanceMs,
    /// `{"data":[{"ts":"<ms>"}]}` - OKX.
    OkxMs,
    /// `{"result":{"unixtime": <sec>}}` - Kraken.
    KrakenSec,
    /// `{"result":{"timeNano":"<ns>"}}` - Bybit.
    BybitNano,
    /// `{"iso":..., "epoch": <sec.frac>}` - Coinbase Exchange.
    CoinbaseEpoch,
    /// `{"data": <ms>}` - KuCoin.
    KuCoinDataMs,
    /// `{"data":{"timestamp": <ms>}}` - CoinEx v2.
    CoinExDataMs,
}

/// Parse epoch-milliseconds from a venue time-endpoint body. Returns `None` on
/// any shape mismatch - clock skew is best-effort and never fails a probe.
pub fn parse_server_time(kind: ServerTime, body: &str) -> Option<i64> {
    let v: Value = serde_json::from_str(body).ok()?;
    match kind {
        ServerTime::None => None,
        ServerTime::BinanceMs => v.get("serverTime").and_then(Value::as_i64),
        ServerTime::OkxMs => v.get("data")?.get(0)?.get("ts")?.as_str()?.parse().ok(),
        ServerTime::KrakenSec => v
            .get("result")?
            .get("unixtime")?
            .as_i64()
            .map(|secs| secs * 1000),
        ServerTime::BybitNano => v
            .get("result")?
            .get("timeNano")?
            .as_str()?
            .parse::<i64>()
            .ok()
            .map(|nanos| nanos / 1_000_000),
        ServerTime::CoinbaseEpoch => v.get("epoch")?.as_f64().map(|secs| (secs * 1000.0) as i64),
        ServerTime::KuCoinDataMs => v.get("data").and_then(Value::as_i64),
        ServerTime::CoinExDataMs => v.get("data")?.get("timestamp")?.as_i64(),
    }
}

/// A centralized-exchange REST target: an ordered candidate list (canonical
/// host first) that all serve `health_path`, plus how to read server time from
/// that path for the clock-skew estimate.
pub struct CexTarget {
    pub venue: ExchangeType,
    pub name: &'static str,
    /// Base URLs (scheme + host, no trailing slash), canonical first.
    pub candidates: &'static [&'static str],
    /// Lightweight path appended to each candidate to probe it.
    pub health_path: &'static str,
    pub time: ServerTime,
}

/// Every CEX we probe, with regional/CDN alternates where they exist. Only the
/// canonical (index 0) host is used unless a raced alternate is clearly faster.
/// DEX/on-chain venues are absent by design - their latency is RPC latency.
pub const CEX_TARGETS: &[CexTarget] = &[
    CexTarget {
        venue: ExchangeType::BinanceSpot,
        name: "BinanceSpot",
        candidates: &[
            "https://api.binance.com",
            "https://api-gcp.binance.com",
            "https://api1.binance.com",
            "https://api2.binance.com",
            "https://api3.binance.com",
            "https://api4.binance.com",
        ],
        health_path: "/api/v3/time",
        time: ServerTime::BinanceMs,
    },
    CexTarget {
        venue: ExchangeType::BinanceFutures,
        name: "BinanceFutures",
        candidates: &["https://fapi.binance.com"],
        health_path: "/fapi/v1/time",
        time: ServerTime::BinanceMs,
    },
    CexTarget {
        venue: ExchangeType::Bybit,
        name: "Bybit",
        candidates: &["https://api.bybit.com", "https://api.bytick.com"],
        health_path: "/v5/market/time",
        time: ServerTime::BybitNano,
    },
    CexTarget {
        venue: ExchangeType::MEXCFutures,
        name: "MEXCFutures",
        candidates: &["https://contract.mexc.com"],
        health_path: "/api/v1/contract/ping",
        time: ServerTime::None,
    },
    CexTarget {
        venue: ExchangeType::Coinbase,
        name: "Coinbase",
        candidates: &["https://api.exchange.coinbase.com"],
        health_path: "/time",
        time: ServerTime::CoinbaseEpoch,
    },
    CexTarget {
        venue: ExchangeType::MEXC,
        name: "MEXC",
        candidates: &["https://api.mexc.com"],
        health_path: "/api/v3/time",
        time: ServerTime::BinanceMs,
    },
    CexTarget {
        venue: ExchangeType::OKX,
        name: "OKX",
        candidates: &["https://www.okx.com", "https://aws.okx.com"],
        health_path: "/api/v5/public/time",
        time: ServerTime::OkxMs,
    },
    CexTarget {
        venue: ExchangeType::Kraken,
        name: "Kraken",
        candidates: &["https://api.kraken.com"],
        health_path: "/0/public/Time",
        time: ServerTime::KrakenSec,
    },
    CexTarget {
        venue: ExchangeType::KuCoin,
        name: "KuCoin",
        candidates: &["https://api.kucoin.com"],
        health_path: "/api/v1/timestamp",
        time: ServerTime::KuCoinDataMs,
    },
    CexTarget {
        venue: ExchangeType::CoinEx,
        name: "CoinEx",
        candidates: &["https://api.coinex.com"],
        health_path: "/v2/time",
        time: ServerTime::CoinExDataMs,
    },
    CexTarget {
        venue: ExchangeType::CoinW,
        name: "CoinW",
        candidates: &["https://api.coinw.com"],
        health_path: "/",
        time: ServerTime::None,
    },
    CexTarget {
        venue: ExchangeType::KrakenFutures,
        name: "KrakenFutures",
        candidates: &["https://futures.kraken.com"],
        health_path: "/",
        time: ServerTime::None,
    },
    CexTarget {
        venue: ExchangeType::Gate,
        name: "Gate",
        candidates: &["https://api.gateio.ws"],
        health_path: "/api/v4/spot/time",
        time: ServerTime::None,
    },
    CexTarget {
        venue: ExchangeType::Bitget,
        name: "Bitget",
        candidates: &["https://api.bitget.com"],
        health_path: "/api/v2/public/time",
        time: ServerTime::None,
    },
    CexTarget {
        venue: ExchangeType::HTX,
        name: "HTX",
        candidates: &["https://api.huobi.pro", "https://api-aws.huobi.pro"],
        health_path: "/v1/common/timestamp",
        time: ServerTime::None,
    },
    CexTarget {
        venue: ExchangeType::Bitfinex,
        name: "Bitfinex",
        candidates: &["https://api-pub.bitfinex.com"],
        health_path: "/v2/platform/status",
        time: ServerTime::None,
    },
    CexTarget {
        venue: ExchangeType::Bitstamp,
        name: "Bitstamp",
        candidates: &["https://www.bitstamp.net"],
        health_path: "/api/v2/ticker/btcusd/",
        time: ServerTime::None,
    },
    CexTarget {
        venue: ExchangeType::Gemini,
        name: "Gemini",
        candidates: &["https://api.gemini.com"],
        health_path: "/v1/pubticker/btcusd",
        time: ServerTime::None,
    },
    CexTarget {
        venue: ExchangeType::CryptoCom,
        name: "CryptoCom",
        candidates: &["https://api.crypto.com/exchange/v1"],
        health_path: "/public/get-tickers?instrument_name=BTC_USDT",
        time: ServerTime::None,
    },
    CexTarget {
        venue: ExchangeType::BingX,
        name: "BingX",
        candidates: &["https://open-api.bingx.com"],
        health_path: "/openApi/spot/v1/server/time",
        time: ServerTime::None,
    },
    CexTarget {
        venue: ExchangeType::BitMart,
        name: "BitMart",
        candidates: &["https://api-cloud.bitmart.com"],
        health_path: "/system/time",
        time: ServerTime::None,
    },
    CexTarget {
        venue: ExchangeType::Poloniex,
        name: "Poloniex",
        candidates: &["https://api.poloniex.com"],
        health_path: "/timestamp",
        time: ServerTime::None,
    },
    CexTarget {
        venue: ExchangeType::XT,
        name: "XT",
        candidates: &["https://sapi.xt.com"],
        health_path: "/v4/public/time",
        time: ServerTime::None,
    },
    CexTarget {
        venue: ExchangeType::WhiteBIT,
        name: "WhiteBIT",
        candidates: &["https://whitebit.com"],
        health_path: "/api/v4/public/time",
        time: ServerTime::None,
    },
    CexTarget {
        venue: ExchangeType::BloFin,
        name: "BloFin",
        candidates: &["https://openapi.blofin.com"],
        health_path: "/api/v1/market/tickers?instId=BTC-USDT",
        time: ServerTime::None,
    },
];

/// Built-in public RPC pool per EVM chain id. Public, keyless endpoints chosen
/// for reliability; the racer drops any that don't return a valid block. The
/// user's own configured RPC is always added as the preferred candidate on top
/// of this pool at race time. Extend/override via `ARB_RPC_POOLS`.
///
/// **These rot.** Free public endpoints get retired, put behind an API key, or
/// tightened to a rate limit that a depth-ladder burst trips, and they do it
/// without notice - `eth.llamarpc.com` started answering 521, `polygon-rpc.com`
/// started answering 401, and `rpc.ankr.com/*` moved its whole public tier
/// behind a key, all while still listed here. So the pools are deliberately
/// *deep* rather than merely redundant: a chain needs enough independent
/// operators that a bad afternoon at two or three of them is a slower plan
/// rather than a chain that reads as entirely unquotable.
///
/// Two things make an entry qualify, and both are checked, because they fail
/// independently:
///   * `eth_chainId` returns the right chain, and
///   * a real `eth_call` executes - the pricing path is *only* `eth_call`, and
///     several providers (Tatum, zan.top) serve reads happily while answering
///     "paid plans only" to the one method this bot actually needs.
///
/// Ordered fastest-measured-first, with operators interleaved so the first few
/// attempts land on genuinely different infrastructure rather than three
/// hostnames belonging to one provider having one outage. Entries were last
/// re-verified against both checks on 2026-08-19.
fn builtin_rpc_pool(chain_id: u64) -> &'static [&'static str] {
    match chain_id {
        1 => &[
            "https://ethereum-rpc.publicnode.com",
            "https://mainnet.gateway.tenderly.co",
            "https://eth-mainnet.public.blastapi.io",
            "https://eth.drpc.org",
            "https://eth.rpc.blxrbdn.com",
            "https://1rpc.io/eth",
            "https://eth.blockrazor.xyz",
            "https://eth-pokt.nodies.app",
            "https://ethereum.lava.build",
            "https://0xrpc.io/eth",
            "https://eth.api.onfinality.io/public",
            "https://rpc.mevblocker.io",
            "https://gateway.tenderly.co/public/mainnet",
        ],
        10 => &[
            "https://optimism-rpc.publicnode.com",
            "https://optimism.gateway.tenderly.co",
            "https://optimism.drpc.org",
            "https://mainnet.optimism.io",
            "https://op-pokt.nodies.app",
            "https://optimism-public.nodies.app",
            "https://optimism.rpc.thirdweb.com",
            "https://1rpc.io/op",
        ],
        56 => &[
            "https://bsc-rpc.publicnode.com",
            "https://bsc-mainnet.public.blastapi.io",
            "https://bsc-dataseed.binance.org",
            "https://bsc.rpc.blxrbdn.com",
            "https://1rpc.io/bnb",
            "https://bsc-dataseed1.bnbchain.org",
            "https://bsc-dataseed1.defibit.io",
            "https://bsc-dataseed1.ninicoin.io",
            "https://bsc.lava.build",
            "https://bsc-dataseed2.bnbchain.org",
            "https://bsc-dataseed3.bnbchain.org",
            "https://bsc-dataseed4.bnbchain.org",
            "https://bsc-dataseed2.defibit.io",
            "https://bsc-dataseed2.ninicoin.io",
            "https://bsc.drpc.org",
        ],
        137 => &[
            "https://polygon-bor-rpc.publicnode.com",
            "https://polygon.gateway.tenderly.co",
            "https://polygon.drpc.org",
            "https://rpc-mainnet.matic.quiknode.pro",
            "https://1rpc.io/matic",
            "https://polygon.lava.build",
            "https://polygon.rpc.thirdweb.com",
            "https://polygon-bor.publicnode.com",
        ],
        8453 => &[
            "https://mainnet.base.org",
            "https://base.gateway.tenderly.co",
            "https://base.drpc.org",
            "https://base-rpc.publicnode.com",
            "https://1rpc.io/base",
            "https://base.rpc.thirdweb.com",
            "https://base.lava.build",
            "https://base-mainnet.public.blastapi.io",
            "https://base-pokt.nodies.app",
            "https://developer-access-mainnet.base.org",
        ],
        42161 => &[
            "https://arb1.arbitrum.io/rpc",
            "https://arbitrum.gateway.tenderly.co",
            "https://arbitrum-one.public.blastapi.io",
            "https://arbitrum-one-rpc.publicnode.com",
            "https://1rpc.io/arb",
            "https://arbitrum.lava.build",
            "https://arbitrum.rpc.thirdweb.com",
            "https://arbitrum.drpc.org",
            "https://arbitrum-one.publicnode.com",
        ],
        43114 => &[
            "https://api.avax.network/ext/bc/C/rpc",
            "https://avalanche-c-chain-rpc.publicnode.com",
            "https://avalanche.drpc.org",
            "https://avalanche-c-chain.publicnode.com",
            "https://avalanche.api.onfinality.io/public/ext/bc/C/rpc",
            "https://avalanche.rpc.thirdweb.com",
            "https://1rpc.io/avax/c",
        ],
        _ => &[],
    }
}

/// Default EVM chains measured by the latency worker when no explicit
/// `ARB_RPC_CHAINS` list is configured. Keep this in sync with the built-in
/// pools above and first-class on-chain integrations such as GMX on Avalanche.
const DEFAULT_RPC_CHAINS: &[u64] = &[1, 10, 56, 137, 8453, 42161, 43114];

/// Resolve the RPC pool for a chain: `ARB_RPC_POOLS` JSON override (a
/// `{chain_id_string: [url,...]}` map) if present for this chain, else the
/// built-in pool. The override fully replaces the built-in for that chain.
pub fn rpc_pool(chain_id: u64) -> Vec<String> {
    if let Ok(raw) = std::env::var("ARB_RPC_POOLS") {
        if let Ok(map) = serde_json::from_str::<HashMap<String, Vec<String>>>(&raw) {
            if let Some(urls) = map.get(&chain_id.to_string()) {
                if !urls.is_empty() {
                    return urls.clone();
                }
            }
        }
    }
    builtin_rpc_pool(chain_id)
        .iter()
        .map(|s| s.to_string())
        .collect()
}

/// How long an RPC endpoint stays benched after a transport-level failure.
///
/// Without this, every call re-pays the cost of the dead endpoints in order:
/// one depth ladder is ~14 sequential `eth_call`s, so a chain whose first
/// pooled endpoint is down burns its full connect/read budget fourteen times
/// over before the operator sees a single number. Benching is deliberately
/// short - public endpoints recover, and a permanently benched pool would be
/// worse than a slow one.
const RPC_FAILURE_COOLDOWN: Duration = Duration::from_secs(60);

fn benched_rpc() -> &'static RwLock<HashMap<String, Instant>> {
    static M: OnceLock<RwLock<HashMap<String, Instant>>> = OnceLock::new();
    M.get_or_init(|| RwLock::new(HashMap::new()))
}

/// Bench `url` after a transport-level failure (connect/timeout/decode, or an
/// HTTP status/JSON-RPC error that means "not this endpoint"). Never called
/// for an application-level error such as a revert - that is the *call* being
/// wrong, and every other node would say the same thing.
pub fn bench_rpc_endpoint(url: &str) {
    benched_rpc()
        .write()
        .insert(url.to_string(), Instant::now() + RPC_FAILURE_COOLDOWN);
}

/// Clear `url`'s bench after it answers again.
pub fn unbench_rpc_endpoint(url: &str) {
    let mut benched = benched_rpc().write();
    if benched.is_empty() {
        return;
    }
    benched.remove(url);
}

/// True while `url` is still inside its cooldown from a recent failure.
pub fn rpc_endpoint_benched(url: &str) -> bool {
    let benched = benched_rpc().read();
    match benched.get(url) {
        Some(until) => *until > Instant::now(),
        None => false,
    }
}

/// Observed round-trip time per endpoint, as an exponentially-weighted mean.
///
/// # Why depth needs this
///
/// A pool of fifteen endpoints is only worth fifteen if they are ordered.
/// Sequential calls all land on whichever happens to be first, so one slow
/// entry costs nothing until the day it is first; concurrent calls are worse,
/// because a six-wide fan-out finishes no sooner than its *slowest* member. On
/// BNB Chain the pool spans a 200ms provider and a 4s one, so spreading work
/// across it blindly makes every round cost the 4s.
///
/// Measuring turns that around: the same depth that protects against a dead
/// provider now decides who gets asked first, and a fan-out lands on the
/// fastest N rather than an arbitrary N.
///
/// Like benching, this only ever *reorders*. A slow endpoint is still a real
/// endpoint, and a chain whose fast providers are all down must still be able
/// to reach its slow one.
fn rpc_latency() -> &'static RwLock<HashMap<String, Duration>> {
    static M: OnceLock<RwLock<HashMap<String, Duration>>> = OnceLock::new();
    M.get_or_init(|| RwLock::new(HashMap::new()))
}

/// Weight given to the newest sample.
///
/// Deliberately reactive: a quarter means a single bad round trip does move an
/// endpoint down the list. That is the right trade here because the cost of
/// the two mistakes is wildly asymmetric. Demoting a good endpoint costs
/// nothing - it is still called, just later, and a few normal samples restore
/// it. Keeping a bad one at the front costs every fan-out its full latency,
/// on every pair, until the average finally catches up.
///
/// The same reactivity that demotes on one spike also un-demotes on a short
/// run of good samples, so nothing here is sticky.
const LATENCY_SMOOTHING_NUM: u32 = 1;
const LATENCY_SMOOTHING_DEN: u32 = 4;

/// What an endpoint nobody has timed yet is assumed to cost.
///
/// Deliberately optimistic: an unmeasured endpoint sorts ahead of a measured
/// mediocre one, gets tried, and becomes measured. A pessimistic prior would
/// be self-fulfilling - a new endpoint would sort last, never be called, and
/// never earn a measurement.
const UNMEASURED_LATENCY: Duration = Duration::from_millis(300);

/// Record how long `url` took to answer. Only successful answers are timed:
/// a failure's duration says how long a timeout is, not how fast the endpoint
/// is, and that endpoint is being benched anyway.
pub fn record_rpc_latency(url: &str, observed: Duration) {
    let mut latencies = rpc_latency().write();
    let smoothed = match latencies.get(url) {
        Some(previous) => {
            (*previous * (LATENCY_SMOOTHING_DEN - LATENCY_SMOOTHING_NUM)
                + observed * LATENCY_SMOOTHING_NUM)
                / LATENCY_SMOOTHING_DEN
        }
        None => observed,
    };
    latencies.insert(url.to_string(), smoothed);
}

/// `candidates` reordered fastest-measured-first, keeping the caller's order
/// as the tiebreak so an unmeasured pool comes out exactly as it went in.
pub fn order_by_latency(mut candidates: Vec<String>) -> Vec<String> {
    let latencies = rpc_latency().read();
    if latencies.is_empty() {
        return candidates;
    }
    candidates.sort_by_key(|url| latencies.get(url).copied().unwrap_or(UNMEASURED_LATENCY));
    candidates
}

/// What this endpoint has been measured at, for the operator-facing endpoint
/// report. `None` means nobody has timed it yet.
pub fn rpc_endpoint_latency(url: &str) -> Option<Duration> {
    rpc_latency().read().get(url).copied()
}

/// `candidates`, with recently-failed endpoints moved to the back rather than
/// dropped. Reordering (not filtering) is the point: if every endpoint for a
/// chain is benched, the caller still gets to try them all - a stale bench must
/// never be the reason a chain has no RPC at all.
pub fn deprioritize_benched(candidates: Vec<String>) -> Vec<String> {
    let (healthy, benched): (Vec<String>, Vec<String>) = candidates
        .into_iter()
        .partition(|url| !rpc_endpoint_benched(url));
    healthy.into_iter().chain(benched).collect()
}

/// Which chains to race even when no active profile references them, so the
/// dashboard shows chain latency out of the box. `ARB_RPC_CHAINS` is a
/// comma-separated list of chain ids; by default all built-in EVM pools are
/// measured (Ethereum, Optimism, BSC, Polygon, Base, Arbitrum, Avalanche).
pub fn default_rpc_chains() -> Vec<u64> {
    std::env::var("ARB_RPC_CHAINS")
        .ok()
        .map(|raw| {
            raw.split(',')
                .filter_map(|s| s.trim().parse::<u64>().ok())
                .collect::<Vec<_>>()
        })
        .filter(|v: &Vec<u64>| !v.is_empty())
        .unwrap_or_else(|| DEFAULT_RPC_CHAINS.to_vec())
}

/// True when the bot should actually route traffic through raced winners.
/// `ARB_RACE_ENDPOINTS` in {0,false,no,off} disables adoption (probing still
/// runs for the dashboard).
pub fn adoption_enabled() -> bool {
    match std::env::var("ARB_RACE_ENDPOINTS") {
        Ok(v) => !matches!(
            v.trim().to_ascii_lowercase().as_str(),
            "0" | "false" | "no" | "off"
        ),
        Err(_) => true,
    }
}

fn resolved_cex() -> &'static RwLock<HashMap<ExchangeType, String>> {
    static M: OnceLock<RwLock<HashMap<ExchangeType, String>>> = OnceLock::new();
    M.get_or_init(|| RwLock::new(HashMap::new()))
}

fn resolved_rpc() -> &'static RwLock<HashMap<u64, String>> {
    static M: OnceLock<RwLock<HashMap<u64, String>>> = OnceLock::new();
    M.get_or_init(|| RwLock::new(HashMap::new()))
}

/// Publish the raced CEX winners. Only entries that differ from the canonical
/// host are stored; others are cleared so a venue reverts to its default if a
/// prior winning alternate degrades.
pub fn store_resolved_cex(winners: HashMap<ExchangeType, String>) {
    *resolved_cex().write() = winners;
}

/// Publish the raced RPC winner per chain id.
pub fn store_resolved_rpc(winners: HashMap<u64, String>) {
    *resolved_rpc().write() = winners;
}

/// The base URL an adapter should use for `venue`: the raced winner when
/// adoption is enabled and one was chosen, else `default`.
pub fn resolve_base_url(venue: ExchangeType, default: &str) -> String {
    if !adoption_enabled() {
        return default.to_string();
    }
    resolved_cex()
        .read()
        .get(&venue)
        .cloned()
        .unwrap_or_else(|| default.to_string())
}

/// The RPC URL the on-chain adapter should use for `chain_id`: the raced winner
/// when adoption is enabled and one was chosen, else `configured` (the user's
/// own RPC).
pub fn resolve_rpc_url(chain_id: u64, configured: &str) -> String {
    if !adoption_enabled() {
        return configured.to_string();
    }
    resolved_rpc()
        .read()
        .get(&chain_id)
        .cloned()
        .unwrap_or_else(|| configured.to_string())
}

#[cfg(test)]
mod rpc_pool_tests {
    use super::*;

    /// Every chain the bot can run a DEX venue on needs a *deep* bench, not
    /// merely a spare. Public free tiers fail in correlated bursts - a quota
    /// window closes, a shared Cloudflare front starts 521-ing - so "two
    /// operators" is one bad afternoon away from every venue on the chain
    /// reading as unquotable, which is the exact false negative the picker
    /// exists to avoid.
    #[test]
    fn every_pooled_chain_has_a_deep_bench() {
        for chain_id in DEFAULT_RPC_CHAINS {
            let pool = builtin_rpc_pool(*chain_id);
            assert!(
                pool.len() >= 5,
                "chain {chain_id} has only {} pooled endpoint(s)",
                pool.len()
            );
            let hosts: std::collections::HashSet<&str> = pool
                .iter()
                .filter_map(|url| url.split("://").nth(1))
                .filter_map(|rest| rest.split('/').next())
                .collect();
            assert_eq!(
                hosts.len(),
                pool.len(),
                "chain {chain_id} lists a host twice"
            );
        }
    }

    /// Depth only buys anything if the entries fail *independently*. Five
    /// hostnames from one provider share one quota, one outage and one
    /// blocklist, so they are one endpoint wearing five names - and a pool that
    /// looks deep while being single-sourced is worse than a shallow one,
    /// because nothing signals the risk.
    #[test]
    fn no_single_operator_owns_half_a_chains_pool() {
        for chain_id in DEFAULT_RPC_CHAINS {
            let pool = builtin_rpc_pool(*chain_id);
            let mut per_operator: HashMap<String, usize> = HashMap::new();
            for url in pool {
                let host = url
                    .split("://")
                    .nth(1)
                    .and_then(|rest| rest.split('/').next())
                    .unwrap_or(url);
                // Registrable-domain approximation: the last two labels. Good
                // enough to catch `bsc-dataseed{1,2}.bnbchain.org` as one
                // operator, which is the case that matters.
                let labels: Vec<&str> = host.split('.').collect();
                let operator = labels
                    .iter()
                    .rev()
                    .take(2)
                    .rev()
                    .copied()
                    .collect::<Vec<_>>()
                    .join(".");
                *per_operator.entry(operator).or_default() += 1;
            }
            for (operator, count) in per_operator {
                assert!(
                    count * 2 <= pool.len(),
                    "chain {chain_id}: {operator} owns {count} of {} endpoints",
                    pool.len()
                );
            }
        }
    }

    /// Benching reorders, never removes. If a whole chain is benched - a
    /// network blip, a shared upstream - the caller must still get to try
    /// every endpoint rather than be told the chain has no RPC at all.
    #[test]
    fn benching_reorders_and_never_drops() {
        let urls: Vec<String> = ["https://a.example/rpc", "https://b.example/rpc"]
            .iter()
            .map(|s| s.to_string())
            .collect();
        bench_rpc_endpoint(&urls[0]);
        assert_eq!(
            deprioritize_benched(urls.clone()),
            vec![urls[1].clone(), urls[0].clone()]
        );

        bench_rpc_endpoint(&urls[1]);
        let all_benched = deprioritize_benched(urls.clone());
        assert_eq!(
            all_benched.len(),
            2,
            "a fully benched chain must keep its pool"
        );

        unbench_rpc_endpoint(&urls[0]);
        unbench_rpc_endpoint(&urls[1]);
        assert_eq!(deprioritize_benched(urls.clone()), urls);
    }

    /// Latency ordering reorders, never removes - the same discipline benching
    /// follows, and for the same reason: the slow endpoint is the one that
    /// answers on the day the fast ones are down.
    #[test]
    fn latency_ordering_reorders_and_never_drops() {
        let urls: Vec<String> = [
            "https://slow.latency-test.example/rpc",
            "https://fast.latency-test.example/rpc",
            "https://untimed.latency-test.example/rpc",
        ]
        .iter()
        .map(|s| s.to_string())
        .collect();

        record_rpc_latency(&urls[0], Duration::from_millis(4_000));
        record_rpc_latency(&urls[1], Duration::from_millis(50));

        let ordered = order_by_latency(urls.clone());
        assert_eq!(
            ordered.len(),
            urls.len(),
            "ordering must not drop endpoints"
        );
        assert_eq!(ordered[0], urls[1], "the fastest measured endpoint leads");
        assert_eq!(
            ordered.last().unwrap(),
            &urls[0],
            "a 4s endpoint belongs behind one nobody has timed yet - otherwise \
             the untimed one never gets called and never earns a measurement"
        );
    }

    /// Reordering must be reversible. An endpoint demoted by one bad round
    /// trip has to climb back on a short run of good ones - otherwise a
    /// momentary blip would exile a fast provider for the life of the process.
    #[test]
    fn a_demoted_endpoint_climbs_back_after_a_few_good_samples() {
        let spiky = "https://spiky.latency-test.example/rpc".to_string();
        let rival = "https://rival.latency-test.example/rpc".to_string();
        record_rpc_latency(&spiky, Duration::from_millis(100));
        record_rpc_latency(&rival, Duration::from_millis(200));

        record_rpc_latency(&spiky, Duration::from_millis(3_000));
        assert_eq!(
            order_by_latency(vec![rival.clone(), spiky.clone()])[0],
            rival,
            "a 3s round trip should cost the endpoint its place - it really was slow"
        );

        for _ in 0..10 {
            record_rpc_latency(&spiky, Duration::from_millis(100));
        }
        assert_eq!(
            order_by_latency(vec![rival.clone(), spiky.clone()])[0],
            spiky,
            "and it must win its place back once it is answering fast again"
        );
    }

    /// A measurement has to actually move, or the pool would be frozen at
    /// whatever the first call happened to cost.
    #[test]
    fn repeated_slow_samples_do_demote_an_endpoint() {
        let url = "https://degrading.latency-test.example/rpc".to_string();
        record_rpc_latency(&url, Duration::from_millis(100));
        for _ in 0..12 {
            record_rpc_latency(&url, Duration::from_millis(3_000));
        }
        let measured = rpc_endpoint_latency(&url).expect("timed");
        assert!(
            measured > Duration::from_millis(2_000),
            "a provider that has been slow a dozen times running must read as \
             slow, not as its lucky first call: {measured:?}"
        );
    }
}
