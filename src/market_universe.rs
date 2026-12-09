//! Whole-market snapshots of perpetual and spot books across venues, one or
//! two bulk public requests per venue per market type.
//!
//! The trading adapters in `exchanges/` speak to one symbol at a time with
//! credentials. Screeners need the opposite: every listed market at once, no
//! keys. This module is that reader, shared by the funding screener (and any
//! later screener) so each venue's quirks are handled in one place:
//!
//! * symbols are reduced to a base asset (`XBTUSDTM` -> `BTC`, `BTC-USDT-SWAP`
//!   -> `BTC`) so the same asset joins across venues;
//! * funding rates are per *venue interval*, which differs by venue and by
//!   contract (1h, 4h, 8h), so each quote carries its own interval;
//! * size-scaled listings (`1000PEPE`, `kPEPE`) keep their prefix; the caller
//!   drops prices that disagree with the cross-venue median, which removes
//!   them along with genuine same-ticker-different-asset collisions.

use std::collections::HashMap;
use std::time::{Duration, Instant};

use reqwest::Client;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::exchanges::http_client::{apply_egress_policy, json_decimal, json_or_status};

pub type FetchResult<T> = Result<T, Box<dyn std::error::Error + Send + Sync>>;

const LIGHTER_API: &str = "https://mainnet.zklighter.elliot.ai/api/v1";
/// Most hourly points Lighter returns per `fundings` call.
const LIGHTER_PAGE: usize = 750;
/// 8-hour Paradex samples read per history request: 90 covers 30 days.
const PARADEX_MAX_SAMPLES: usize = 92;
/// Pacifica: perpetuals DEX on Solana (order book, hourly funding).
const PACIFICA_API: &str = "https://api.pacifica.fi/api/v1";
/// Most hourly points Pacifica returns per `funding_rate/history` call (~166 days).
const PACIFICA_PAGE: usize = 4000;
/// Pacifica's order book is per symbol, so only its most-traded markets get one.
const PACIFICA_BOOKS: usize = 12;
/// Daily volume below which a Pacifica market keeps the mid (no book read).
const PACIFICA_BOOK_MIN_VOLUME_USD: Decimal = dec!(250000);
/// Pacifica allows 1000 credits a minute per address (`ratelimit` response
/// header, measured 2026-12-08): a funding-history call costs 90 to 130, any
/// other read 10. Requests are paced from a bucket that holds
/// `PACIFICA_CREDITS` and refills at `PACIFICA_REFILL_PER_SEC`, so no minute
/// spends more than 700 + 4 x 60 = 940.
const PACIFICA_CREDITS: f64 = 700.0;
const PACIFICA_REFILL_PER_SEC: f64 = 4.0;
const PACIFICA_HISTORY_COST: f64 = 130.0;
const PACIFICA_READ_COST: f64 = 10.0;

/// Most funding histories one batch may read from a venue whose rate limit
/// makes them expensive. A screener cycle runs two batches (routes, then the
/// matrix); what is left over is read on later cycles.
pub fn history_reads_per_batch(venue: &str) -> Option<usize> {
    (venue == "pacifica").then_some(2)
}

/// Take `cost` credits from a `(credits, as_of)` bucket and return how long
/// the caller must wait before sending. The balance may go negative: the wait
/// is the time the refill takes to bring it back to zero.
fn spend_credits(bucket: &mut (f64, Instant), now: Instant, cost: f64) -> Duration {
    let elapsed = now.saturating_duration_since(bucket.1).as_secs_f64();
    bucket.0 = (bucket.0 + elapsed * PACIFICA_REFILL_PER_SEC).min(PACIFICA_CREDITS) - cost;
    bucket.1 = now;
    if bucket.0 >= 0.0 {
        Duration::ZERO
    } else {
        Duration::from_secs_f64(-bucket.0 / PACIFICA_REFILL_PER_SEC)
    }
}

/// Perpetual venues read, in display order. The last six are on-chain
/// order-book DEXes (Hyperliquid, dYdX, Aster, Paradex, Lighter, and Pacifica
/// on Solana).
pub const PERP_VENUES: &[&str] = &[
    "binance",
    "bybit",
    "okx",
    "bitget",
    "gate",
    "mexc",
    "kucoin",
    "bingx",
    "htx",
    "hyperliquid",
    "dydx",
    "aster",
    "paradex",
    "lighter",
    "pacifica",
];

/// The on-chain order-book venues in [`PERP_VENUES`]: self-custodied, so a
/// DEX-only route needs no exchange account.
pub const ONCHAIN_PERP_VENUES: &[&str] = &["hyperliquid", "dydx", "aster", "paradex", "lighter", "pacifica"];

/// The venues in [`ONCHAIN_PERP_VENUES`] that settle on Solana: both legs of a
/// route between them are opened from a Solana wallet.
pub const SOLANA_PERP_VENUES: &[&str] = &["pacifica"];

/// The name a venue is shown under. Ids stay as they are in data, queries and
/// config; only text shown to a person goes through this. Pacifica's markets
/// are offered in the app as "Solana Perps".
pub fn venue_label(venue: &str) -> &str {
    match venue {
        "pacifica" => "Solana Perps",
        other => other,
    }
}

/// Spot venues read for same-venue cash-and-carry.
pub const SPOT_VENUES: &[&str] = &[
    "binance", "bybit", "okx", "bitget", "gate", "mexc", "kucoin", "htx",
];

/// On-chain venues with a spot market next to their perpetuals. Kept apart
/// from [`SPOT_VENUES`] (centralized, USDT-quoted, also read by the
/// triangular and DEX/CEX screens): these are USDC-quoted and only the
/// funding screen reads them, for same-venue cash-and-carry.
pub const ONCHAIN_SPOT_VENUES: &[&str] = &["pacifica"];

/// Spot venues the funding screen reads: [`SPOT_VENUES`] then [`ONCHAIN_SPOT_VENUES`].
pub fn funding_spot_venues() -> Vec<&'static str> {
    SPOT_VENUES.iter().chain(ONCHAIN_SPOT_VENUES).copied().collect()
}

/// Published base-tier taker fee, bps. Deliberately the fee a new account
/// pays; volume tiers and token discounts only make the real number smaller.
pub fn perp_taker_bps(venue: &str) -> Decimal {
    match venue {
        "binance" => dec!(5),
        "bybit" => dec!(5.5),
        "okx" => dec!(5),
        "bitget" => dec!(6),
        "gate" => dec!(5),
        "mexc" => dec!(2),
        "kucoin" => dec!(6),
        "bingx" => dec!(5),
        "htx" => dec!(5),
        "hyperliquid" => dec!(4.5),
        "dydx" => dec!(5),
        // Aster Pro base tier.
        "aster" => dec!(3.5),
        // Paradex charges retail UI orders nothing; API orders pay this.
        "paradex" => dec!(2),
        // Lighter standard accounts trade free (the feed's `taker_fee`).
        "lighter" => dec!(0),
        // Pacifica tier 1 (docs.pacifica.fi/trading-on-pacifica/trading-fees).
        "pacifica" => dec!(4),
        _ => dec!(6),
    }
}

/// Published base-tier spot taker fee, bps.
pub fn spot_taker_bps(venue: &str) -> Decimal {
    match venue {
        "binance" | "bybit" | "okx" | "bitget" | "kucoin" => dec!(10),
        "gate" => dec!(10),
        "mexc" => dec!(5),
        "htx" => dec!(20),
        // Pacifica spot follows its perpetual schedule (tier 1).
        "pacifica" => dec!(4),
        _ => dec!(10),
    }
}

/// One perpetual contract, normalized.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PerpQuote {
    pub venue: String,
    /// Venue-native symbol, for links and history requests.
    pub symbol: String,
    /// Base asset after venue aliases (`XBT` -> `BTC`). Size prefixes kept.
    pub base: String,
    pub bid: Decimal,
    pub ask: Decimal,
    /// False when the venue's bulk feed has no book (bid/ask are the mark).
    pub has_book: bool,
    /// Funding paid per interval, as a fraction (0.0001 = 1 bp). Positive:
    /// longs pay shorts.
    pub funding_rate: Decimal,
    pub interval_hours: u32,
    /// False when the interval is the venue default, not read from the feed.
    pub interval_known: bool,
    pub next_funding_ms: Option<i64>,
    pub volume_24h_usd: Decimal,
}

impl PerpQuote {
    pub fn mid(&self) -> Decimal {
        (self.bid + self.ask) / Decimal::TWO
    }

    /// Funding per hour, as a fraction.
    pub fn hourly_rate(&self) -> Decimal {
        self.funding_rate / Decimal::from(self.interval_hours.max(1))
    }
}

/// One spot market, normalized. Only USDT-quoted markets are read.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SpotQuote {
    pub venue: String,
    pub symbol: String,
    pub base: String,
    pub bid: Decimal,
    pub ask: Decimal,
    pub volume_24h_usd: Decimal,
}

// ---------------------------------------------------------------------------
// Helpers.
// ---------------------------------------------------------------------------

fn dec_at(value: &Value, key: &str) -> Decimal {
    value
        .get(key)
        .and_then(json_decimal)
        .unwrap_or(Decimal::ZERO)
}

fn opt_dec(value: &Value, key: &str) -> Option<Decimal> {
    value.get(key).and_then(json_decimal)
}

fn str_at(value: &Value, key: &str) -> String {
    value
        .get(key)
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_string()
}

fn i64_at(value: &Value, key: &str) -> Option<i64> {
    value
        .get(key)
        .and_then(|v| v.as_i64().or_else(|| v.as_str()?.trim().parse().ok()))
        .filter(|v| *v > 0)
}

fn rows<'a>(value: &'a Value, pointer: &str) -> &'a [Value] {
    value
        .pointer(pointer)
        .and_then(Value::as_array)
        .map(Vec::as_slice)
        .unwrap_or(&[])
}

/// Venue base-asset aliases to the common ticker.
fn canonical_base(raw: &str) -> String {
    match raw.to_ascii_uppercase().as_str() {
        "XBT" => "BTC".to_string(),
        other => other.to_string(),
    }
}

fn valid_book(bid: Decimal, ask: Decimal) -> bool {
    bid > Decimal::ZERO && ask > Decimal::ZERO && ask >= bid
}

fn hours_from(value: Option<Decimal>, unit_divisor: Decimal) -> Option<u32> {
    let hours = value? / unit_divisor;
    let rounded = hours.round();
    (rounded >= Decimal::ONE && rounded <= dec!(24)).then(|| rounded.try_into().ok())?
}

// ---------------------------------------------------------------------------
// Perp parsers. Each takes the venue's bulk responses and returns quotes.
// ---------------------------------------------------------------------------

/// Binance USD-M: `premiumIndex` (funding) + `fundingInfo` (non-default
/// intervals only) + `ticker/bookTicker` + `ticker/24hr`.
pub fn parse_binance_perps(
    premium: &Value,
    funding_info: &Value,
    books: &Value,
    tickers: &Value,
) -> Vec<PerpQuote> {
    let intervals: HashMap<String, u32> = rows(funding_info, "")
        .iter()
        .filter_map(|r| {
            Some((
                str_at(r, "symbol"),
                r.get("fundingIntervalHours")?.as_u64()? as u32,
            ))
        })
        .collect();
    let book: HashMap<String, (Decimal, Decimal)> = rows(books, "")
        .iter()
        .map(|r| {
            (
                str_at(r, "symbol"),
                (dec_at(r, "bidPrice"), dec_at(r, "askPrice")),
            )
        })
        .collect();
    let volume: HashMap<String, Decimal> = rows(tickers, "")
        .iter()
        .map(|r| (str_at(r, "symbol"), dec_at(r, "quoteVolume")))
        .collect();
    rows(premium, "")
        .iter()
        .filter_map(|r| {
            let symbol = str_at(r, "symbol");
            // Dated contracts carry `_YYMMDD` and a zero next-funding time.
            if symbol.contains('_') || i64_at(r, "nextFundingTime").is_none() {
                return None;
            }
            let base = symbol.strip_suffix("USDT")?;
            let (bid, ask) = *book.get(&symbol)?;
            if !valid_book(bid, ask) {
                return None;
            }
            let known = intervals.get(&symbol).copied();
            Some(PerpQuote {
                venue: "binance".into(),
                base: canonical_base(base),
                bid,
                ask,
                has_book: true,
                funding_rate: dec_at(r, "lastFundingRate"),
                // `fundingInfo` lists only symbols off the 8h default.
                interval_hours: known.unwrap_or(8),
                interval_known: true,
                next_funding_ms: i64_at(r, "nextFundingTime"),
                volume_24h_usd: volume.get(&symbol).copied().unwrap_or_default(),
                symbol,
            })
        })
        .collect()
}

/// Bybit `v5/market/tickers?category=linear`.
pub fn parse_bybit_perps(tickers: &Value) -> Vec<PerpQuote> {
    rows(tickers, "/result/list")
        .iter()
        .filter_map(|r| {
            let symbol = str_at(r, "symbol");
            if symbol.contains('-') {
                return None;
            }
            let base = symbol.strip_suffix("USDT")?;
            let (bid, ask) = (dec_at(r, "bid1Price"), dec_at(r, "ask1Price"));
            if !valid_book(bid, ask) || str_at(r, "fundingRate").is_empty() {
                return None;
            }
            let interval = r
                .get("fundingIntervalHour")
                .and_then(json_decimal)
                .and_then(|h| hours_from(Some(h), Decimal::ONE));
            Some(PerpQuote {
                venue: "bybit".into(),
                base: canonical_base(base),
                bid,
                ask,
                has_book: true,
                funding_rate: dec_at(r, "fundingRate"),
                interval_hours: interval.unwrap_or(8),
                interval_known: interval.is_some(),
                next_funding_ms: i64_at(r, "nextFundingTime"),
                volume_24h_usd: dec_at(r, "turnover24h"),
                symbol,
            })
        })
        .collect()
}

/// OKX `public/funding-rate?instId=ANY` + `market/tickers?instType=SWAP`.
pub fn parse_okx_perps(funding: &Value, tickers: &Value) -> Vec<PerpQuote> {
    let ticks: HashMap<String, &Value> = rows(tickers, "/data")
        .iter()
        .map(|r| (str_at(r, "instId"), r))
        .collect();
    rows(funding, "/data")
        .iter()
        .filter_map(|r| {
            let symbol = str_at(r, "instId");
            let base = symbol.strip_suffix("-USDT-SWAP")?;
            let t = ticks.get(&symbol)?;
            let (bid, ask) = (dec_at(t, "bidPx"), dec_at(t, "askPx"));
            if !valid_book(bid, ask) {
                return None;
            }
            let interval = match (i64_at(r, "fundingTime"), i64_at(r, "nextFundingTime")) {
                (Some(now), Some(next)) if next > now => {
                    hours_from(Some(Decimal::from(next - now)), dec!(3600000))
                }
                _ => None,
            };
            let last = dec_at(t, "last");
            Some(PerpQuote {
                venue: "okx".into(),
                base: canonical_base(base),
                bid,
                ask,
                has_book: true,
                funding_rate: dec_at(r, "fundingRate"),
                interval_hours: interval.unwrap_or(8),
                interval_known: interval.is_some(),
                next_funding_ms: i64_at(r, "fundingTime"),
                // `volCcy24h` is in base units on swaps.
                volume_24h_usd: dec_at(t, "volCcy24h") * last,
                symbol,
            })
        })
        .collect()
}

/// Bitget `mix/market/tickers` + `mix/market/current-fund-rate`.
pub fn parse_bitget_perps(tickers: &Value, rates: &Value) -> Vec<PerpQuote> {
    let intervals: HashMap<String, (u32, Option<i64>)> = rows(rates, "/data")
        .iter()
        .filter_map(|r| {
            let hours = hours_from(opt_dec(r, "fundingRateInterval"), Decimal::ONE)?;
            Some((str_at(r, "symbol"), (hours, i64_at(r, "nextUpdate"))))
        })
        .collect();
    rows(tickers, "/data")
        .iter()
        .filter_map(|r| {
            let symbol = str_at(r, "symbol");
            let base = symbol.strip_suffix("USDT")?;
            let (bid, ask) = (dec_at(r, "bidPr"), dec_at(r, "askPr"));
            if !valid_book(bid, ask) {
                return None;
            }
            let known = intervals.get(&symbol).copied();
            Some(PerpQuote {
                venue: "bitget".into(),
                base: canonical_base(base),
                bid,
                ask,
                has_book: true,
                funding_rate: dec_at(r, "fundingRate"),
                interval_hours: known.map(|k| k.0).unwrap_or(8),
                interval_known: known.is_some(),
                next_funding_ms: known.and_then(|k| k.1),
                volume_24h_usd: dec_at(r, "usdtVolume"),
                symbol,
            })
        })
        .collect()
}

/// Gate `futures/usdt/tickers` + `futures/usdt/contracts`.
pub fn parse_gate_perps(tickers: &Value, contracts: &Value) -> Vec<PerpQuote> {
    let intervals: HashMap<String, (u32, Option<i64>)> = rows(contracts, "")
        .iter()
        .filter(|c| {
            !c.get("in_delisting")
                .and_then(Value::as_bool)
                .unwrap_or(false)
        })
        .filter_map(|c| {
            let hours = hours_from(opt_dec(c, "funding_interval"), dec!(3600))?;
            let next = i64_at(c, "funding_next_apply").map(|s| s * 1000);
            Some((str_at(c, "name"), (hours, next)))
        })
        .collect();
    rows(tickers, "")
        .iter()
        .filter_map(|r| {
            let symbol = str_at(r, "contract");
            let base = symbol.strip_suffix("_USDT")?;
            let (interval, next) = *intervals.get(&symbol)?;
            let (bid, ask) = (dec_at(r, "highest_bid"), dec_at(r, "lowest_ask"));
            if !valid_book(bid, ask) {
                return None;
            }
            Some(PerpQuote {
                venue: "gate".into(),
                base: canonical_base(base),
                bid,
                ask,
                has_book: true,
                funding_rate: dec_at(r, "funding_rate"),
                interval_hours: interval,
                interval_known: true,
                next_funding_ms: next,
                volume_24h_usd: dec_at(r, "volume_24h_quote"),
                symbol,
            })
        })
        .collect()
}

/// MEXC `contract/ticker` + `contract/funding_rate`.
pub fn parse_mexc_perps(tickers: &Value, rates: &Value) -> Vec<PerpQuote> {
    let intervals: HashMap<String, (u32, Option<i64>)> = rows(rates, "/data")
        .iter()
        .filter_map(|r| {
            let hours = hours_from(opt_dec(r, "collectCycle"), Decimal::ONE)?;
            Some((str_at(r, "symbol"), (hours, i64_at(r, "nextSettleTime"))))
        })
        .collect();
    rows(tickers, "/data")
        .iter()
        .filter_map(|r| {
            let symbol = str_at(r, "symbol");
            let base = symbol.strip_suffix("_USDT")?;
            let (bid, ask) = (dec_at(r, "bid1"), dec_at(r, "ask1"));
            if !valid_book(bid, ask) {
                return None;
            }
            let known = intervals.get(&symbol).copied();
            Some(PerpQuote {
                venue: "mexc".into(),
                base: canonical_base(base),
                bid,
                ask,
                has_book: true,
                funding_rate: dec_at(r, "fundingRate"),
                interval_hours: known.map(|k| k.0).unwrap_or(8),
                interval_known: known.is_some(),
                next_funding_ms: known.and_then(|k| k.1),
                volume_24h_usd: dec_at(r, "amount24"),
                symbol,
            })
        })
        .collect()
}

/// KuCoin futures `contracts/active` + `allTickers`.
pub fn parse_kucoin_perps(contracts: &Value, tickers: &Value) -> Vec<PerpQuote> {
    let book: HashMap<String, (Decimal, Decimal)> = rows(tickers, "/data")
        .iter()
        .map(|r| {
            (
                str_at(r, "symbol"),
                (dec_at(r, "bestBidPrice"), dec_at(r, "bestAskPrice")),
            )
        })
        .collect();
    rows(contracts, "/data")
        .iter()
        .filter_map(|c| {
            let symbol = str_at(c, "symbol");
            if c.get("isInverse").and_then(Value::as_bool).unwrap_or(true)
                || str_at(c, "status") != "Open"
                || str_at(c, "quoteCurrency") != "USDT"
            {
                return None;
            }
            symbol.strip_suffix("USDTM")?;
            let (bid, ask) = *book.get(&symbol)?;
            if !valid_book(bid, ask) {
                return None;
            }
            let interval = hours_from(opt_dec(c, "currentFundingRateGranularity"), dec!(3600000));
            Some(PerpQuote {
                venue: "kucoin".into(),
                base: canonical_base(&str_at(c, "baseCurrency")),
                bid,
                ask,
                has_book: true,
                funding_rate: dec_at(c, "fundingFeeRate"),
                interval_hours: interval.unwrap_or(8),
                interval_known: interval.is_some(),
                next_funding_ms: i64_at(c, "nextFundingRateDateTime"),
                volume_24h_usd: dec_at(c, "turnoverOf24h"),
                symbol,
            })
        })
        .collect()
}

/// BingX `swap/v2/quote/premiumIndex` + `swap/v2/quote/ticker`.
pub fn parse_bingx_perps(premium: &Value, tickers: &Value) -> Vec<PerpQuote> {
    let ticks: HashMap<String, &Value> = rows(tickers, "/data")
        .iter()
        .map(|r| (str_at(r, "symbol"), r))
        .collect();
    rows(premium, "/data")
        .iter()
        .filter_map(|r| {
            let symbol = str_at(r, "symbol");
            let base = symbol.strip_suffix("-USDT")?;
            let t = ticks.get(&symbol)?;
            let (bid, ask) = (dec_at(t, "bidPrice"), dec_at(t, "askPrice"));
            if !valid_book(bid, ask) {
                return None;
            }
            let interval = hours_from(opt_dec(r, "fundingIntervalHours"), Decimal::ONE);
            Some(PerpQuote {
                venue: "bingx".into(),
                base: canonical_base(base),
                bid,
                ask,
                has_book: true,
                funding_rate: dec_at(r, "lastFundingRate"),
                interval_hours: interval.unwrap_or(8),
                interval_known: interval.is_some(),
                next_funding_ms: i64_at(r, "nextFundingTime"),
                volume_24h_usd: dec_at(t, "quoteVolume"),
                symbol,
            })
        })
        .collect()
}

/// HTX `swap_batch_funding_rate` + `batch_merged`. The bulk feed carries no
/// interval, so HTX quotes use the 8h default and say so.
pub fn parse_htx_perps(funding: &Value, merged: &Value) -> Vec<PerpQuote> {
    let ticks: HashMap<String, &Value> = rows(merged, "/ticks")
        .iter()
        .map(|r| (str_at(r, "contract_code"), r))
        .collect();
    rows(funding, "/data")
        .iter()
        .filter_map(|r| {
            let symbol = str_at(r, "contract_code");
            let base = symbol.strip_suffix("-USDT")?;
            let rate = opt_dec(r, "funding_rate")?;
            let t = ticks.get(&symbol)?;
            let level = |key: &str| {
                t.get(key)
                    .and_then(Value::as_array)
                    .and_then(|l| l.first())
                    .and_then(json_decimal)
                    .unwrap_or_default()
            };
            let (bid, ask) = (level("bid"), level("ask"));
            if !valid_book(bid, ask) {
                return None;
            }
            Some(PerpQuote {
                venue: "htx".into(),
                base: canonical_base(base),
                bid,
                ask,
                has_book: true,
                funding_rate: rate,
                interval_hours: 8,
                interval_known: false,
                next_funding_ms: i64_at(r, "funding_time"),
                volume_24h_usd: dec_at(t, "trade_turnover"),
                symbol,
            })
        })
        .collect()
}

/// Hyperliquid `metaAndAssetCtxs`. Funding is hourly. The impact prices are
/// what a $-notional taker order would fill at, used as the book.
pub fn parse_hyperliquid_perps(meta_and_ctxs: &Value) -> Vec<PerpQuote> {
    let universe = rows(meta_and_ctxs, "/0/universe");
    let ctxs = rows(meta_and_ctxs, "/1");
    universe
        .iter()
        .zip(ctxs)
        .filter_map(|(meta, ctx)| {
            if meta
                .get("isDelisted")
                .and_then(Value::as_bool)
                .unwrap_or(false)
            {
                return None;
            }
            let name = str_at(meta, "name");
            let impact = ctx.get("impactPxs").and_then(Value::as_array);
            let (bid, ask) = match impact {
                Some(px) if px.len() == 2 => (
                    json_decimal(&px[0]).unwrap_or_default(),
                    json_decimal(&px[1]).unwrap_or_default(),
                ),
                _ => return None,
            };
            if !valid_book(bid, ask) {
                return None;
            }
            Some(PerpQuote {
                venue: "hyperliquid".into(),
                base: canonical_base(&name),
                bid,
                ask,
                has_book: true,
                funding_rate: dec_at(ctx, "funding"),
                interval_hours: 1,
                interval_known: true,
                next_funding_ms: None,
                volume_24h_usd: dec_at(ctx, "dayNtlVlm"),
                symbol: name,
            })
        })
        .collect()
}

/// dYdX v4 indexer `perpetualMarkets`. Funding is hourly; the markets feed
/// has no book, so the oracle price stands in and `has_book` is false.
pub fn parse_dydx_perps(markets: &Value) -> Vec<PerpQuote> {
    markets
        .get("markets")
        .and_then(Value::as_object)
        .map(|m| {
            m.values()
                .filter_map(|r| {
                    if str_at(r, "status") != "ACTIVE" {
                        return None;
                    }
                    let symbol = str_at(r, "ticker");
                    let base = symbol.strip_suffix("-USD")?;
                    let oracle = dec_at(r, "oraclePrice");
                    if oracle <= Decimal::ZERO {
                        return None;
                    }
                    Some(PerpQuote {
                        venue: "dydx".into(),
                        base: canonical_base(base),
                        bid: oracle,
                        ask: oracle,
                        has_book: false,
                        funding_rate: dec_at(r, "nextFundingRate"),
                        interval_hours: 1,
                        interval_known: true,
                        next_funding_ms: None,
                        volume_24h_usd: dec_at(r, "volume24H"),
                        symbol,
                    })
                })
                .collect()
        })
        .unwrap_or_default()
}

/// Aster futures: a Binance-compatible API, so Binance's parser reads it.
pub fn parse_aster_perps(
    premium: &Value,
    funding_info: &Value,
    books: &Value,
    tickers: &Value,
) -> Vec<PerpQuote> {
    parse_binance_perps(premium, funding_info, books, tickers)
        .into_iter()
        .map(|q| PerpQuote {
            venue: "aster".into(),
            ..q
        })
        .collect()
}

/// Paradex `markets/summary?market=ALL`. Funding accrues continuously and is
/// quoted per 8-hour period; options in the same feed are skipped.
pub fn parse_paradex_perps(summary: &Value) -> Vec<PerpQuote> {
    rows(summary, "/results")
        .iter()
        .filter_map(|r| {
            let symbol = str_at(r, "symbol");
            let base = symbol.strip_suffix("-USD-PERP")?;
            let (bid, ask) = (dec_at(r, "bid"), dec_at(r, "ask"));
            if !valid_book(bid, ask) {
                return None;
            }
            let minutes = i64_at(r, "funding_interval_minutes");
            Some(PerpQuote {
                venue: "paradex".into(),
                base: canonical_base(base),
                bid,
                ask,
                has_book: true,
                funding_rate: dec_at(r, "funding_rate"),
                interval_hours: minutes.map(|m| (m / 60).max(1) as u32).unwrap_or(8),
                interval_known: minutes.is_some(),
                next_funding_ms: None,
                volume_24h_usd: dec_at(r, "volume_24h"),
                symbol,
            })
        })
        .collect()
}

/// Lighter `orderBookDetails` joined with `funding-rates`. Lighter pays
/// hourly; `funding-rates` quotes it as an 8-hour rate (it lists other
/// venues too), so it is divided back to the hour. The details feed has no
/// book, so the mark price stands in and `has_book` is false.
pub fn parse_lighter_perps(details: &Value, funding: &Value) -> Vec<PerpQuote> {
    let rates: HashMap<i64, Decimal> = rows(funding, "/funding_rates")
        .iter()
        .filter(|r| str_at(r, "exchange") == "lighter")
        .filter_map(|r| Some((r.get("market_id")?.as_i64()?, opt_dec(r, "rate")?)))
        .collect();
    rows(details, "/order_book_details")
        .iter()
        .filter_map(|r| {
            if str_at(r, "status") != "active" || str_at(r, "market_type") != "perp" {
                return None;
            }
            let rate = *rates.get(&r.get("market_id")?.as_i64()?)?;
            let mark = dec_at(r, "mark_price");
            if mark <= Decimal::ZERO {
                return None;
            }
            let symbol = str_at(r, "symbol");
            Some(PerpQuote {
                venue: "lighter".into(),
                base: canonical_base(&symbol),
                bid: mark,
                ask: mark,
                has_book: false,
                funding_rate: rate / Decimal::from(8),
                interval_hours: 1,
                interval_known: true,
                next_funding_ms: None,
                volume_24h_usd: dec_at(r, "daily_quote_token_volume"),
                symbol,
            })
        })
        .collect()
}

/// Pacifica `info` joined with `info/prices`. Funding settles hourly and
/// `funding` is that hour's rate. `info` says which symbols are perpetuals
/// (the venue lists spot too). The bulk feed has a mid but no bid/ask, so the
/// mid stands in for both and `has_book` is false; the reader then fills in
/// the real top of book for the most-traded markets.
pub fn parse_pacifica_perps(info: &Value, prices: &Value) -> Vec<PerpQuote> {
    let perps: std::collections::HashSet<String> = rows(info, "/data")
        .iter()
        .filter(|r| str_at(r, "instrument_type") == "perpetual")
        .map(|r| str_at(r, "symbol"))
        .collect();
    rows(prices, "/data")
        .iter()
        .filter_map(|r| {
            let symbol = str_at(r, "symbol");
            if !perps.contains(&symbol) {
                return None;
            }
            let rate = opt_dec(r, "funding")?;
            let mid = opt_dec(r, "mid").filter(|m| *m > Decimal::ZERO).unwrap_or_else(|| dec_at(r, "mark"));
            if mid <= Decimal::ZERO {
                return None;
            }
            Some(PerpQuote {
                venue: "pacifica".into(),
                base: canonical_base(&symbol),
                bid: mid,
                ask: mid,
                has_book: false,
                funding_rate: rate,
                interval_hours: 1,
                interval_known: true,
                next_funding_ms: None,
                volume_24h_usd: dec_at(r, "volume_24h"),
                symbol,
            })
        })
        .collect()
}

/// Pacifica spot markets from `info` joined with `info/prices`: symbols like
/// `SOL-USDC`, base under `base_asset`. Bid and ask are the mid until the
/// reader fills in the book.
pub fn parse_pacifica_spots(info: &Value, prices: &Value) -> Vec<SpotQuote> {
    let bases: HashMap<String, String> = rows(info, "/data")
        .iter()
        .filter(|r| str_at(r, "instrument_type") == "spot" && str_at(r, "symbol").ends_with("-USDC"))
        .map(|r| (str_at(r, "symbol"), str_at(r, "base_asset")))
        .collect();
    rows(prices, "/data")
        .iter()
        .filter_map(|r| {
            let symbol = str_at(r, "symbol");
            let base = bases.get(&symbol)?;
            let mid = opt_dec(r, "mid").filter(|m| *m > Decimal::ZERO).unwrap_or_else(|| dec_at(r, "mark"));
            (mid > Decimal::ZERO).then(|| SpotQuote {
                venue: "pacifica".into(),
                base: canonical_base(base),
                bid: mid,
                ask: mid,
                volume_24h_usd: dec_at(r, "volume_24h"),
                symbol,
            })
        })
        .collect()
}

/// Best bid and ask from a Pacifica `book` response: `data.l` is
/// `[bids, asks]`, each best-first, with the price under `p`.
pub fn parse_pacifica_top(book: &Value) -> Option<(Decimal, Decimal)> {
    let sides = book.pointer("/data/l")?.as_array()?;
    let best = |i: usize| opt_dec(sides.get(i)?.as_array()?.first()?, "p");
    let (bid, ask) = (best(0)?, best(1)?);
    valid_book(bid, ask).then_some((bid, ask))
}

/// Paradex funding samples (one every few seconds) turned into settlements.
/// `funding_index` is the cumulative funding per unit of position, so the
/// change between two samples over the price is what a position paid in
/// between. The price is `funding_premium / funding_rate` (Paradex defines
/// the rate as premium over spot); near-zero rates borrow a neighbour's.
/// `samples` must be oldest first; each point is stamped at the later sample.
pub fn paradex_settlements(samples: &[Value]) -> Vec<FundingPoint> {
    let read: Vec<(i64, Decimal, Option<Decimal>)> = samples
        .iter()
        .filter_map(|r| {
            let index = opt_dec(r, "funding_index")?;
            let rate = opt_dec(r, "funding_rate").unwrap_or_default();
            let premium = opt_dec(r, "funding_premium").unwrap_or_default();
            let price = (rate.abs() > dec!(0.000001))
                .then(|| premium / rate)
                .filter(|p| *p > Decimal::ZERO);
            Some((i64_at(r, "created_at")?, index, price))
        })
        .collect();
    let mut last_price = read.iter().find_map(|r| r.2);
    let mut out = Vec::new();
    for w in read.windows(2) {
        let price = w[1].2.or(w[0].2).or(last_price);
        last_price = price;
        if let Some(price) = price {
            out.push(FundingPoint {
                at_ms: w[1].0,
                rate: (w[1].1 - w[0].1) / price,
            });
        }
    }
    out
}

// ---------------------------------------------------------------------------
// Spot pairs.
// ---------------------------------------------------------------------------

/// Quote assets recognised when a venue glues base and quote together
/// (`ETHBTC`). Longest match wins, so `FDUSD` beats `USD`. Binance's bare `U`
/// quote is left out on purpose: as a suffix it would split `BTCU`-style
/// tickers that are not pairs at all.
const GLUED_QUOTES: &[&str] = &[
    "FDUSD", "RLUSD", "USDT", "USDC", "USD1", "USDS", "TUSD", "EURI", "DAI", "BTC", "ETH", "BNB",
    "SOL", "XRP", "EUR", "TRY", "BRL", "JPY", "IDR", "MXN", "ARS", "ZAR", "COP", "KZT", "AED",
    "THB",
];

fn split_glued(symbol: &str) -> Option<(String, String)> {
    let upper = symbol.to_ascii_uppercase();
    GLUED_QUOTES
        .iter()
        .filter(|q| upper.len() > q.len() && upper.ends_with(*q))
        .max_by_key(|q| q.len())
        .map(|q| (upper[..upper.len() - q.len()].to_string(), q.to_string()))
}

fn split_on(symbol: &str, sep: char) -> Option<(String, String)> {
    let (base, quote) = symbol.split_once(sep)?;
    (!base.is_empty() && !quote.is_empty() && !quote.contains(sep))
        .then(|| (base.to_ascii_uppercase(), quote.to_ascii_uppercase()))
}

/// One spot market of any quote, with top-of-book sizes where published.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PairQuote {
    pub venue: String,
    pub symbol: String,
    pub base: String,
    pub quote: String,
    pub bid: Decimal,
    pub ask: Decimal,
    /// Base units resting at the best level; `None` when the feed has none.
    pub bid_size: Option<Decimal>,
    pub ask_size: Option<Decimal>,
    /// 24h volume in quote units.
    pub quote_volume: Decimal,
}

/// Every spot market a venue's bulk ticker lists.
pub fn parse_pairs(venue: &str, payload: &Value) -> Vec<PairQuote> {
    let build = |r: &Value,
                 symbol: String,
                 split: Option<(String, String)>,
                 prices: (&str, &str),
                 sizes: Option<(&str, &str)>,
                 volume: &str|
     -> Option<PairQuote> {
        let (base, quote) = split?;
        let (bid, ask) = (dec_at(r, prices.0), dec_at(r, prices.1));
        valid_book(bid, ask).then(|| PairQuote {
            venue: venue.to_string(),
            symbol,
            base: canonical_base(&base),
            quote: canonical_base(&quote),
            bid,
            ask,
            bid_size: sizes.and_then(|s| opt_dec(r, s.0)),
            ask_size: sizes.and_then(|s| opt_dec(r, s.1)),
            quote_volume: dec_at(r, volume),
        })
    };
    match venue {
        // Binance and MEXC share the `ticker/24hr` shape.
        "binance" | "mexc" => rows(payload, "")
            .iter()
            .filter_map(|r| {
                let symbol = str_at(r, "symbol");
                let split = split_glued(&symbol);
                build(
                    r,
                    symbol,
                    split,
                    ("bidPrice", "askPrice"),
                    Some(("bidQty", "askQty")),
                    "quoteVolume",
                )
            })
            .collect(),
        "bybit" => rows(payload, "/result/list")
            .iter()
            .filter_map(|r| {
                let symbol = str_at(r, "symbol");
                let split = split_glued(&symbol);
                build(
                    r,
                    symbol,
                    split,
                    ("bid1Price", "ask1Price"),
                    Some(("bid1Size", "ask1Size")),
                    "turnover24h",
                )
            })
            .collect(),
        "okx" => rows(payload, "/data")
            .iter()
            .filter_map(|r| {
                let symbol = str_at(r, "instId");
                let split = split_on(&symbol, '-');
                // On spot, `volCcy24h` is in quote units.
                build(
                    r,
                    symbol,
                    split,
                    ("bidPx", "askPx"),
                    Some(("bidSz", "askSz")),
                    "volCcy24h",
                )
            })
            .collect(),
        "bitget" => rows(payload, "/data")
            .iter()
            .filter_map(|r| {
                let symbol = str_at(r, "symbol");
                let split = split_glued(&symbol);
                build(
                    r,
                    symbol,
                    split,
                    ("bidPr", "askPr"),
                    Some(("bidSz", "askSz")),
                    "quoteVolume",
                )
            })
            .collect(),
        "gate" => rows(payload, "")
            .iter()
            .filter_map(|r| {
                let symbol = str_at(r, "currency_pair");
                let split = split_on(&symbol, '_');
                build(
                    r,
                    symbol,
                    split,
                    ("highest_bid", "lowest_ask"),
                    None,
                    "quote_volume",
                )
            })
            .collect(),
        "kucoin" => rows(payload, "/data/ticker")
            .iter()
            .filter_map(|r| {
                let symbol = str_at(r, "symbol");
                let split = split_on(&symbol, '-');
                build(
                    r,
                    symbol,
                    split,
                    ("buy", "sell"),
                    Some(("bestBidSize", "bestAskSize")),
                    "volValue",
                )
            })
            .collect(),
        "htx" => rows(payload, "/data")
            .iter()
            .filter_map(|r| {
                let symbol = str_at(r, "symbol");
                let split = split_glued(&symbol);
                // HTX's `vol` is quote volume; `amount` is base.
                build(
                    r,
                    symbol,
                    split,
                    ("bid", "ask"),
                    Some(("bidSize", "askSize")),
                    "vol",
                )
            })
            .collect(),
        _ => Vec::new(),
    }
}

/// USDT-quoted spot markets only, as the funding screener's carry leg.
pub fn parse_spot(venue: &str, payload: &Value) -> Vec<SpotQuote> {
    parse_pairs(venue, payload)
        .into_iter()
        .filter(|p| p.quote == "USDT")
        .map(|p| SpotQuote {
            venue: p.venue,
            symbol: p.symbol,
            base: p.base,
            bid: p.bid,
            ask: p.ask,
            volume_24h_usd: p.quote_volume,
        })
        .collect()
}

fn spot_ticker_url(venue: &str) -> FetchResult<&'static str> {
    Ok(match venue {
        "binance" => "https://api.binance.com/api/v3/ticker/24hr",
        "mexc" => "https://api.mexc.com/api/v3/ticker/24hr",
        "bybit" => "https://api.bybit.com/v5/market/tickers?category=spot",
        "okx" => "https://www.okx.com/api/v5/market/tickers?instType=SPOT",
        "bitget" => "https://api.bitget.com/api/v2/spot/market/tickers",
        "gate" => "https://api.gateio.ws/api/v4/spot/tickers",
        "kucoin" => "https://api.kucoin.com/api/v1/market/allTickers",
        "htx" => "https://api.huobi.pro/market/tickers",
        other => return Err(format!("unknown spot venue {other}").into()),
    })
}

// ---------------------------------------------------------------------------
// Funding history.
// ---------------------------------------------------------------------------

/// One settled funding payment.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct FundingPoint {
    pub at_ms: i64,
    pub rate: Decimal,
}

/// Parse a venue's funding-history response into points, oldest first.
pub fn parse_funding_history(venue: &str, payload: &Value) -> Vec<FundingPoint> {
    let pick = |list: &[Value], rate: &str, time: &str, time_scale: i64| -> Vec<FundingPoint> {
        list.iter()
            .filter_map(|r| {
                Some(FundingPoint {
                    rate: opt_dec(r, rate)?,
                    at_ms: i64_at(r, time)? * time_scale,
                })
            })
            .collect()
    };
    let mut points = match venue {
        "binance" => pick(rows(payload, ""), "fundingRate", "fundingTime", 1),
        "bybit" => pick(
            rows(payload, "/result/list"),
            "fundingRate",
            "fundingRateTimestamp",
            1,
        ),
        "okx" => {
            // `realizedRate` is what settled; fall back to the quoted rate.
            rows(payload, "/data")
                .iter()
                .filter_map(|r| {
                    let rate = opt_dec(r, "realizedRate").or_else(|| opt_dec(r, "fundingRate"))?;
                    Some(FundingPoint {
                        rate,
                        at_ms: i64_at(r, "fundingTime")?,
                    })
                })
                .collect()
        }
        "bitget" => pick(rows(payload, "/data"), "fundingRate", "fundingTime", 1),
        "gate" => pick(rows(payload, ""), "r", "t", 1000),
        "mexc" => pick(
            rows(payload, "/data/resultList"),
            "fundingRate",
            "settleTime",
            1,
        ),
        "kucoin" => pick(rows(payload, "/data"), "fundingRate", "timepoint", 1),
        "bingx" => pick(rows(payload, "/data"), "fundingRate", "fundingTime", 1),
        "htx" => pick(
            rows(payload, "/data/data"),
            "funding_rate",
            "funding_time",
            1,
        ),
        "hyperliquid" => pick(rows(payload, ""), "fundingRate", "time", 1),
        "dydx" => rows(payload, "/historicalFunding")
            .iter()
            .filter_map(|r| {
                let at = chrono::DateTime::parse_from_rfc3339(&str_at(r, "effectiveAt")).ok()?;
                Some(FundingPoint {
                    rate: opt_dec(r, "rate")?,
                    at_ms: at.timestamp_millis(),
                })
            })
            .collect(),
        "aster" => pick(rows(payload, ""), "fundingRate", "fundingTime", 1),
        // Percent per hour, with the paying side separate.
        "lighter" => rows(payload, "/fundings")
            .iter()
            .filter_map(|r| {
                let pct = opt_dec(r, "rate")?;
                let sign = if str_at(r, "direction") == "short" { -Decimal::ONE } else { Decimal::ONE };
                Some(FundingPoint {
                    rate: sign * pct / dec!(100),
                    at_ms: i64_at(r, "timestamp")? * 1000,
                })
            })
            .collect(),
        // Hourly, stamped a few seconds after the hour: snapped back to it so
        // the points line up with other venues' settlements.
        "pacifica" => rows(payload, "/data")
            .iter()
            .filter_map(|r| {
                let at = i64_at(r, "created_at")?;
                Some(FundingPoint {
                    rate: opt_dec(r, "funding_rate")?,
                    at_ms: at - at.rem_euclid(3_600_000),
                })
            })
            .collect(),
        // Already settlements (see `paradex_settlements`), as a JSON array.
        "paradex" => rows(payload, "")
            .iter()
            .filter_map(|r| {
                Some(FundingPoint {
                    rate: opt_dec(r, "rate")?,
                    at_ms: i64_at(r, "at_ms")?,
                })
            })
            .collect(),
        _ => Vec::new(),
    };
    points.sort_by_key(|p| p.at_ms);
    points.dedup_by_key(|p| p.at_ms);
    points
}

// ---------------------------------------------------------------------------
// Fetching.
// ---------------------------------------------------------------------------

pub struct MarketReader {
    client: Client,
    /// Pacifica rate-limit credits left, and when that was counted.
    pacifica: std::sync::Mutex<(f64, Instant)>,
}

impl Default for MarketReader {
    fn default() -> Self {
        Self::new()
    }
}

impl MarketReader {
    pub fn new() -> Self {
        Self {
            client: apply_egress_policy(
                Client::builder()
                    // Full-universe arrays run to megabytes on some venues.
                    .timeout(Duration::from_secs(20))
                    .connect_timeout(Duration::from_secs(5))
                    .user_agent("Mozilla/5.0 (compatible; AgonTrade screener)"),
                None,
            )
            .build()
            .unwrap_or_default(),
            pacifica: std::sync::Mutex::new((PACIFICA_CREDITS, Instant::now())),
        }
    }

    async fn get(&self, url: &str) -> FetchResult<Value> {
        json_or_status(self.client.get(url).send().await?).await
    }

    /// A Pacifica read, held back until the rate-limit bucket covers `cost`.
    async fn pacifica_get(&self, path: &str, cost: f64) -> FetchResult<Value> {
        let wait = {
            let mut bucket = self.pacifica.lock().unwrap_or_else(|e| e.into_inner());
            spend_credits(&mut bucket, Instant::now(), cost)
        };
        if !wait.is_zero() {
            tokio::time::sleep(wait).await;
        }
        self.get(&format!("{PACIFICA_API}{path}")).await
    }

    /// Pacifica's market list and prices: one read each.
    async fn pacifica_markets(&self) -> FetchResult<(Value, Value)> {
        Ok(tokio::try_join!(
            self.pacifica_get("/info", PACIFICA_READ_COST),
            self.pacifica_get("/info/prices", PACIFICA_READ_COST),
        )?)
    }

    /// Top of book for each symbol, in order. A failed read is `None`.
    async fn pacifica_tops(&self, symbols: &[String]) -> Vec<Option<(Decimal, Decimal)>> {
        let paths: Vec<String> = symbols.iter().map(|s| format!("/book?symbol={s}")).collect();
        futures_util::future::join_all(paths.iter().map(|p| self.pacifica_get(p, PACIFICA_READ_COST)))
            .await
            .into_iter()
            .map(|book| book.ok().as_ref().and_then(parse_pacifica_top))
            .collect()
    }

    async fn post(&self, url: &str, body: Value) -> FetchResult<Value> {
        json_or_status(self.client.post(url).json(&body).send().await?).await
    }

    /// Every USDT-margined perpetual on one venue.
    pub async fn perps(&self, venue: &str) -> FetchResult<Vec<PerpQuote>> {
        Ok(match venue {
            "binance" => {
                let base = "https://fapi.binance.com/fapi/v1";
                let urls = [
                    format!("{base}/premiumIndex"),
                    format!("{base}/fundingInfo"),
                    format!("{base}/ticker/bookTicker"),
                    format!("{base}/ticker/24hr"),
                ];
                let (premium, info, books, tickers) = tokio::try_join!(
                    self.get(&urls[0]),
                    self.get(&urls[1]),
                    self.get(&urls[2]),
                    self.get(&urls[3]),
                )?;
                parse_binance_perps(&premium, &info, &books, &tickers)
            }
            "bybit" => parse_bybit_perps(
                &self
                    .get("https://api.bybit.com/v5/market/tickers?category=linear")
                    .await?,
            ),
            "okx" => {
                let (funding, tickers) = tokio::try_join!(
                    self.get("https://www.okx.com/api/v5/public/funding-rate?instId=ANY"),
                    self.get("https://www.okx.com/api/v5/market/tickers?instType=SWAP"),
                )?;
                parse_okx_perps(&funding, &tickers)
            }
            "bitget" => {
                let (tickers, rates) = tokio::try_join!(
                    self.get("https://api.bitget.com/api/v2/mix/market/tickers?productType=USDT-FUTURES"),
                    self.get("https://api.bitget.com/api/v2/mix/market/current-fund-rate?productType=USDT-FUTURES"),
                )?;
                parse_bitget_perps(&tickers, &rates)
            }
            "gate" => {
                let (tickers, contracts) = tokio::try_join!(
                    self.get("https://api.gateio.ws/api/v4/futures/usdt/tickers"),
                    self.get("https://api.gateio.ws/api/v4/futures/usdt/contracts"),
                )?;
                parse_gate_perps(&tickers, &contracts)
            }
            "mexc" => {
                let (tickers, rates) = tokio::try_join!(
                    self.get("https://contract.mexc.com/api/v1/contract/ticker"),
                    self.get("https://contract.mexc.com/api/v1/contract/funding_rate"),
                )?;
                parse_mexc_perps(&tickers, &rates)
            }
            "kucoin" => {
                let (contracts, tickers) = tokio::try_join!(
                    self.get("https://api-futures.kucoin.com/api/v1/contracts/active"),
                    self.get("https://api-futures.kucoin.com/api/v1/allTickers"),
                )?;
                parse_kucoin_perps(&contracts, &tickers)
            }
            "bingx" => {
                let (premium, tickers) = tokio::try_join!(
                    self.get("https://open-api.bingx.com/openApi/swap/v2/quote/premiumIndex"),
                    self.get("https://open-api.bingx.com/openApi/swap/v2/quote/ticker"),
                )?;
                parse_bingx_perps(&premium, &tickers)
            }
            "htx" => {
                let (funding, merged) = tokio::try_join!(
                    self.get("https://api.hbdm.com/linear-swap-api/v1/swap_batch_funding_rate"),
                    self.get("https://api.hbdm.com/linear-swap-ex/market/detail/batch_merged?business_type=swap"),
                )?;
                parse_htx_perps(&funding, &merged)
            }
            "hyperliquid" => parse_hyperliquid_perps(
                &self
                    .post(
                        "https://api.hyperliquid.xyz/info",
                        json!({"type": "metaAndAssetCtxs"}),
                    )
                    .await?,
            ),
            "dydx" => parse_dydx_perps(
                &self
                    .get("https://indexer.dydx.trade/v4/perpetualMarkets")
                    .await?,
            ),
            "aster" => {
                let base = "https://fapi.asterdex.com/fapi/v1";
                let urls = [
                    format!("{base}/premiumIndex"),
                    format!("{base}/fundingInfo"),
                    format!("{base}/ticker/bookTicker"),
                    format!("{base}/ticker/24hr"),
                ];
                let (premium, info, books, tickers) = tokio::try_join!(
                    self.get(&urls[0]),
                    self.get(&urls[1]),
                    self.get(&urls[2]),
                    self.get(&urls[3]),
                )?;
                parse_aster_perps(&premium, &info, &books, &tickers)
            }
            "paradex" => parse_paradex_perps(
                &self
                    .get("https://api.prod.paradex.trade/v1/markets/summary?market=ALL")
                    .await?,
            ),
            "lighter" => {
                let urls = [
                    format!("{LIGHTER_API}/orderBookDetails"),
                    format!("{LIGHTER_API}/funding-rates"),
                ];
                let (details, funding) =
                    tokio::try_join!(self.get(&urls[0]), self.get(&urls[1]))?;
                parse_lighter_perps(&details, &funding)
            }
            "pacifica" => {
                let (info, prices) = self.pacifica_markets().await?;
                let mut quotes = parse_pacifica_perps(&info, &prices);
                // Real top of book for the most-traded markets. A failed read
                // leaves that market on its mid.
                let mut busiest: Vec<usize> = (0..quotes.len())
                    .filter(|&i| quotes[i].volume_24h_usd >= PACIFICA_BOOK_MIN_VOLUME_USD)
                    .collect();
                busiest.sort_by(|&a, &b| quotes[b].volume_24h_usd.cmp(&quotes[a].volume_24h_usd));
                busiest.truncate(PACIFICA_BOOKS);
                let symbols: Vec<String> = busiest.iter().map(|&i| quotes[i].symbol.clone()).collect();
                let tops = self.pacifica_tops(&symbols).await;
                for (&i, top) in busiest.iter().zip(tops) {
                    if let Some((bid, ask)) = top {
                        quotes[i].bid = bid;
                        quotes[i].ask = ask;
                        quotes[i].has_book = true;
                    }
                }
                quotes
            }
            other => return Err(format!("unknown perp venue {other}").into()),
        })
    }

    /// Lighter's numeric market id for a symbol. Ids don't change, so the
    /// map is read once per process.
    async fn lighter_market_id(&self, symbol: &str) -> FetchResult<i64> {
        static IDS: std::sync::OnceLock<HashMap<String, i64>> = std::sync::OnceLock::new();
        if IDS.get().is_none() {
            let books = self.get(&format!("{LIGHTER_API}/orderBooks")).await?;
            let map = rows(&books, "/order_books")
                .iter()
                .filter_map(|r| Some((str_at(r, "symbol"), r.get("market_id")?.as_i64()?)))
                .collect();
            let _ = IDS.set(map);
        }
        IDS.get()
            .and_then(|m| m.get(symbol).copied())
            .ok_or_else(|| format!("unknown Lighter market {symbol}").into())
    }

    /// Paradex history: the funding index sampled at each 8-hour boundary
    /// (UTC 00/08/16) since `since_ms`, at most `PARADEX_MAX_SAMPLES` of
    /// them, newest kept, then turned into settlements.
    async fn paradex_history(&self, symbol: &str, since_ms: i64) -> FetchResult<Value> {
        const STEP: i64 = 8 * 3_600_000;
        let now = chrono::Utc::now().timestamp_millis();
        let mut ends: Vec<i64> = Vec::new();
        let mut t = now;
        while ends.len() < PARADEX_MAX_SAMPLES {
            ends.push(t);
            let prev = if t == now { t - t.rem_euclid(STEP) } else { t - STEP };
            // One sample before `since_ms` anchors the first settlement.
            if t < since_ms {
                break;
            }
            t = prev;
        }
        ends.reverse();
        use futures_util::StreamExt;
        let samples: Vec<FetchResult<Option<Value>>> = futures_util::stream::iter(ends)
            .map(|end| async move {
                let v = self
                    .get(&format!(
                        "https://api.prod.paradex.trade/v1/funding/data?market={symbol}&end_at={end}&page_size=1"
                    ))
                    .await?;
                Ok(rows(&v, "/results").first().cloned())
            })
            .buffered(6)
            .collect()
            .await;
        let mut kept = Vec::new();
        for s in samples {
            if let Some(v) = s? {
                kept.push(v);
            }
        }
        let points = paradex_settlements(&kept);
        Ok(Value::Array(
            points
                .iter()
                .map(|p| json!({"at_ms": p.at_ms, "rate": p.rate.to_string()}))
                .collect(),
        ))
    }

    /// Every USDT-quoted spot market on one venue.
    pub async fn spots(&self, venue: &str) -> FetchResult<Vec<SpotQuote>> {
        if venue == "pacifica" {
            let (info, prices) = self.pacifica_markets().await?;
            let mut quotes = parse_pacifica_spots(&info, &prices);
            // A spot leg is only priced off a real book: markets without one are dropped.
            let symbols: Vec<String> = quotes.iter().map(|q| q.symbol.clone()).collect();
            let tops = self.pacifica_tops(&symbols).await;
            let mut kept = Vec::new();
            for (mut q, top) in quotes.drain(..).zip(tops) {
                if let Some((bid, ask)) = top {
                    q.bid = bid;
                    q.ask = ask;
                    kept.push(q);
                }
            }
            return Ok(kept);
        }
        Ok(parse_spot(venue, &self.get(spot_ticker_url(venue)?).await?))
    }

    /// Every spot market on one venue, any quote asset.
    pub async fn pairs(&self, venue: &str) -> FetchResult<Vec<PairQuote>> {
        Ok(parse_pairs(
            venue,
            &self.get(spot_ticker_url(venue)?).await?,
        ))
    }

    /// Settled funding for one contract since `since_ms`, oldest first.
    pub async fn funding_history(
        &self,
        venue: &str,
        symbol: &str,
        since_ms: i64,
    ) -> FetchResult<Vec<FundingPoint>> {
        let now = chrono::Utc::now().timestamp_millis();
        let payload = match venue {
            "binance" => {
                self.get(&format!(
                    "https://fapi.binance.com/fapi/v1/fundingRate?symbol={symbol}&startTime={since_ms}&limit=1000"
                ))
                .await?
            }
            "bybit" => {
                self.get(&format!(
                    "https://api.bybit.com/v5/market/funding/history?category=linear&symbol={symbol}&startTime={since_ms}&endTime={now}&limit=200"
                ))
                .await?
            }
            "okx" => {
                self.get(&format!(
                    "https://www.okx.com/api/v5/public/funding-rate-history?instId={symbol}&limit=100"
                ))
                .await?
            }
            "bitget" => {
                self.get(&format!(
                    "https://api.bitget.com/api/v2/mix/market/history-fund-rate?symbol={symbol}&productType=USDT-FUTURES&pageSize=100"
                ))
                .await?
            }
            "gate" => {
                self.get(&format!(
                    "https://api.gateio.ws/api/v4/futures/usdt/funding_rate?contract={symbol}&limit=200&from={}",
                    since_ms / 1000
                ))
                .await?
            }
            "mexc" => {
                self.get(&format!(
                    "https://contract.mexc.com/api/v1/contract/funding_rate/history?symbol={symbol}&page_num=1&page_size=100"
                ))
                .await?
            }
            "kucoin" => {
                self.get(&format!(
                    "https://api-futures.kucoin.com/api/v1/contract/funding-rates?symbol={symbol}&from={since_ms}&to={now}"
                ))
                .await?
            }
            "bingx" => {
                self.get(&format!(
                    "https://open-api.bingx.com/openApi/swap/v2/quote/fundingRate?symbol={symbol}&startTime={since_ms}&limit=1000"
                ))
                .await?
            }
            "htx" => {
                self.get(&format!(
                    "https://api.hbdm.com/linear-swap-api/v1/swap_historical_funding_rate?contract_code={symbol}&page_size=50"
                ))
                .await?
            }
            "hyperliquid" => {
                self.post(
                    "https://api.hyperliquid.xyz/info",
                    json!({"type": "fundingHistory", "coin": symbol, "startTime": since_ms}),
                )
                .await?
            }
            "dydx" => {
                self.get(&format!(
                    "https://indexer.dydx.trade/v4/historicalFunding/{symbol}?limit=200"
                ))
                .await?
            }
            "aster" => {
                self.get(&format!(
                    "https://fapi.asterdex.com/fapi/v1/fundingRate?symbol={symbol}&startTime={since_ms}&limit=1000"
                ))
                .await?
            }
            "paradex" => self.paradex_history(symbol, since_ms).await?,
            "lighter" => {
                let id = self.lighter_market_id(symbol).await?;
                self.get(&format!(
                    "{LIGHTER_API}/fundings?market_id={id}&resolution=1h&start_timestamp={}&end_timestamp={}&count_back=1000",
                    since_ms / 1000,
                    now / 1000
                ))
                .await?
            }
            // Newest first, one point per hour: ask for the hours since
            // `since_ms` plus a margin, up to the venue's page.
            "pacifica" => {
                let hours = ((now - since_ms).max(0) / 3_600_000 + 3) as usize;
                let path = format!(
                    "/funding_rate/history?symbol={symbol}&limit={}",
                    hours.min(PACIFICA_PAGE)
                );
                self.pacifica_get(&path, PACIFICA_HISTORY_COST).await?
            }
            other => return Err(format!("no funding history for {other}").into()),
        };
        Ok(parse_funding_history(venue, &payload)
            .into_iter()
            .filter(|p| p.at_ms >= since_ms)
            .collect())
    }

    /// [`Self::funding_history`] followed back to `since_ms` where the venue
    /// pages: forward from a start time on Binance, Aster and Hyperliquid,
    /// backward from an end time on Bybit and Lighter. Paradex is sampled
    /// every 8 hours up to `PARADEX_MAX_SAMPLES`. Other venues return their one page, so the
    /// window can be shorter than asked; callers report what they got.
    pub async fn funding_history_paged(
        &self,
        venue: &str,
        symbol: &str,
        since_ms: i64,
        max_pages: usize,
    ) -> FetchResult<Vec<FundingPoint>> {
        let mut all = self.funding_history(venue, symbol, since_ms).await?;
        let mut last_len = all.len();
        let page_size = match venue {
            "binance" | "aster" => 1000,
            "hyperliquid" => 500,
            "lighter" => LIGHTER_PAGE,
            "bybit" => 200,
            _ => usize::MAX,
        };
        for _ in 1..max_pages {
            if last_len < page_size {
                break;
            }
            let next = match venue {
                "binance" | "aster" | "hyperliquid" => {
                    let Some(cursor) = all.iter().map(|p| p.at_ms).max() else {
                        break;
                    };
                    self.funding_history(venue, symbol, cursor + 1).await?
                }
                "bybit" => {
                    let Some(oldest) = all.iter().map(|p| p.at_ms).min() else {
                        break;
                    };
                    if oldest <= since_ms {
                        break;
                    }
                    let payload = self
                        .get(&format!(
                            "https://api.bybit.com/v5/market/funding/history?category=linear&symbol={symbol}&startTime={since_ms}&endTime={}&limit=200",
                            oldest - 1
                        ))
                        .await?;
                    parse_funding_history("bybit", &payload)
                        .into_iter()
                        .filter(|p| p.at_ms >= since_ms)
                        .collect()
                }
                "lighter" => {
                    let Some(oldest) = all.iter().map(|p| p.at_ms).min() else {
                        break;
                    };
                    if oldest <= since_ms {
                        break;
                    }
                    let id = self.lighter_market_id(symbol).await?;
                    let payload = self
                        .get(&format!(
                            "{LIGHTER_API}/fundings?market_id={id}&resolution=1h&start_timestamp={}&end_timestamp={}&count_back=1000",
                            since_ms / 1000,
                            oldest / 1000 - 1
                        ))
                        .await?;
                    parse_funding_history("lighter", &payload)
                        .into_iter()
                        .filter(|p| p.at_ms >= since_ms)
                        .collect()
                }
                _ => break,
            };
            last_len = next.len();
            if next.is_empty() {
                break;
            }
            all.extend(next);
        }
        all.sort_by_key(|p| p.at_ms);
        all.dedup_by_key(|p| p.at_ms);
        Ok(all)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn binance_skips_dated_contracts_and_reads_intervals() {
        let premium = json!([
            {"symbol": "BTCUSDT", "lastFundingRate": "0.0001", "nextFundingTime": 1790841600000i64},
            {"symbol": "ZKUSDT", "lastFundingRate": "-0.0004", "nextFundingTime": 1790841600000i64},
            {"symbol": "BTCUSDT_270326", "lastFundingRate": "0", "nextFundingTime": 0}
        ]);
        let info = json!([{"symbol": "ZKUSDT", "fundingIntervalHours": 4}]);
        let books = json!([
            {"symbol": "BTCUSDT", "bidPrice": "100", "askPrice": "100.1"},
            {"symbol": "ZKUSDT", "bidPrice": "1", "askPrice": "1.001"},
            {"symbol": "BTCUSDT_270326", "bidPrice": "102", "askPrice": "102.1"}
        ]);
        let tickers = json!([{"symbol": "BTCUSDT", "quoteVolume": "5000000"}]);
        let quotes = parse_binance_perps(&premium, &info, &books, &tickers);
        assert_eq!(quotes.len(), 2);
        let zk = quotes.iter().find(|q| q.base == "ZK").unwrap();
        assert_eq!(zk.interval_hours, 4);
        assert_eq!(zk.hourly_rate(), dec!(-0.0001));
        let btc = quotes.iter().find(|q| q.base == "BTC").unwrap();
        assert_eq!(btc.interval_hours, 8);
        assert_eq!(btc.volume_24h_usd, dec!(5000000));
    }

    #[test]
    fn bybit_reads_interval_and_skips_dated() {
        let tickers = json!({"result": {"list": [
            {"symbol": "0GUSDT", "bid1Price": "1", "ask1Price": "1.01", "fundingRate": "0.0002",
             "fundingIntervalHour": "4", "nextFundingTime": "1790841600000", "turnover24h": "1000"},
            {"symbol": "BTCUSDT-27MAR26", "bid1Price": "1", "ask1Price": "1.01", "fundingRate": ""}
        ]}});
        let quotes = parse_bybit_perps(&tickers);
        assert_eq!(quotes.len(), 1);
        assert_eq!(quotes[0].interval_hours, 4);
        assert!(quotes[0].interval_known);
    }

    #[test]
    fn okx_infers_interval_from_funding_times() {
        let funding = json!({"data": [{"instId": "BTC-USDT-SWAP", "fundingRate": "0.0001",
            "fundingTime": "1790841600000", "nextFundingTime": "1790870400000"}]});
        let tickers = json!({"data": [{"instId": "BTC-USDT-SWAP", "bidPx": "100", "askPx": "100.1",
            "last": "100", "volCcy24h": "50"}]});
        let quotes = parse_okx_perps(&funding, &tickers);
        assert_eq!(quotes[0].interval_hours, 8);
        assert_eq!(quotes[0].volume_24h_usd, dec!(5000));
    }

    #[test]
    fn kucoin_maps_xbt_and_skips_inverse() {
        let contracts = json!({"data": [
            {"symbol": "XBTUSDTM", "baseCurrency": "XBT", "quoteCurrency": "USDT", "status": "Open",
             "isInverse": false, "fundingFeeRate": 0.000063, "currentFundingRateGranularity": 28800000,
             "turnoverOf24h": 1.0},
            {"symbol": "XBTUSDM", "baseCurrency": "XBT", "quoteCurrency": "USD", "status": "Open",
             "isInverse": true, "fundingFeeRate": 0.0001}
        ]});
        let tickers = json!({"data": [{"symbol": "XBTUSDTM", "bestBidPrice": "100", "bestAskPrice": "100.1"}]});
        let quotes = parse_kucoin_perps(&contracts, &tickers);
        assert_eq!(quotes.len(), 1);
        assert_eq!(quotes[0].base, "BTC");
        assert_eq!(quotes[0].interval_hours, 8);
    }

    #[test]
    fn hyperliquid_uses_impact_prices_and_hourly_funding() {
        let payload = json!([
            {"universe": [{"name": "BTC"}, {"name": "OLD", "isDelisted": true}]},
            [{"funding": "0.0000125", "impactPxs": ["83501.0", "83502.0"], "dayNtlVlm": "1000"},
             {"funding": "0", "impactPxs": ["1", "1"]}]
        ]);
        let quotes = parse_hyperliquid_perps(&payload);
        assert_eq!(quotes.len(), 1);
        assert_eq!(quotes[0].interval_hours, 1);
        assert_eq!(quotes[0].bid, dec!(83501.0));
    }

    #[test]
    fn dydx_has_no_book() {
        let payload = json!({"markets": {"BTC-USD": {"ticker": "BTC-USD", "status": "ACTIVE",
            "oraclePrice": "83454.0", "nextFundingRate": "0.000001", "volume24H": "10"}}});
        let quotes = parse_dydx_perps(&payload);
        assert!(!quotes[0].has_book);
        assert_eq!(quotes[0].bid, quotes[0].ask);
    }

    #[test]
    fn htx_without_rate_or_with_date_is_skipped() {
        let funding = json!({"data": [
            {"contract_code": "BTC-USDT", "funding_rate": "0.00008", "funding_time": "1790841600000"},
            {"contract_code": "BTC-USDT-261009", "funding_rate": null}
        ]});
        let merged = json!({"ticks": [{"contract_code": "BTC-USDT", "bid": [100.0, 1], "ask": [100.1, 1],
            "trade_turnover": "5"}]});
        let quotes = parse_htx_perps(&funding, &merged);
        assert_eq!(quotes.len(), 1);
        assert!(!quotes[0].interval_known);
    }

    #[test]
    fn spot_parsers_keep_usdt_markets_only() {
        let binance = json!([
            {"symbol": "BTCUSDT", "bidPrice": "100", "askPrice": "100.1", "quoteVolume": "9"},
            {"symbol": "ETHBTC", "bidPrice": "0.03", "askPrice": "0.031", "quoteVolume": "9"}
        ]);
        assert_eq!(parse_spot("binance", &binance).len(), 1);
        let htx = json!({"data": [{"symbol": "btcusdt", "bid": 100.0, "ask": 100.1, "vol": 5.0}]});
        assert_eq!(parse_spot("htx", &htx)[0].base, "BTC");
    }

    #[test]
    fn glued_symbols_split_on_the_longest_known_quote() {
        assert_eq!(split_glued("ETHBTC"), Some(("ETH".into(), "BTC".into())));
        assert_eq!(
            split_glued("BTCFDUSD"),
            Some(("BTC".into(), "FDUSD".into()))
        );
        assert_eq!(split_glued("USDTTRY"), Some(("USDT".into(), "TRY".into())));
        assert_eq!(split_glued("ethusdt"), Some(("ETH".into(), "USDT".into())));
        assert_eq!(
            split_glued("BTCU"),
            None,
            "bare U is not a recognised quote"
        );
        assert_eq!(split_glued("USDT"), None);
    }

    #[test]
    fn pairs_keep_sizes_where_published() {
        let okx = json!({"data": [{"instId": "ETH-BTC", "bidPx": "0.03214", "askPx": "0.03215",
            "bidSz": "20.4", "askSz": "8.4", "volCcy24h": "106.5"}]});
        let p = &parse_pairs("okx", &okx)[0];
        assert_eq!((p.base.as_str(), p.quote.as_str()), ("ETH", "BTC"));
        assert_eq!(p.ask_size, Some(dec!(8.4)));
        let gate = json!([{"currency_pair": "ETH_BTC", "highest_bid": "0.0321", "lowest_ask": "0.0322",
            "quote_volume": "15.7"}]);
        assert!(parse_pairs("gate", &gate)[0].bid_size.is_none());
    }

    #[test]
    fn funding_history_parses_each_shape() {
        let gate = json!([{"r": "0.000088", "t": 1790812800}, {"r": "0.0001", "t": 1790784000}]);
        let points = parse_funding_history("gate", &gate);
        assert_eq!(points.len(), 2);
        assert!(points[0].at_ms < points[1].at_ms, "sorted oldest first");
        assert_eq!(points[1].at_ms, 1790812800000);

        let mexc = json!({"data": {"resultList": [{"fundingRate": 8e-05, "settleTime": 1790812800000i64}]}});
        assert_eq!(parse_funding_history("mexc", &mexc).len(), 1);

        let dydx = json!({"historicalFunding": [{"rate": "0.000003875", "effectiveAt": "2026-10-01T00:00:00.067Z"}]});
        assert_eq!(
            parse_funding_history("dydx", &dydx)[0].rate,
            dec!(0.000003875)
        );

        let okx = json!({"data": [{"fundingTime": "1790812800000", "fundingRate": "0.0002", "realizedRate": "0.00019"}]});
        assert_eq!(parse_funding_history("okx", &okx)[0].rate, dec!(0.00019));
    }

    #[test]
    fn paradex_reads_perps_only_with_the_quoted_interval() {
        let summary = json!({"results": [
            {"symbol": "BTC-USD-PERP", "bid": "100", "ask": "100.1", "funding_rate": "0.00008", "funding_interval_minutes": 480, "volume_24h": "1500000"},
            {"symbol": "BTC-USD-1DEC26-50000-C", "bid": "1", "ask": "2", "funding_rate": "0"}
        ]});
        let q = parse_paradex_perps(&summary);
        assert_eq!(q.len(), 1);
        assert_eq!(q[0].base, "BTC");
        assert_eq!(q[0].interval_hours, 8);
        assert_eq!(q[0].hourly_rate(), dec!(0.00001));
    }

    #[test]
    fn lighter_divides_the_eight_hour_quote_back_to_hourly() {
        let details = json!({"order_book_details": [
            {"symbol": "BTC", "market_id": 1, "market_type": "perp", "status": "active", "mark_price": "51000", "daily_quote_token_volume": 1.6e9},
            {"symbol": "OLD", "market_id": 9, "market_type": "perp", "status": "inactive", "mark_price": "1"}
        ]});
        let funding = json!({"funding_rates": [
            {"market_id": 1, "exchange": "binance", "symbol": "BTC", "rate": 0.0002},
            {"market_id": 1, "exchange": "lighter", "symbol": "BTC", "rate": 9.6e-05}
        ]});
        let q = parse_lighter_perps(&details, &funding);
        assert_eq!(q.len(), 1);
        assert!(!q[0].has_book);
        assert_eq!(q[0].interval_hours, 1);
        assert_eq!(q[0].funding_rate, dec!(0.000012));
    }

    #[test]
    fn lighter_history_is_percent_with_a_paying_side() {
        let payload = json!({"fundings": [
            {"timestamp": 1796382000, "rate": "0.0012", "direction": "long"},
            {"timestamp": 1796385600, "rate": "0.0040", "direction": "short"}
        ]});
        let p = parse_funding_history("lighter", &payload);
        assert_eq!(p[0].rate, dec!(0.000012));
        assert_eq!(p[0].at_ms, 1796382000000);
        assert_eq!(p[1].rate, dec!(-0.00004));
    }

    #[test]
    fn paradex_settlements_come_from_the_index_change_over_price() {
        // Price 50,000 (premium / rate); the index rises 4 USD per unit.
        let samples = vec![
            json!({"created_at": 1000, "funding_index": "100", "funding_rate": "0.0001", "funding_premium": "5"}),
            json!({"created_at": 2000, "funding_index": "104", "funding_rate": "0.0001", "funding_premium": "5"}),
            json!({"created_at": 3000, "funding_index": "103", "funding_rate": "0", "funding_premium": "0"}),
        ];
        let p = paradex_settlements(&samples);
        assert_eq!(p.len(), 2);
        assert_eq!(p[0].at_ms, 2000);
        assert_eq!(p[0].rate, dec!(0.00008));
        // A zero rate gives no price; the previous one is used.
        assert_eq!(p[1].rate, dec!(-0.00002));
    }

    #[test]
    fn pacifica_reads_perps_only_with_hourly_funding() {
        let info = json!({"success": true, "data": [
            {"symbol": "SOL", "instrument_type": "perpetual"},
            {"symbol": "kBONK", "instrument_type": "perpetual"},
            {"symbol": "USDT", "instrument_type": "spot"}
        ]});
        let prices = json!({"success": true, "data": [
            {"symbol": "SOL", "funding": "0.0000125", "mark": "60.32", "mid": "60.325", "volume_24h": "1430422.4398"},
            {"symbol": "kBONK", "funding": "-0.00001613", "mark": "0.001924", "mid": "0", "volume_24h": "2998.28"},
            {"symbol": "USDT", "funding": "0", "mark": "1", "mid": "1", "volume_24h": "10"}
        ]});
        let q = parse_pacifica_perps(&info, &prices);
        assert_eq!(q.len(), 2, "spot markets are left out");
        assert_eq!((q[0].venue.as_str(), q[0].base.as_str()), ("pacifica", "SOL"));
        assert_eq!(q[0].funding_rate, dec!(0.0000125));
        assert_eq!((q[0].interval_hours, q[0].interval_known, q[0].has_book), (1, true, false));
        assert_eq!((q[0].bid, q[0].ask), (dec!(60.325), dec!(60.325)));
        // No mid: the mark stands in. The size prefix is kept, as on Hyperliquid.
        assert_eq!((q[1].base.as_str(), q[1].bid), ("KBONK", dec!(0.001924)));
        assert_eq!(q[1].funding_rate, dec!(-0.00001613));
    }

    #[test]
    fn pacifica_spot_is_usdc_quoted_and_keyed_by_base_asset() {
        let info = json!({"data": [
            {"symbol": "SOL-USDC", "instrument_type": "spot", "base_asset": "SOL"},
            {"symbol": "SOL", "instrument_type": "perpetual", "base_asset": "SOL"}
        ]});
        let prices = json!({"data": [
            {"symbol": "SOL-USDC", "mid": "60.07", "mark": "60.05", "volume_24h": "105442.6", "funding": "0"},
            {"symbol": "SOL", "mid": "60.325", "mark": "60.32", "volume_24h": "1430422.4", "funding": "0.0000125"}
        ]});
        let s = parse_pacifica_spots(&info, &prices);
        assert_eq!(s.len(), 1, "the perpetual is not a spot market");
        assert_eq!((s[0].venue.as_str(), s[0].symbol.as_str(), s[0].base.as_str()), ("pacifica", "SOL-USDC", "SOL"));
        assert_eq!(s[0].bid, dec!(60.07));
        assert_eq!(spot_taker_bps("pacifica"), dec!(4));
        assert!(funding_spot_venues().contains(&"pacifica") && !SPOT_VENUES.contains(&"pacifica"));
    }

    #[test]
    fn pacifica_requests_stay_inside_the_rate_limit() {
        // Twenty histories fired at once: the first five go straight out, the
        // rest wait, and no 60-second window spends more than 1000 credits.
        let start = Instant::now();
        let mut bucket = (PACIFICA_CREDITS, start);
        let sends: Vec<f64> = (0..20)
            .map(|_| spend_credits(&mut bucket, start, PACIFICA_HISTORY_COST).as_secs_f64())
            .collect();
        assert_eq!(sends.iter().filter(|w| **w == 0.0).count(), 5);
        for from in &sends {
            let in_window = sends.iter().filter(|w| **w >= *from && **w < from + 60.0).count();
            assert!(in_window as f64 * PACIFICA_HISTORY_COST <= 1000.0, "{in_window} in a minute");
        }
        // An idle bucket refills to its cap and no further.
        let later = start + Duration::from_secs(3600);
        assert_eq!(spend_credits(&mut bucket, later, PACIFICA_READ_COST), Duration::ZERO);
        assert_eq!(bucket.0, PACIFICA_CREDITS - PACIFICA_READ_COST);
        assert_eq!(history_reads_per_batch("pacifica"), Some(2));
        assert_eq!(history_reads_per_batch("binance"), None);
    }

    #[test]
    fn pacifica_top_of_book_is_best_bid_and_ask() {
        let book = json!({"success": true, "data": {"s": "SOL", "l": [
            [{"p": "60.3", "a": "661.82", "n": 16}, {"p": "60.29", "a": "354.31", "n": 5}],
            [{"p": "60.31", "a": "83.88", "n": 3}, {"p": "60.32", "a": "287.07", "n": 5}]
        ]}});
        assert_eq!(parse_pacifica_top(&book), Some((dec!(60.3), dec!(60.31))));
        // A crossed or empty book is not a book.
        let crossed = json!({"data": {"l": [[{"p": "61"}], [{"p": "60"}]]}});
        assert_eq!(parse_pacifica_top(&crossed), None);
        assert_eq!(parse_pacifica_top(&json!({"data": {"l": [[], []]}})), None);
    }

    #[test]
    fn pacifica_history_is_snapped_to_the_hour_and_sorted() {
        let payload = json!({"success": true, "data": [
            {"funding_rate": "0.0000125", "created_at": 1796731203594i64},
            {"funding_rate": "0.0000061", "created_at": 1796727603593i64}
        ], "next_cursor": "x", "has_more": true});
        let p = parse_funding_history("pacifica", &payload);
        assert_eq!(p.len(), 2);
        assert_eq!((p[0].at_ms, p[0].rate), (1796727600000, dec!(0.0000061)));
        assert_eq!((p[1].at_ms, p[1].rate), (1796731200000, dec!(0.0000125)));
    }

    #[test]
    fn pacifica_is_an_onchain_solana_venue_with_a_fee() {
        assert!(PERP_VENUES.contains(&"pacifica") && ONCHAIN_PERP_VENUES.contains(&"pacifica"));
        assert!(SOLANA_PERP_VENUES.iter().all(|v| ONCHAIN_PERP_VENUES.contains(v)));
        assert_eq!(perp_taker_bps("pacifica"), dec!(4));
        assert_eq!((venue_label("pacifica"), venue_label("binance")), ("Solana Perps", "binance"));
    }

    /// Live: `cargo test --lib perp_dex_live -- --ignored --nocapture`.
    #[tokio::test]
    #[ignore]
    async fn perp_dex_live() {
        let r = MarketReader::new();
        let since = chrono::Utc::now().timestamp_millis() - 7 * 86_400_000;
        for (venue, sym) in [("aster", "BTCUSDT"), ("paradex", "BTC-USD-PERP"), ("lighter", "BTC"), ("pacifica", "BTC")] {
            let q = r.perps(venue).await.expect(venue);
            let btc = q.iter().find(|x| x.base == "BTC").cloned();
            println!("{venue}: {} perps; BTC {:?}", q.len(), btc.map(|b| (b.bid, b.ask, b.funding_rate, b.interval_hours, b.volume_24h_usd)));
            let h = r.funding_history(venue, sym, since).await.expect(venue);
            let sum: Decimal = h.iter().map(|p| p.rate).sum();
            println!("  7d history: {} points, sum {sum} (~{:.1}% APR)", h.len(), sum.to_string().parse::<f64>().unwrap() * 365.0 / 7.0 * 100.0);
        }
        let h = r.funding_history_paged("lighter", "BTC", since - 40 * 86_400_000, 4).await.unwrap();
        println!("lighter 47d paged: {} points", h.len());
    }
}
