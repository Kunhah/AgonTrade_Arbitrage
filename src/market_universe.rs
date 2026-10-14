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
use std::time::Duration;

use reqwest::Client;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::exchanges::http_client::{apply_egress_policy, json_decimal, json_or_status};

pub type FetchResult<T> = Result<T, Box<dyn std::error::Error + Send + Sync>>;

/// Perpetual venues read, in display order. The last two are on-chain.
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
];

/// Spot venues read for same-venue cash-and-carry.
pub const SPOT_VENUES: &[&str] = &[
    "binance", "bybit", "okx", "bitget", "gate", "mexc", "kucoin", "htx",
];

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
                    .user_agent("Mozilla/5.0 (compatible; EpochalQuant screener)"),
                None,
            )
            .build()
            .unwrap_or_default(),
        }
    }

    async fn get(&self, url: &str) -> FetchResult<Value> {
        json_or_status(self.client.get(url).send().await?).await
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
            other => return Err(format!("unknown perp venue {other}").into()),
        })
    }

    /// Every USDT-quoted spot market on one venue.
    pub async fn spots(&self, venue: &str) -> FetchResult<Vec<SpotQuote>> {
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
            other => return Err(format!("no funding history for {other}").into()),
        };
        Ok(parse_funding_history(venue, &payload)
            .into_iter()
            .filter(|p| p.at_ms >= since_ms)
            .collect())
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
}
