//! MEXC USDT-perpetual (contract) adapter - **public market data only**.
//!
//! MEXC's contract API lives on a different host (`contract.mexc.com`) with a
//! different symbol form (`BTC_USDT`), a different payload style (bare JSON
//! numbers rather than strings) and columnar klines, so it shares nothing with
//! the spot adapter beyond the venue's name.
//!
//! **Why data-only:** MEXC has restricted futures *order* placement to approved
//! accounts since 2022 - an ordinary API key can read every public contract
//! endpoint but cannot submit, cancel, or query an order. Rather than ship
//! trading methods that would fail at the venue after a leg is already open,
//! they return an explicit error here and
//! [`crate::exchanges::factory::ExchangeFactory::capabilities`] reports the
//! venue as non-trading, which keeps it out of the dashboard's trading targets.
//! It is wired in as a *quote and funding source* for the perp-spread
//! convergence scanner ([`crate::perp_spread`]), where MEXC's slower-converging
//! book is exactly the counterparty that makes cross-venue spreads visible.

use crate::exchanges::traits::*;
use crate::exchanges::websocket_manager::*;
use async_trait::async_trait;
use reqwest::Client;
use rust_decimal::Decimal;
use serde_json::{Value, json};
use std::collections::HashMap;
use std::str::FromStr;
use std::sync::RwLock;
use std::time::Duration;
use tokio::sync::broadcast;
use uuid::Uuid;

const MEXC_CONTRACT_WS: &str = "wss://contract.mexc.com/edge";
/// Fallback funding cadence when `funding_rate` hasn't been read for a symbol.
/// MEXC settles contracts every 8h by default.
const DEFAULT_FUNDING_INTERVAL_HOURS: u32 = 8;
/// Message every trading method returns. Stated once so the reason a leg is
/// impossible reads the same everywhere it surfaces.
const TRADING_UNAVAILABLE: &str = "MEXC futures trading is not available through this adapter: MEXC restricts contract order \
     placement to approved accounts. The venue is wired in as a public quote/funding source for \
     the perp-spread scanner only.";

pub struct MexcFuturesExchange {
    client: Client,
    base_url: String,
    /// Per-symbol funding cadence (hours), lazily filled from the per-symbol
    /// `funding_rate` endpoint. Cached for the same reason as Bybit's: the
    /// poller wants a *rate* every minute, while the cadence is a constant.
    funding_intervals: RwLock<HashMap<String, u32>>,
}

impl MexcFuturesExchange {
    pub fn new() -> Self {
        Self {
            client: crate::exchanges::http_client::build_low_latency_client(),
            base_url: "https://contract.mexc.com".to_string(),
            funding_intervals: RwLock::new(HashMap::new()),
        }
    }

    /// MEXC's contract kline intervals are named, not numeric.
    fn map_interval(timeframe: &str) -> &'static str {
        match timeframe {
            "1m" => "Min1",
            "5m" => "Min5",
            "15m" => "Min15",
            "30m" => "Min30",
            "1h" => "Min60",
            "4h" => "Hour4",
            "8h" => "Hour8",
            "1d" => "Day1",
            "1w" => "Week1",
            _ => "Min1",
        }
    }

    fn interval_millis(timeframe: &str) -> i64 {
        match timeframe {
            "1m" => 60_000,
            "5m" => 300_000,
            "15m" => 900_000,
            "30m" => 1_800_000,
            "1h" => 3_600_000,
            "4h" => 14_400_000,
            "8h" => 28_800_000,
            "1d" => 86_400_000,
            "1w" => 604_800_000,
            _ => 60_000,
        }
    }

    /// Unwrap MEXC's `{"success":true,"code":0,"data":...}` envelope, turning a
    /// venue-level failure into an error instead of an empty `data` read.
    fn unwrap_envelope(response: Value, context: &str) -> ExchangeResult<Value> {
        let ok = response
            .get("success")
            .and_then(Value::as_bool)
            .unwrap_or(response.get("code").and_then(Value::as_i64) == Some(0));
        if !ok {
            let message = response
                .get("message")
                .and_then(Value::as_str)
                .unwrap_or("unknown error");
            let code = response.get("code").and_then(Value::as_i64).unwrap_or(-1);
            return Err(format!("MEXC futures {context} error {code}: {message}").into());
        }
        response
            .get("data")
            .cloned()
            .ok_or_else(|| format!("MEXC futures {context}: response has no data").into())
    }

    async fn public_get(&self, path: &str, context: &str) -> ExchangeResult<Value> {
        let url = format!("{}{}", self.base_url, path);
        let response: Value = self.client.get(url).send().await?.json().await?;
        Self::unwrap_envelope(response, context)
    }

    /// Funding cadence in hours for `symbol`, reading `collectCycle` on a cache
    /// miss and falling back to 8h when the venue omits it.
    async fn funding_interval_hours(&self, symbol: &str) -> u32 {
        if let Ok(cache) = self.funding_intervals.read()
            && let Some(hours) = cache.get(symbol)
        {
            return *hours;
        }
        let hours = match self
            .public_get(
                &format!("/api/v1/contract/funding_rate/{symbol}"),
                "funding_rate",
            )
            .await
        {
            Ok(data) => decimal_of(&data, "collectCycle")
                .and_then(|cycle| u32::try_from(cycle.trunc()).ok())
                .filter(|hours| *hours > 0)
                .unwrap_or(DEFAULT_FUNDING_INTERVAL_HOURS),
            Err(_) => DEFAULT_FUNDING_INTERVAL_HOURS,
        };
        if let Ok(mut cache) = self.funding_intervals.write() {
            cache.insert(symbol.to_string(), hours);
        }
        hours
    }
}

impl Default for MexcFuturesExchange {
    fn default() -> Self {
        Self::new()
    }
}

/// Read a decimal from a MEXC contract payload. Contract endpoints emit bare
/// JSON numbers where most CEXs emit strings; going through the number's own
/// shortest text form keeps `0.03215` as `0.03215` instead of the
/// `0.032150000000000001` an `f64 -> Decimal` conversion would produce and
/// which would then pollute every bps computation downstream.
fn decimal_of(value: &Value, key: &str) -> Option<Decimal> {
    let node = value.get(key)?;
    if let Some(text) = node.as_str() {
        return Decimal::from_str(text).ok();
    }
    if node.is_number() {
        return Decimal::from_str(&node.to_string()).ok();
    }
    None
}

/// Map one row of `/api/v1/contract/ticker` into `MarketData`. `None` when the
/// contract has no usable two-sided quote, so a one-sided row can't enter the
/// scanner as a phantom level.
fn ticker_to_market_data(row: &Value) -> Option<(String, MarketData)> {
    let symbol = row.get("symbol")?.as_str()?.to_string();
    let bid_price = decimal_of(row, "bid1")?;
    let ask_price = decimal_of(row, "ask1")?;
    if bid_price <= Decimal::ZERO || ask_price <= Decimal::ZERO {
        return None;
    }
    let last = decimal_of(row, "lastPrice").unwrap_or(Decimal::ZERO);
    Some((
        symbol.clone(),
        MarketData {
            symbol,
            price: if last > Decimal::ZERO {
                last
            } else {
                (bid_price + ask_price) / Decimal::from(2u32)
            },
            bid_price,
            ask_price,
            volume: decimal_of(row, "volume24").unwrap_or(Decimal::ZERO),
            timestamp: chrono::Utc::now(),
        },
    ))
}

#[async_trait]
impl Exchange for MexcFuturesExchange {
    fn get_type(&self) -> ExchangeType {
        ExchangeType::MEXCFutures
    }

    async fn get_symbols(&self) -> ExchangeResult<Vec<String>> {
        let data = self
            .public_get("/api/v1/contract/detail", "contract detail")
            .await?;
        Ok(data
            .as_array()
            .unwrap_or(&vec![])
            .iter()
            // state 0 = enabled. Delivery/offline/paused contracts stay in the
            // catalog long after they stop quoting.
            .filter(|item| item["state"].as_i64() == Some(0))
            .filter_map(|item| item["symbol"].as_str().map(str::to_string))
            .collect())
    }

    fn supports_batch_quotes(&self) -> bool {
        true
    }

    async fn get_market_data_batch(
        &self,
        _symbols: &[String],
    ) -> ExchangeResult<HashMap<String, MarketData>> {
        // The whole contract universe's top-of-book in one request.
        let data = self
            .public_get("/api/v1/contract/ticker", "ticker batch")
            .await?;
        let map: HashMap<String, MarketData> = data
            .as_array()
            .unwrap_or(&vec![])
            .iter()
            .filter_map(ticker_to_market_data)
            .collect();
        if map.is_empty() {
            return Err("mexc futures ticker batch: empty/invalid response".into());
        }
        Ok(map)
    }

    async fn get_market_data(&self, symbol: &str) -> ExchangeResult<MarketData> {
        let data = self
            .public_get(
                &format!("/api/v1/contract/ticker?symbol={symbol}"),
                "ticker",
            )
            .await?;
        ticker_to_market_data(&data)
            .map(|(_, market)| market)
            .ok_or_else(|| format!("mexc futures ticker {symbol}: no two-sided quote").into())
    }

    async fn get_order_book(&self, symbol: &str, depth: u32) -> ExchangeResult<OrderBookData> {
        let data = self
            .public_get(
                &format!(
                    "/api/v1/contract/depth/{symbol}?limit={}",
                    depth.clamp(1, 100)
                ),
                "depth",
            )
            .await?;
        // Contract levels are [price, volume, order_count]; the shared parser
        // reads the first two and ignores the rest.
        let bids = crate::exchanges::http_client::parse_level_pairs(&data["bids"]);
        let asks = crate::exchanges::http_client::parse_level_pairs(&data["asks"]);
        if bids.is_empty() && asks.is_empty() {
            return Err(format!("mexc futures depth {symbol}: empty/invalid book").into());
        }
        Ok(OrderBookData {
            symbol: symbol.to_string(),
            bids,
            asks,
        })
    }

    async fn get_funding_rate(&self, symbol: &str) -> ExchangeResult<FundingInfo> {
        // The ticker carries fundingRate, indexPrice and fairPrice (MEXC's name
        // for the mark) together, so one request covers the scorer's inputs;
        // only the settlement cadence needs the separate (cached) lookup.
        let data = self
            .public_get(
                &format!("/api/v1/contract/ticker?symbol={symbol}"),
                "ticker",
            )
            .await?;

        let mark_price = decimal_of(&data, "fairPrice")
            .filter(|price| *price > Decimal::ZERO)
            .ok_or_else(|| format!("mexc futures funding {symbol}: missing fairPrice"))?;
        let index_price = decimal_of(&data, "indexPrice")
            .filter(|price| *price > Decimal::ZERO)
            .unwrap_or(mark_price);
        let rate = decimal_of(&data, "fundingRate").unwrap_or(Decimal::ZERO);

        Ok(FundingInfo {
            symbol: symbol.to_string(),
            rate,
            interval_hours: self.funding_interval_hours(symbol).await,
            mark_price,
            index_price,
            // The ticker doesn't carry the next settlement time; the scanner's
            // scoring uses the rate and cadence, not the countdown.
            next_funding_time_ms: 0,
        })
    }

    async fn get_perp_tickers(&self) -> ExchangeResult<Vec<PerpTicker>> {
        let data = self
            .public_get("/api/v1/contract/ticker", "ticker batch")
            .await?;
        let rows = data
            .as_array()
            .ok_or("mexc futures ticker batch: response is not a list")?;

        let mut out = Vec::with_capacity(rows.len());
        for row in rows {
            let Some(symbol) = row.get("symbol").and_then(Value::as_str) else {
                continue;
            };
            let (Some(bid_price), Some(ask_price)) =
                (decimal_of(row, "bid1"), decimal_of(row, "ask1"))
            else {
                continue;
            };
            if bid_price <= Decimal::ZERO || ask_price <= Decimal::ZERO {
                continue;
            }
            let mark_price = decimal_of(row, "fairPrice").unwrap_or(Decimal::ZERO);
            let index_price = decimal_of(row, "indexPrice")
                .filter(|price| *price > Decimal::ZERO)
                .unwrap_or(mark_price);
            out.push(PerpTicker {
                symbol: symbol.to_string(),
                bid_price,
                ask_price,
                // The contract ticker publishes no top-of-book sizes; a caller
                // that needs depth must ask for the book. Saying so with None
                // beats inventing a size the venue never quoted.
                bid_size: None,
                ask_size: None,
                funding_rate: decimal_of(row, "fundingRate").unwrap_or(Decimal::ZERO),
                // The batch row carries no cadence. The per-symbol cache knows
                // it once `get_funding_rate` has run; until then this is the
                // venue's 8h default, which is right for most contracts.
                interval_hours: self
                    .funding_intervals
                    .read()
                    .ok()
                    .and_then(|cache| cache.get(symbol).copied())
                    .unwrap_or(DEFAULT_FUNDING_INTERVAL_HOURS),
                mark_price,
                index_price,
            });
        }
        if out.is_empty() {
            return Err("mexc futures ticker batch: no two-sided contracts in response".into());
        }
        Ok(out)
    }

    async fn place_order(&self, _order: OrderRequest) -> ExchangeResult<OrderResponse> {
        Err(TRADING_UNAVAILABLE.into())
    }

    async fn cancel_order(&self, _symbol: &str, _order_id: &str) -> ExchangeResult<()> {
        Err(TRADING_UNAVAILABLE.into())
    }

    async fn get_order(&self, _symbol: &str, _order_id: &str) -> ExchangeResult<OrderResponse> {
        Err(TRADING_UNAVAILABLE.into())
    }

    async fn get_balances(&self) -> ExchangeResult<Vec<AccountBalance>> {
        Err(TRADING_UNAVAILABLE.into())
    }

    async fn get_positions(&self) -> ExchangeResult<Vec<Position>> {
        Err(TRADING_UNAVAILABLE.into())
    }

    async fn set_leverage(&self, _symbol: &str, _leverage: u32) -> ExchangeResult<()> {
        Err(TRADING_UNAVAILABLE.into())
    }

    async fn get_klines(
        &self,
        symbol: &str,
        interval: &str,
        limit: Option<u32>,
    ) -> ExchangeResult<Vec<Kline>> {
        let mapped = Self::map_interval(interval);
        let interval_ms = Self::interval_millis(interval);
        let limit = limit.unwrap_or(200).clamp(1, 2000) as i64;
        // MEXC windows contract klines by time rather than count, so ask for
        // exactly the span the caller's `limit` implies.
        let end = chrono::Utc::now().timestamp();
        let start = end - (interval_ms / 1000) * limit;
        let data = self
            .public_get(
                &format!(
                    "/api/v1/contract/kline/{symbol}?interval={mapped}&start={start}&end={end}"
                ),
                "kline",
            )
            .await?;

        // Columnar payload: parallel arrays keyed by field, not a row list.
        let times = data["time"]
            .as_array()
            .ok_or("mexc futures kline: no time column")?;
        let column = |key: &str| -> Vec<Option<Decimal>> {
            data[key]
                .as_array()
                .map(|values| {
                    values
                        .iter()
                        .map(|value| {
                            value
                                .as_str()
                                .and_then(|text| Decimal::from_str(text).ok())
                                .or_else(|| {
                                    value
                                        .is_number()
                                        .then(|| Decimal::from_str(&value.to_string()).ok())
                                        .flatten()
                                })
                        })
                        .collect()
                })
                .unwrap_or_default()
        };
        let (open, high, low, close, volume) = (
            column("open"),
            column("high"),
            column("low"),
            column("close"),
            column("vol"),
        );

        let mut klines = Vec::with_capacity(times.len());
        for (index, time) in times.iter().enumerate() {
            // Contract klines stamp seconds, not milliseconds.
            let Some(open_time) = time.as_i64().map(|seconds| seconds * 1_000) else {
                continue;
            };
            let pick = |column: &Vec<Option<Decimal>>| column.get(index).copied().flatten();
            let (Some(open), Some(high), Some(low), Some(close)) =
                (pick(&open), pick(&high), pick(&low), pick(&close))
            else {
                continue;
            };
            klines.push(Kline {
                open_time,
                close_time: open_time + interval_ms,
                open,
                high,
                low,
                close,
                volume: pick(&volume).unwrap_or(Decimal::ZERO),
            });
        }
        Ok(klines)
    }

    async fn start_kline_websocket(
        &self,
        _symbol: &str,
        _timeframe: &str,
        _bot_id: Uuid,
        _signal_sender: broadcast::Sender<WebSocketSignal>,
    ) -> ExchangeResult<()> {
        // Candle streaming isn't wired for this venue; callers fall back to the
        // REST kline path above.
        Err("mexc futures kline websocket not implemented".into())
    }

    async fn start_quote_websocket_batch(
        &self,
        symbols: &[String],
        signal_sender: broadcast::Sender<QuoteSignal>,
    ) -> ExchangeResult<bool> {
        if symbols.is_empty() {
            return Ok(false);
        }
        // push.ticker payload: {"channel":"push.ticker","symbol":"BTC_USDT",
        // "data":{"symbol":..., "bid1":..., "ask1":..., ...}} with bare numbers.
        fn parse(value: &Value) -> Option<ParsedQuote> {
            if value.get("channel").and_then(Value::as_str)? != "push.ticker" {
                return None;
            }
            let data = value.get("data")?;
            let bid_price = decimal_of(data, "bid1")?;
            let ask_price = decimal_of(data, "ask1")?;
            if bid_price <= Decimal::ZERO || ask_price <= Decimal::ZERO {
                return None;
            }
            Some(ParsedQuote {
                symbol: data.get("symbol")?.as_str()?.to_string(),
                bid_price,
                ask_price,
                // The contract ticker push carries no top-of-book sizes; the
                // depth poll is the source for those when a caller needs them.
                bid_size: Decimal::ONE,
                ask_size: Decimal::ONE,
            })
        }
        let subscribe: Vec<Value> = symbols
            .iter()
            .map(|symbol| json!({"method": "sub.ticker", "param": {"symbol": symbol}}))
            .collect();
        start_combined_json_quotes(
            MEXC_CONTRACT_WS.to_string(),
            subscribe,
            // MEXC drops a contract socket that goes 60s without a ping.
            WsKeepAlive::Json {
                payload: json!({"method": "ping"}),
                interval: Duration::from_secs(15),
            },
            ExchangeType::MEXCFutures,
            parse,
            signal_sender,
        );
        Ok(true)
    }

    async fn stop_kline_websocket(&self, _bot_id: Uuid) -> ExchangeResult<()> {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    #[test]
    fn bare_json_numbers_keep_their_decimal_form() {
        // The whole point of the number->text->Decimal route: an f64 hop would
        // turn this price into 0.032150000000000001 and shift every bps math.
        let row = json!({"bid1": 0.03215, "ask1": 0.03219});
        assert_eq!(decimal_of(&row, "bid1"), Some(dec!(0.03215)));
        assert_eq!(decimal_of(&row, "ask1"), Some(dec!(0.03219)));
    }

    #[test]
    fn ticker_row_maps_to_two_sided_quote() {
        let row = json!({
            "symbol": "XDC_USDT",
            "lastPrice": 0.032,
            "bid1": 0.0319,
            "ask1": 0.0321,
            "volume24": 500000,
        });
        let (symbol, data) = ticker_to_market_data(&row).expect("two-sided row must map");
        assert_eq!(symbol, "XDC_USDT");
        assert_eq!(data.bid_price, dec!(0.0319));
        assert_eq!(data.ask_price, dec!(0.0321));
        assert_eq!(data.price, dec!(0.032));
    }

    #[test]
    fn one_sided_ticker_row_is_dropped() {
        let row = json!({"symbol": "DEAD_USDT", "lastPrice": 1.0, "bid1": 0, "ask1": 0});
        assert!(ticker_to_market_data(&row).is_none());
    }

    #[test]
    fn failed_envelope_surfaces_the_venue_message() {
        let response = json!({"success": false, "code": 1002, "message": "contract not exists"});
        let error = MexcFuturesExchange::unwrap_envelope(response, "ticker")
            .expect_err("failed envelope must error");
        assert!(error.to_string().contains("contract not exists"));
    }

    #[test]
    fn successful_envelope_yields_data() {
        let response = json!({"success": true, "code": 0, "data": {"symbol": "BTC_USDT"}});
        let data = MexcFuturesExchange::unwrap_envelope(response, "ticker").expect("must unwrap");
        assert_eq!(data["symbol"].as_str(), Some("BTC_USDT"));
    }
}
