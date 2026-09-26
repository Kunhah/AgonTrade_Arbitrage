//! Bybit USDT-perpetual (V5 `category=linear`) adapter.
//!
//! Separate from the spot adapter because the two are different *markets*, not
//! two views of one: a linear perp has funding, leverage, positions and its own
//! order book, and pairing its price against spot is basis rather than edge (see
//! [`crate::exchanges::traits::ExchangeType::is_derivative`]). The signing
//! scheme, error envelope and WS framing are identical to Bybit spot, so the
//! request plumbing here mirrors [`crate::exchanges::bybit`] with
//! `category=linear` substituted throughout.
//!
//! Feeds the perp-spread convergence scanner ([`crate::perp_spread`]): the whole
//! linear universe's top-of-book plus funding arrives in one `tickers` request,
//! which is what makes scanning hundreds of contracts per tick affordable.

use crate::exchanges::http_client::{
    build_low_latency_client, fmt_decimal_wire, parse_level_pairs,
};
use crate::exchanges::traits::*;
use crate::exchanges::websocket_manager::*;
use async_trait::async_trait;
use futures_util::{SinkExt, StreamExt};
use reqwest::Client;
use rust_decimal::Decimal;
use serde_json::{Value, json};
use std::collections::HashMap;
use std::str::FromStr;
use std::sync::RwLock;
use std::time::Duration;
use tokio::sync::broadcast;
use tokio_tungstenite::tungstenite::Message;
use uuid::Uuid;

const BYBIT_RECV_WINDOW: &str = "5000";
/// Bybit's public WS for USDT/USDC-margined linear contracts. Distinct host
/// path from spot (`/v5/public/spot`) - subscribing to a linear symbol on the
/// spot stream silently returns nothing.
const BYBIT_LINEAR_WS: &str = "wss://stream.bybit.com/v5/public/linear";
/// Fallback funding cadence when `instruments-info` hasn't been read yet.
/// Bybit settles the overwhelming majority of linear contracts every 8h; a
/// handful of high-volatility listings use 1h or 4h, which the instrument
/// cache picks up on first use.
const DEFAULT_FUNDING_INTERVAL_HOURS: u32 = 8;

pub struct BybitFuturesExchange {
    client: Client,
    api_key: String,
    secret_key: String,
    base_url: String,
    /// Per-symbol funding cadence (hours), lazily filled from a single
    /// `instruments-info` sweep. Cached because the funding poller asks for a
    /// rate every minute while the *cadence* effectively never changes -
    /// re-fetching it per poll would double the scanner's request budget for a
    /// constant.
    funding_intervals: RwLock<HashMap<String, u32>>,
}

impl BybitFuturesExchange {
    pub fn new(api_key: String, secret_key: String) -> Self {
        Self {
            client: build_low_latency_client(),
            api_key,
            secret_key,
            // Shares the spot venue's host pool (same API gateway); the racer
            // already knows api.bybit.com / api.bytick.com.
            base_url: crate::exchanges::endpoints::resolve_base_url(
                ExchangeType::Bybit,
                "https://api.bybit.com",
            ),
            funding_intervals: RwLock::new(HashMap::new()),
        }
    }

    /// Bybit's demo-trading environment. Public market data is the real book;
    /// only the account/order endpoints are simulated.
    pub fn new_demo(api_key: String, secret_key: String) -> Self {
        Self {
            client: build_low_latency_client(),
            api_key,
            secret_key,
            base_url: "https://api-demo.bybit.com".to_string(),
            funding_intervals: RwLock::new(HashMap::new()),
        }
    }

    fn map_interval(timeframe: &str) -> &'static str {
        match timeframe {
            "1m" => "1",
            "3m" => "3",
            "5m" => "5",
            "15m" => "15",
            "30m" => "30",
            "1h" => "60",
            "2h" => "120",
            "4h" => "240",
            "6h" => "360",
            "12h" => "720",
            "1d" => "D",
            "1w" => "W",
            _ => "1",
        }
    }

    fn interval_millis(timeframe: &str) -> i64 {
        match timeframe {
            "1m" => 60_000,
            "3m" => 180_000,
            "5m" => 300_000,
            "15m" => 900_000,
            "30m" => 1_800_000,
            "1h" => 3_600_000,
            "2h" => 7_200_000,
            "4h" => 14_400_000,
            "6h" => 21_600_000,
            "12h" => 43_200_000,
            "1d" => 86_400_000,
            "1w" => 604_800_000,
            _ => 60_000,
        }
    }

    fn sign(&self, payload: &str) -> String {
        use hmac::{Hmac, Mac};
        use sha2::Sha256;
        type HmacSha256 = Hmac<Sha256>;
        let mut mac = HmacSha256::new_from_slice(self.secret_key.as_bytes()).unwrap();
        mac.update(payload.as_bytes());
        hex::encode(mac.finalize().into_bytes())
    }

    async fn signed_get(&self, path: &str, query: &str) -> ExchangeResult<Value> {
        let timestamp = chrono::Utc::now().timestamp_millis().to_string();
        let signature = self.sign(&format!(
            "{timestamp}{}{}{query}",
            self.api_key, BYBIT_RECV_WINDOW
        ));
        let url = if query.is_empty() {
            format!("{}{}", self.base_url, path)
        } else {
            format!("{}{}?{}", self.base_url, path, query)
        };
        let response: Value = self
            .client
            .get(url)
            .header("X-BAPI-API-KEY", &self.api_key)
            .header("X-BAPI-TIMESTAMP", &timestamp)
            .header("X-BAPI-RECV-WINDOW", BYBIT_RECV_WINDOW)
            .header("X-BAPI-SIGN", signature)
            .send()
            .await?
            .json()
            .await?;
        check_ret_code(&response)?;
        Ok(response)
    }

    async fn signed_post(&self, path: &str, body: &Value) -> ExchangeResult<Value> {
        let timestamp = chrono::Utc::now().timestamp_millis().to_string();
        let body_str = body.to_string();
        let signature = self.sign(&format!(
            "{timestamp}{}{}{body_str}",
            self.api_key, BYBIT_RECV_WINDOW
        ));
        let url = format!("{}{}", self.base_url, path);
        let response: Value = self
            .client
            .post(url)
            .header("X-BAPI-API-KEY", &self.api_key)
            .header("X-BAPI-TIMESTAMP", &timestamp)
            .header("X-BAPI-RECV-WINDOW", BYBIT_RECV_WINDOW)
            .header("X-BAPI-SIGN", signature)
            .header("Content-Type", "application/json")
            .body(body_str)
            .send()
            .await?
            .json()
            .await?;
        check_ret_code(&response)?;
        Ok(response)
    }

    /// Funding cadence for `symbol` in hours, refreshing the whole-category
    /// cache on a miss. Falls back to the 8h default when Bybit doesn't report
    /// one, so a missing field degrades the annualization rather than dropping
    /// the reading.
    async fn funding_interval_hours(&self, symbol: &str) -> u32 {
        if let Ok(cache) = self.funding_intervals.read()
            && let Some(hours) = cache.get(symbol)
        {
            return *hours;
        }
        if let Ok(fresh) = self.fetch_funding_intervals().await
            && let Ok(mut cache) = self.funding_intervals.write()
        {
            *cache = fresh;
        }
        self.funding_intervals
            .read()
            .ok()
            .and_then(|cache| cache.get(symbol).copied())
            .unwrap_or(DEFAULT_FUNDING_INTERVAL_HOURS)
    }

    /// One sweep of `instruments-info` mapping symbol -> funding cadence.
    /// `fundingInterval` is reported in minutes.
    async fn fetch_funding_intervals(&self) -> ExchangeResult<HashMap<String, u32>> {
        let url = format!(
            "{}/v5/market/instruments-info?category=linear&limit=1000",
            self.base_url
        );
        let response: Value = self.client.get(url).send().await?.json().await?;
        check_ret_code(&response)?;
        let mut out = HashMap::new();
        for item in response["result"]["list"].as_array().unwrap_or(&vec![]) {
            let Some(symbol) = item["symbol"].as_str() else {
                continue;
            };
            let minutes = item["fundingInterval"].as_u64().unwrap_or(480);
            // Sub-hour cadences would round to zero and break the annualization
            // (`apr()` divides by interval_hours), so floor at one hour.
            let hours = ((minutes + 59) / 60).max(1) as u32;
            out.insert(symbol.to_string(), hours);
        }
        Ok(out)
    }
}

fn check_ret_code(response: &Value) -> ExchangeResult<()> {
    match response["retCode"].as_i64() {
        Some(0) => Ok(()),
        Some(code) => Err(format!(
            "Bybit futures error {code}: {}",
            response["retMsg"].as_str().unwrap_or("")
        )
        .into()),
        None => Err("Bybit futures response missing retCode".into()),
    }
}

fn decimal_of(value: &Value, key: &str) -> Decimal {
    value
        .get(key)
        .and_then(Value::as_str)
        .and_then(|raw| Decimal::from_str(raw).ok())
        .unwrap_or(Decimal::ZERO)
}

fn order_status_of(text: &str) -> OrderStatus {
    match text {
        "New" | "Created" | "PendingNew" | "Untriggered" => OrderStatus::New,
        "PartiallyFilled" => OrderStatus::PartiallyFilled,
        "Filled" => OrderStatus::Filled,
        "Cancelled" | "PartiallyFilledCanceled" | "Deactivated" => OrderStatus::Canceled,
        "Rejected" => OrderStatus::Rejected,
        _ => OrderStatus::Rejected,
    }
}

/// Map one row of `/v5/market/tickers?category=linear` into `MarketData`.
/// Returns `None` when the row has no usable two-sided quote - a contract that
/// only reports a last price cannot be traded through and must not enter the
/// scanner as a phantom level.
fn ticker_to_market_data(row: &Value) -> Option<(String, MarketData)> {
    let symbol = row.get("symbol")?.as_str()?.to_string();
    let bid_price = decimal_of(row, "bid1Price");
    let ask_price = decimal_of(row, "ask1Price");
    if bid_price <= Decimal::ZERO || ask_price <= Decimal::ZERO {
        return None;
    }
    let last = decimal_of(row, "lastPrice");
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
            volume: decimal_of(row, "volume24h"),
            timestamp: chrono::Utc::now(),
        },
    ))
}

#[async_trait]
impl Exchange for BybitFuturesExchange {
    fn get_type(&self) -> ExchangeType {
        ExchangeType::BybitFutures
    }

    async fn get_symbols(&self) -> ExchangeResult<Vec<String>> {
        let url = format!(
            "{}/v5/market/instruments-info?category=linear&limit=1000",
            self.base_url
        );
        let response: Value = self.client.get(url).send().await?.json().await?;
        check_ret_code(&response)?;
        Ok(response["result"]["list"]
            .as_array()
            .unwrap_or(&vec![])
            .iter()
            // Only live contracts: a delisted or pre-launch symbol still
            // appears in the catalog but quotes nothing.
            .filter(|item| item["status"].as_str() == Some("Trading"))
            .filter_map(|item| item["symbol"].as_str().map(str::to_string))
            .collect())
    }

    async fn get_symbol_filters(
        &self,
        symbol: &str,
    ) -> ExchangeResult<crate::venue_filters::SymbolFilters> {
        use crate::venue_filters::{SymbolFilters, step_to_scale};

        let url = format!(
            "{}/v5/market/instruments-info?category=linear&symbol={}",
            self.base_url, symbol
        );
        let response: Value = self.client.get(url).send().await?.json().await?;
        check_ret_code(&response)?;
        let entry = response["result"]["list"]
            .as_array()
            .and_then(|list| list.first())
            .ok_or_else(|| format!("Bybit futures instruments-info: no entry for {symbol}"))?;

        let price_scale = entry["priceFilter"]["tickSize"]
            .as_str()
            .and_then(|s| s.parse::<Decimal>().ok())
            .and_then(step_to_scale)
            .ok_or("Bybit futures instruments-info: missing/invalid priceFilter.tickSize")?;
        let lot = &entry["lotSizeFilter"];
        // Linear contracts report the quantity step as `qtyStep` (spot calls it
        // `basePrecision`), so the spot parser can't be reused verbatim.
        let quantity_scale = lot["qtyStep"]
            .as_str()
            .and_then(|s| s.parse::<Decimal>().ok())
            .and_then(step_to_scale)
            .ok_or("Bybit futures instruments-info: missing/invalid lotSizeFilter.qtyStep")?;
        let min_qty = lot["minOrderQty"].as_str().and_then(|s| s.parse().ok());
        let min_notional = lot["minNotionalValue"]
            .as_str()
            .and_then(|s| s.parse().ok());

        Ok(SymbolFilters {
            quantity_scale,
            price_scale,
            min_notional,
            min_qty,
        })
    }

    fn supports_batch_quotes(&self) -> bool {
        true
    }

    async fn get_market_data_batch(
        &self,
        _symbols: &[String],
    ) -> ExchangeResult<HashMap<String, MarketData>> {
        // Omitting `symbol` returns every linear contract in one response - the
        // request that makes a wide perp-spread scan cheap enough to run each
        // tick without tripping Bybit's IP rate limit.
        let url = format!("{}/v5/market/tickers?category=linear", self.base_url);
        let response: Value = self.client.get(url).send().await?.json().await?;
        check_ret_code(&response)?;
        let map: HashMap<String, MarketData> = response["result"]["list"]
            .as_array()
            .unwrap_or(&vec![])
            .iter()
            .filter_map(ticker_to_market_data)
            .collect();
        if map.is_empty() {
            return Err("bybit futures tickers batch: empty/invalid response".into());
        }
        Ok(map)
    }

    async fn get_market_data(&self, symbol: &str) -> ExchangeResult<MarketData> {
        let url = format!(
            "{}/v5/market/tickers?category=linear&symbol={}",
            self.base_url, symbol
        );
        let response: Value = self.client.get(url).send().await?.json().await?;
        check_ret_code(&response)?;
        let row = response["result"]["list"]
            .as_array()
            .and_then(|list| list.first())
            .ok_or_else(|| format!("bybit futures tickers {symbol}: no entry"))?;
        ticker_to_market_data(row)
            .map(|(_, data)| data)
            .ok_or_else(|| format!("bybit futures tickers {symbol}: no two-sided quote").into())
    }

    async fn get_order_book(&self, symbol: &str, depth: u32) -> ExchangeResult<OrderBookData> {
        let url = format!(
            "{}/v5/market/orderbook?category=linear&symbol={}&limit={}",
            self.base_url,
            symbol,
            depth.clamp(1, 500)
        );
        let response: Value = self.client.get(url).send().await?.json().await?;
        check_ret_code(&response)?;
        let book = &response["result"];
        let bids = parse_level_pairs(&book["b"]);
        let asks = parse_level_pairs(&book["a"]);
        if bids.is_empty() && asks.is_empty() {
            return Err(format!(
                "bybit futures orderbook {symbol}: empty/invalid book ({response})"
            )
            .into());
        }
        Ok(OrderBookData {
            symbol: symbol.to_string(),
            bids,
            asks,
        })
    }

    async fn get_funding_rate(&self, symbol: &str) -> ExchangeResult<FundingInfo> {
        // The linear ticker carries funding, mark and index together, so one
        // public request answers everything the carry/spread scorers need.
        let url = format!(
            "{}/v5/market/tickers?category=linear&symbol={}",
            self.base_url, symbol
        );
        let response: Value = self.client.get(url).send().await?.json().await?;
        check_ret_code(&response)?;
        let row = response["result"]["list"]
            .as_array()
            .and_then(|list| list.first())
            .ok_or_else(|| format!("bybit futures funding {symbol}: no ticker entry"))?;

        let mark_price = decimal_of(row, "markPrice");
        if mark_price <= Decimal::ZERO {
            return Err(format!("bybit futures funding {symbol}: missing markPrice").into());
        }
        let index_price = {
            let raw = decimal_of(row, "indexPrice");
            if raw > Decimal::ZERO { raw } else { mark_price }
        };
        let rate = decimal_of(row, "fundingRate");
        let next_funding_time_ms = row["nextFundingTime"]
            .as_str()
            .and_then(|raw| raw.parse::<i64>().ok())
            .unwrap_or(0);

        Ok(FundingInfo {
            symbol: symbol.to_string(),
            rate,
            interval_hours: self.funding_interval_hours(symbol).await,
            mark_price,
            index_price,
            next_funding_time_ms,
        })
    }

    async fn get_perp_tickers(&self) -> ExchangeResult<Vec<PerpTicker>> {
        // One unfiltered `tickers` call returns book, mark, index and funding
        // for the entire linear universe.
        let url = format!("{}/v5/market/tickers?category=linear", self.base_url);
        let response: Value = self.client.get(url).send().await?.json().await?;
        check_ret_code(&response)?;
        let rows = response["result"]["list"]
            .as_array()
            .ok_or("bybit futures tickers: missing result list")?;
        // Cadences come from the instrument cache, filled by one sweep here
        // rather than a lookup per contract.
        if self
            .funding_intervals
            .read()
            .map(|cache| cache.is_empty())
            .unwrap_or(true)
            && let Ok(fresh) = self.fetch_funding_intervals().await
            && let Ok(mut cache) = self.funding_intervals.write()
        {
            *cache = fresh;
        }
        let intervals = self.funding_intervals.read().ok();

        let mut out = Vec::with_capacity(rows.len());
        for row in rows {
            let Some(symbol) = row.get("symbol").and_then(Value::as_str) else {
                continue;
            };
            let bid_price = decimal_of(row, "bid1Price");
            let ask_price = decimal_of(row, "ask1Price");
            let mark_price = decimal_of(row, "markPrice");
            if bid_price <= Decimal::ZERO || ask_price <= Decimal::ZERO {
                continue;
            }
            let index_price = {
                let raw = decimal_of(row, "indexPrice");
                if raw > Decimal::ZERO { raw } else { mark_price }
            };
            out.push(PerpTicker {
                symbol: symbol.to_string(),
                bid_price,
                ask_price,
                bid_size: Some(decimal_of(row, "bid1Size")),
                ask_size: Some(decimal_of(row, "ask1Size")),
                funding_rate: decimal_of(row, "fundingRate"),
                interval_hours: intervals
                    .as_ref()
                    .and_then(|cache| cache.get(symbol).copied())
                    .unwrap_or(DEFAULT_FUNDING_INTERVAL_HOURS),
                mark_price,
                index_price,
            });
        }
        if out.is_empty() {
            return Err("bybit futures tickers: no two-sided contracts in response".into());
        }
        Ok(out)
    }

    async fn place_order(&self, order: OrderRequest) -> ExchangeResult<OrderResponse> {
        let body = json!({
            "category": "linear",
            "symbol": order.symbol,
            "side": match order.side { OrderSide::Buy => "Buy", OrderSide::Sell => "Sell" },
            "orderType": match order.order_type { OrderType::Market => "Market", _ => "Limit" },
            "timeInForce": match order.time_in_force.unwrap_or(TimeInForce::IOC) {
                TimeInForce::GTC => "GTC",
                TimeInForce::IOC => "IOC",
                TimeInForce::FOK => "FOK",
                TimeInForce::PostOnly => "PostOnly",
            },
            "qty": fmt_decimal_wire(order.quantity),
            "price": order.price.map(fmt_decimal_wire),
            // One-way position mode. In hedge mode Bybit requires 1 (long) /
            // 2 (short); sending 0 there is rejected outright rather than
            // silently opening the wrong side.
            "positionIdx": 0,
        });
        let response = self.signed_post("/v5/order/create", &body).await?;
        let order_id = response["result"]["orderId"]
            .as_str()
            .unwrap_or_default()
            .to_string();
        if order_id.is_empty() {
            return Err("Bybit futures place_order: missing orderId".into());
        }
        // As on spot, the create response carries no fill state; the caller
        // confirms through get_order before treating the leg as established.
        Ok(OrderResponse {
            id: order_id,
            symbol: order.symbol,
            side: order.side,
            quantity: order.quantity,
            filled_quantity: Decimal::ZERO,
            price: order.price.unwrap_or(Decimal::ZERO),
            status: OrderStatus::New,
            created_at: chrono::Utc::now(),
        })
    }

    async fn cancel_order(&self, symbol: &str, order_id: &str) -> ExchangeResult<()> {
        let body = json!({
            "category": "linear",
            "symbol": symbol,
            "orderId": order_id,
        });
        self.signed_post("/v5/order/cancel", &body).await?;
        Ok(())
    }

    async fn get_order(&self, symbol: &str, order_id: &str) -> ExchangeResult<OrderResponse> {
        let query = format!("category=linear&symbol={symbol}&orderId={order_id}");
        let response = self.signed_get("/v5/order/realtime", &query).await?;
        let item = response["result"]["list"]
            .as_array()
            .and_then(|list| list.first())
            .ok_or("Bybit futures get_order: order not found")?;
        Ok(OrderResponse {
            id: item["orderId"].as_str().unwrap_or(order_id).to_string(),
            symbol: symbol.to_string(),
            side: match item["side"].as_str() {
                Some("Sell") => OrderSide::Sell,
                _ => OrderSide::Buy,
            },
            quantity: decimal_of(item, "qty"),
            filled_quantity: decimal_of(item, "cumExecQty"),
            price: decimal_of(item, "avgPrice").max(decimal_of(item, "price")),
            status: order_status_of(item["orderStatus"].as_str().unwrap_or("")),
            created_at: chrono::Utc::now(),
        })
    }

    async fn get_balances(&self) -> ExchangeResult<Vec<AccountBalance>> {
        let response = self
            .signed_get("/v5/account/wallet-balance", "accountType=UNIFIED")
            .await?;
        let mut out = Vec::new();
        if let Some(accounts) = response["result"]["list"].as_array() {
            for account in accounts {
                if let Some(coins) = account["coin"].as_array() {
                    for coin in coins {
                        let asset = coin["coin"].as_str().unwrap_or("").to_string();
                        if asset.is_empty() {
                            continue;
                        }
                        out.push(AccountBalance {
                            asset,
                            free: decimal_of(coin, "free")
                                .max(decimal_of(coin, "availableToWithdraw")),
                            locked: decimal_of(coin, "locked"),
                        });
                    }
                }
            }
        }
        Ok(out)
    }

    async fn get_positions(&self) -> ExchangeResult<Vec<Position>> {
        let response = self
            .signed_get("/v5/position/list", "category=linear&settleCoin=USDT")
            .await?;
        let mut out = Vec::new();
        for item in response["result"]["list"].as_array().unwrap_or(&vec![]) {
            let size = decimal_of(item, "size");
            if size <= Decimal::ZERO {
                continue;
            }
            out.push(Position {
                symbol: item["symbol"].as_str().unwrap_or("").to_string(),
                side: match item["side"].as_str() {
                    Some("Sell") => OrderSide::Sell,
                    _ => OrderSide::Buy,
                },
                size,
                entry_price: decimal_of(item, "avgPrice"),
                mark_price: decimal_of(item, "markPrice"),
                unrealized_pnl: decimal_of(item, "unrealisedPnl"),
                leverage: decimal_of(item, "leverage").try_into().ok(),
            });
        }
        Ok(out)
    }

    async fn set_leverage(&self, symbol: &str, leverage: u32) -> ExchangeResult<()> {
        let value = leverage.to_string();
        let body = json!({
            "category": "linear",
            "symbol": symbol,
            "buyLeverage": value,
            "sellLeverage": value,
        });
        match self.signed_post("/v5/position/set-leverage", &body).await {
            Ok(_) => Ok(()),
            // 110043 = "leverage not modified": the account is already at the
            // requested leverage. Treating that as failure would abort a leg
            // whose precondition is in fact satisfied.
            Err(error) if error.to_string().contains("110043") => Ok(()),
            Err(error) => Err(error),
        }
    }

    async fn get_klines(
        &self,
        symbol: &str,
        interval: &str,
        limit: Option<u32>,
    ) -> ExchangeResult<Vec<Kline>> {
        let mapped = Self::map_interval(interval);
        let limit = limit.unwrap_or(200).clamp(1, 1000);
        let url = format!(
            "{}/v5/market/kline?category=linear&symbol={}&interval={}&limit={}",
            self.base_url, symbol, mapped, limit
        );
        let response: Value = self.client.get(url).send().await?.json().await?;
        check_ret_code(&response)?;
        let list = response["result"]["list"]
            .as_array()
            .ok_or("Bybit futures klines: missing list")?;
        let interval_ms = Self::interval_millis(interval);

        // Rows are [start, open, high, low, close, volume, turnover], newest
        // first; flip to chronological like the spot adapter.
        let mut klines: Vec<Kline> = list
            .iter()
            .filter_map(|row| row.as_array())
            .filter_map(|row| {
                let start = row.first()?.as_str()?.parse::<i64>().ok()?;
                Some(Kline {
                    open_time: start,
                    close_time: start + interval_ms,
                    open: row.get(1)?.as_str()?.parse().ok()?,
                    high: row.get(2)?.as_str()?.parse().ok()?,
                    low: row.get(3)?.as_str()?.parse().ok()?,
                    close: row.get(4)?.as_str()?.parse().ok()?,
                    volume: row.get(5)?.as_str()?.parse().ok()?,
                })
            })
            .collect();
        klines.reverse();
        Ok(klines)
    }

    async fn start_kline_websocket(
        &self,
        symbol: &str,
        timeframe: &str,
        bot_id: Uuid,
        signal_sender: broadcast::Sender<WebSocketSignal>,
    ) -> ExchangeResult<()> {
        let mapped = Self::map_interval(timeframe).to_string();
        let topic = format!("kline.{}.{}", mapped, symbol);
        let symbol = symbol.to_string();
        let timeframe = timeframe.to_string();
        let interval_ms = Self::interval_millis(&timeframe);

        tokio::spawn(async move {
            let mut pacer = ReconnectPacer::new();
            loop {
                if signal_sender.receiver_count() == 0 {
                    return;
                }
                match connect_with_retry(BYBIT_LINEAR_WS).await {
                    Ok((stream, _)) => {
                        let connected_at = tokio::time::Instant::now();
                        let (mut write, mut read) = stream.split();
                        let payload = json!({"op":"subscribe","args":[topic]});
                        if write
                            .send(Message::Text(payload.to_string().into()))
                            .await
                            .is_err()
                        {
                            pacer.session_ended(connected_at).await;
                            continue;
                        }

                        let mut ping_timer = tokio::time::interval(Duration::from_secs(20));
                        loop {
                            tokio::select! {
                                _ = ping_timer.tick() => {
                                    let ping = json!({"op": "ping"});
                                    if write.send(Message::Text(ping.to_string().into())).await.is_err() {
                                        break;
                                    }
                                }
                                message = read.next() => {
                                    match message {
                                        Some(Ok(Message::Text(text))) => {
                                            let Ok(json_msg) = serde_json::from_str::<Value>(&text) else { continue; };
                                            let Some(rows) = json_msg.get("data").and_then(|v| v.as_array()) else { continue; };
                                            for row in rows {
                                                let Some(start) = row["start"].as_i64() else { continue; };
                                                let open = row["open"].as_str().and_then(|v| v.parse().ok());
                                                let high = row["high"].as_str().and_then(|v| v.parse().ok());
                                                let low = row["low"].as_str().and_then(|v| v.parse().ok());
                                                let close = row["close"].as_str().and_then(|v| v.parse().ok());
                                                let volume = row["volume"].as_str().and_then(|v| v.parse().ok());
                                                if let (Some(open), Some(high), Some(low), Some(close), Some(volume)) =
                                                    (open, high, low, close, volume)
                                                {
                                                    let signal = WebSocketSignal {
                                                        bot_id,
                                                        symbol: symbol.clone(),
                                                        timeframe: timeframe.clone(),
                                                        kline: Kline {
                                                            open_time: start,
                                                            close_time: row["end"].as_i64().unwrap_or(start + interval_ms),
                                                            open,
                                                            high,
                                                            low,
                                                            close,
                                                            volume,
                                                        },
                                                        exchange_type: ExchangeType::BybitFutures,
                                                    };
                                                    if signal_sender.send(signal).is_err() {
                                                        return;
                                                    }
                                                }
                                            }
                                        }
                                        Some(Ok(Message::Ping(payload))) => {
                                            if write.send(Message::Pong(payload)).await.is_err() {
                                                break;
                                            }
                                        }
                                        Some(Ok(Message::Close(_))) | Some(Err(_)) | None => break,
                                        _ => {}
                                    }
                                }
                            }
                        }
                        pacer.session_ended(connected_at).await;
                    }
                    Err(_) => pacer.connect_failed().await,
                }
            }
        });

        Ok(())
    }

    async fn start_quote_websocket_batch(
        &self,
        symbols: &[String],
        signal_sender: broadcast::Sender<QuoteSignal>,
    ) -> ExchangeResult<bool> {
        if symbols.is_empty() {
            return Ok(false);
        }
        // Linear tickers push *deltas*: after the first snapshot a message may
        // carry only the fields that changed. Requiring both sides here means a
        // bid-only delta is skipped rather than being turned into a quote with
        // a zero ask, which downstream would read as an infinite spread.
        fn parse(value: &Value) -> Option<ParsedQuote> {
            let data = value.get("data")?;
            Some(ParsedQuote {
                symbol: data.get("symbol")?.as_str()?.to_string(),
                bid_price: data.get("bid1Price")?.as_str()?.parse().ok()?,
                ask_price: data.get("ask1Price")?.as_str()?.parse().ok()?,
                bid_size: data
                    .get("bid1Size")
                    .and_then(|v| v.as_str())
                    .and_then(|s| s.parse().ok())
                    .unwrap_or(Decimal::ONE),
                ask_size: data
                    .get("ask1Size")
                    .and_then(|v| v.as_str())
                    .and_then(|s| s.parse().ok())
                    .unwrap_or(Decimal::ONE),
            })
        }
        let subscribe: Vec<Value> = symbols
            .chunks(10)
            .map(|chunk| {
                let args: Vec<Value> = chunk
                    .iter()
                    .map(|s| json!(format!("tickers.{s}")))
                    .collect();
                json!({"op": "subscribe", "args": args})
            })
            .collect();
        start_combined_json_quotes(
            BYBIT_LINEAR_WS.to_string(),
            subscribe,
            WsKeepAlive::Json {
                payload: json!({"op": "ping"}),
                interval: Duration::from_secs(20),
            },
            ExchangeType::BybitFutures,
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
    fn ticker_row_maps_to_two_sided_quote() {
        let row = json!({
            "symbol": "XPLUSDT",
            "lastPrice": "0.7100",
            "bid1Price": "0.7095",
            "ask1Price": "0.7105",
            "volume24h": "1234567",
        });
        let (symbol, data) = ticker_to_market_data(&row).expect("two-sided row must map");
        assert_eq!(symbol, "XPLUSDT");
        assert_eq!(data.bid_price, dec!(0.7095));
        assert_eq!(data.ask_price, dec!(0.7105));
        assert_eq!(data.price, dec!(0.71));
    }

    #[test]
    fn one_sided_ticker_row_is_dropped() {
        // A contract quoting only a last price would otherwise enter the
        // scanner with a zero ask and read as an unbounded spread.
        let row = json!({
            "symbol": "DEADUSDT",
            "lastPrice": "1.0",
            "bid1Price": "0",
            "ask1Price": "0",
        });
        assert!(ticker_to_market_data(&row).is_none());
    }

    #[test]
    fn ret_code_zero_is_success_and_others_carry_the_message() {
        assert!(check_ret_code(&json!({"retCode": 0})).is_ok());
        let error = check_ret_code(&json!({"retCode": 110043, "retMsg": "leverage not modified"}))
            .expect_err("non-zero retCode must surface");
        assert!(error.to_string().contains("110043"));
    }
}
