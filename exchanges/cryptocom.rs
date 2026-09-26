//! Crypto.com Exchange spot, API v1, `BTC_USDT` symbol form.
//!
//! Private calls are JSON-RPC-shaped POSTs to `/{method}`. The signature is
//! HMAC-SHA256 (hex) over `method + id + api_key + param_string + nonce`, where
//! `param_string` is the params flattened with keys sorted and values appended
//! bare (arrays element by element). Every numeric param must be sent as a
//! string or the signature and the parsed value disagree.
//!
//! The market stream drops a client that doesn't answer `public/heartbeat`
//! with `public/respond-heartbeat` echoing the heartbeat's id, and rate-limits
//! requests sent in the first second of a connection - so its subscribe waits.
//!
//! A market BUY is sized by `notional` (quote), so market buys are refused.

use crate::exchanges::gate::interval_millis;
use crate::exchanges::http_client::{
    build_low_latency_client, build_patient_client, decimal_field, fmt_decimal_wire, json_decimal,
    json_or_status, parse_level_pairs,
};
use crate::exchanges::signing::hmac_sha256_hex;
use crate::exchanges::traits::*;
use crate::exchanges::websocket_manager::{
    FrameCodec, ParsedQuote, QuoteStreamSession, QuoteStreamSpec, WsKeepAlive, start_quote_stream,
};
use async_trait::async_trait;
use reqwest::Client;
use rust_decimal::Decimal;
use serde_json::{Value, json};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;
use tokio::sync::{OnceCell, broadcast};
use uuid::Uuid;

const CDC_REST: &str = "https://api.crypto.com/exchange/v1";
const CDC_WS: &str = "wss://stream.crypto.com/exchange/v1/market";

pub struct CryptoComExchange {
    client: Client,
    api_key: String,
    secret_key: String,
    base_url: String,
    request_id: AtomicU64,
    /// `get-instruments` is ~500 KB for the whole venue; fetch it once per
    /// adapter rather than once per symbol at startup.
    instruments: OnceCell<Value>,
}

fn cdc_check(response: Value) -> ExchangeResult<Value> {
    match response.get("code").and_then(Value::as_i64) {
        Some(0) => Ok(response),
        code => Err(format!(
            "Crypto.com error {}: {}",
            code.map(|c| c.to_string()).unwrap_or_default(),
            response.get("message").and_then(Value::as_str).unwrap_or("")
        )
        .into()),
    }
}

/// Flatten params the way Crypto.com's signer does: keys sorted, each key
/// followed by its value; nested objects recurse, arrays contribute each
/// element in order, null becomes `"null"`.
fn param_string(value: &Value) -> String {
    match value {
        Value::Object(map) => {
            let mut keys: Vec<&String> = map.keys().collect();
            keys.sort();
            keys.into_iter()
                .map(|key| format!("{key}{}", param_value(&map[key])))
                .collect()
        }
        other => param_value(other),
    }
}

fn param_value(value: &Value) -> String {
    match value {
        Value::Null => "null".to_string(),
        Value::String(s) => s.clone(),
        Value::Array(items) => items.iter().map(param_string).collect(),
        Value::Object(_) => param_string(value),
        other => other.to_string(),
    }
}

impl CryptoComExchange {
    pub fn new(api_key: String, secret_key: String) -> Self {
        Self {
            client: build_low_latency_client(),
            api_key,
            secret_key,
            base_url: crate::latency::resolve_cex_base_url("cryptocom", CDC_REST),
            request_id: AtomicU64::new(1),
            instruments: OnceCell::new(),
        }
    }

    async fn public_get(&self, method_and_query: &str) -> ExchangeResult<Value> {
        let url = format!("{}/{}", self.base_url, method_and_query);
        cdc_check(json_or_status(self.client.get(url).send().await?).await?)
    }

    /// The ~530 KB instrument list, on a client whose deadline doesn't cut a
    /// large body off mid-read the way the 2 s low-latency one can.
    async fn fetch_instruments(&self) -> ExchangeResult<Value> {
        let url = format!("{}/public/get-instruments", self.base_url);
        cdc_check(json_or_status(build_patient_client().get(url).send().await?).await?)
    }

    async fn private(&self, method: &str, params: Value) -> ExchangeResult<Value> {
        let id = self.request_id.fetch_add(1, Ordering::Relaxed);
        let nonce = chrono::Utc::now().timestamp_millis();
        let signature = hmac_sha256_hex(
            &self.secret_key,
            &format!("{method}{id}{}{}{nonce}", self.api_key, param_string(&params)),
        );
        let body = json!({
            "id": id,
            "method": method,
            "api_key": self.api_key,
            "params": params,
            "nonce": nonce,
            "sig": signature,
        });
        let response = self
            .client
            .post(format!("{}/{method}", self.base_url))
            .header("Content-Type", "application/json")
            .body(body.to_string())
            .send()
            .await?;
        cdc_check(json_or_status(response).await?)
    }

    async fn instrument(&self, symbol: &str) -> ExchangeResult<Value> {
        let all = self
            .instruments
            .get_or_try_init(|| async { self.fetch_instruments().await })
            .await?;
        all["result"]["data"]
            .as_array()
            .and_then(|rows| rows.iter().find(|row| row["symbol"].as_str() == Some(symbol)))
            .cloned()
            .ok_or_else(|| format!("Crypto.com: unknown instrument {symbol}").into())
    }

    fn map_interval(interval: &str) -> &'static str {
        match interval {
            "1m" => "1m",
            "5m" => "5m",
            "15m" => "15m",
            "30m" => "30m",
            "1h" => "1h",
            "4h" => "4h",
            "6h" => "6h",
            "12h" => "12h",
            "1d" => "1D",
            "1w" => "7D",
            _ => "1m",
        }
    }
}

fn cdc_order(value: &Value, symbol: &str, order_id: &str) -> OrderResponse {
    let filled = decimal_field(value, "cumulative_quantity");
    let status = match value["status"].as_str().unwrap_or("") {
        "FILLED" => OrderStatus::Filled,
        "CANCELED" | "EXPIRED" => OrderStatus::Canceled,
        "REJECTED" => OrderStatus::Rejected,
        "NEW" | "ACTIVE" | "PENDING" if filled > Decimal::ZERO => OrderStatus::PartiallyFilled,
        "NEW" | "ACTIVE" | "PENDING" => OrderStatus::New,
        other => {
            tracing::warn!(target: "cryptocom", status = other, "unknown Crypto.com order status; treating as New");
            OrderStatus::New
        }
    };
    let average = decimal_field(value, "avg_price");
    OrderResponse {
        id: order_id.to_string(),
        symbol: symbol.to_string(),
        side: match value["side"].as_str() {
            Some("SELL") => OrderSide::Sell,
            _ => OrderSide::Buy,
        },
        quantity: decimal_field(value, "quantity"),
        filled_quantity: filled,
        price: if average > Decimal::ZERO {
            average
        } else {
            decimal_field(value, "limit_price")
        },
        status,
        created_at: chrono::Utc::now(),
    }
}

struct CryptoComSession;

impl QuoteStreamSession for CryptoComSession {
    fn on_frame(&mut self, frame: &str, replies: &mut Vec<String>) -> Vec<ParsedQuote> {
        let Ok(value) = serde_json::from_str::<Value>(frame) else {
            return Vec::new();
        };
        if value.get("method").and_then(Value::as_str) == Some("public/heartbeat") {
            replies.push(
                json!({"id": value.get("id").cloned().unwrap_or(Value::Null),
                       "method": "public/respond-heartbeat"})
                .to_string(),
            );
            return Vec::new();
        }
        let Some(result) = value.get("result") else {
            return Vec::new();
        };
        if result.get("channel").and_then(Value::as_str) != Some("ticker") {
            return Vec::new();
        }
        result["data"]
            .as_array()
            .map(|rows| {
                rows.iter()
                    .filter_map(|row| {
                        Some(ParsedQuote {
                            symbol: row.get("i")?.as_str()?.to_string(),
                            bid_price: json_decimal(row.get("b")?)?,
                            ask_price: json_decimal(row.get("k")?)?,
                            bid_size: row.get("bs").and_then(json_decimal).unwrap_or(Decimal::ONE),
                            ask_size: row.get("ks").and_then(json_decimal).unwrap_or(Decimal::ONE),
                        })
                    })
                    .collect()
            })
            .unwrap_or_default()
    }
}

#[async_trait]
impl Exchange for CryptoComExchange {
    fn get_type(&self) -> ExchangeType {
        ExchangeType::CryptoCom
    }

    async fn get_symbols(&self) -> ExchangeResult<Vec<String>> {
        let response = self.fetch_instruments().await?;
        Ok(response["result"]["data"]
            .as_array()
            .map(|rows| {
                rows.iter()
                    .filter(|row| row["inst_type"].as_str() == Some("CCY_PAIR"))
                    .filter(|row| row["tradable"].as_bool().unwrap_or(false))
                    .filter_map(|row| row["symbol"].as_str().map(str::to_string))
                    .collect()
            })
            .unwrap_or_default())
    }

    async fn get_symbol_filters(
        &self,
        symbol: &str,
    ) -> ExchangeResult<crate::venue_filters::SymbolFilters> {
        let entry = self.instrument(symbol).await?;
        let step = |key: &str| -> ExchangeResult<Decimal> {
            json_decimal(&entry[key]).ok_or_else(|| format!("Crypto.com {symbol}: missing {key}").into())
        };
        let price_tick = step("price_tick_size")?;
        let quantity_tick = step("qty_tick_size")?;
        Ok(crate::venue_filters::SymbolFilters {
            quantity_scale: crate::venue_filters::step_to_scale(quantity_tick)
                .ok_or_else(|| format!("Crypto.com {symbol}: invalid qty_tick_size"))?,
            price_scale: crate::venue_filters::step_to_scale(price_tick)
                .ok_or_else(|| format!("Crypto.com {symbol}: invalid price_tick_size"))?,
            min_notional: None,
            // The smallest order is one quantity tick.
            min_qty: Some(quantity_tick),
        })
    }

    async fn get_market_data(&self, symbol: &str) -> ExchangeResult<MarketData> {
        let response = self
            .public_get(&format!("public/get-tickers?instrument_name={symbol}"))
            .await?;
        let ticker = response["result"]["data"]
            .as_array()
            .and_then(|rows| rows.first())
            .ok_or_else(|| format!("Crypto.com ticker: no data for {symbol}"))?;
        // `a` is the LAST price here (not the ask); the ask is `k`.
        Ok(MarketData {
            symbol: symbol.to_string(),
            price: decimal_field(ticker, "a"),
            bid_price: decimal_field(ticker, "b"),
            ask_price: decimal_field(ticker, "k"),
            volume: decimal_field(ticker, "v"),
            timestamp: chrono::Utc::now(),
        })
    }

    fn supports_order_book(&self) -> bool {
        true
    }

    async fn get_order_book(&self, symbol: &str, depth: u32) -> ExchangeResult<OrderBookData> {
        let depth = depth.clamp(1, 50);
        let response = self
            .public_get(&format!(
                "public/get-book?instrument_name={symbol}&depth={depth}"
            ))
            .await?;
        let book = &response["result"]["data"][0];
        Ok(OrderBookData {
            symbol: symbol.to_string(),
            bids: parse_level_pairs(&book["bids"]),
            asks: parse_level_pairs(&book["asks"]),
        })
    }

    async fn place_order(&self, order: OrderRequest) -> ExchangeResult<OrderResponse> {
        let mut params = json!({
            "instrument_name": order.symbol,
            "side": match order.side { OrderSide::Buy => "BUY", OrderSide::Sell => "SELL" },
            "quantity": fmt_decimal_wire(order.quantity),
        });
        match order.order_type {
            OrderType::Market => {
                if matches!(order.side, OrderSide::Buy) {
                    return Err("Crypto.com sizes market BUY orders by quote notional; the engine \
                                sizes in base units, so use a limit IOC order instead"
                        .into());
                }
                params["type"] = json!("MARKET");
            }
            OrderType::Limit => {
                let price = order.price.ok_or("Crypto.com: limit orders require a price")?;
                params["type"] = json!("LIMIT");
                params["price"] = json!(fmt_decimal_wire(price));
                match order.time_in_force {
                    Some(TimeInForce::IOC) => {
                        params["time_in_force"] = json!("IMMEDIATE_OR_CANCEL")
                    }
                    Some(TimeInForce::FOK) => params["time_in_force"] = json!("FILL_OR_KILL"),
                    Some(TimeInForce::PostOnly) => params["exec_inst"] = json!(["POST_ONLY"]),
                    _ => params["time_in_force"] = json!("GOOD_TILL_CANCEL"),
                }
            }
            _ => return Err("Crypto.com: only market and limit orders are wired".into()),
        }
        let response = self.private("private/create-order", params).await?;
        let order_id = response["result"]["order_id"]
            .as_str()
            .map(str::to_string)
            .or_else(|| response["result"]["order_id"].as_i64().map(|id| id.to_string()))
            .ok_or("Crypto.com create-order: missing order_id")?;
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

    async fn cancel_order(&self, _symbol: &str, order_id: &str) -> ExchangeResult<()> {
        self.private("private/cancel-order", json!({ "order_id": order_id }))
            .await?;
        Ok(())
    }

    async fn get_order(&self, symbol: &str, order_id: &str) -> ExchangeResult<OrderResponse> {
        let response = self
            .private("private/get-order-detail", json!({ "order_id": order_id }))
            .await?;
        Ok(cdc_order(&response["result"], symbol, order_id))
    }

    async fn get_balances(&self) -> ExchangeResult<Vec<AccountBalance>> {
        let response = self.private("private/user-balance", json!({})).await?;
        Ok(response["result"]["data"][0]["position_balances"]
            .as_array()
            .map(|rows| {
                rows.iter()
                    .filter_map(|row| {
                        let total = decimal_field(row, "quantity");
                        let reserved = decimal_field(row, "reserved_qty");
                        Some(AccountBalance {
                            asset: row["instrument_name"].as_str()?.to_string(),
                            free: (total - reserved).max(Decimal::ZERO),
                            locked: reserved,
                        })
                    })
                    .collect()
            })
            .unwrap_or_default())
    }

    async fn get_positions(&self) -> ExchangeResult<Vec<Position>> {
        Err("Crypto.com positions not supported for spot".into())
    }

    async fn set_leverage(&self, _symbol: &str, _leverage: u32) -> ExchangeResult<()> {
        Err("Crypto.com leverage not supported for spot".into())
    }

    async fn get_klines(
        &self,
        symbol: &str,
        interval: &str,
        limit: Option<u32>,
    ) -> ExchangeResult<Vec<Kline>> {
        let response = self
            .public_get(&format!(
                "public/get-candlestick?instrument_name={symbol}&timeframe={}&count={}",
                Self::map_interval(interval),
                limit.unwrap_or(200).clamp(1, 300)
            ))
            .await?;
        let interval_ms = interval_millis(interval);
        let mut klines: Vec<Kline> = response["result"]["data"]
            .as_array()
            .map(|rows| {
                rows.iter()
                    .filter_map(|row| {
                        let open_time = row["t"].as_i64()?;
                        Some(Kline {
                            open_time,
                            close_time: open_time + interval_ms,
                            open: json_decimal(&row["o"])?,
                            high: json_decimal(&row["h"])?,
                            low: json_decimal(&row["l"])?,
                            close: json_decimal(&row["c"])?,
                            volume: json_decimal(&row["v"])?,
                        })
                    })
                    .collect()
            })
            .unwrap_or_default();
        klines.sort_by_key(|k| k.open_time);
        Ok(klines)
    }

    async fn start_kline_websocket(
        &self,
        _symbol: &str,
        _timeframe: &str,
        _bot_id: Uuid,
        _signal_sender: broadcast::Sender<WebSocketSignal>,
    ) -> ExchangeResult<()> {
        Err("Crypto.com kline websocket not implemented; klines come from REST".into())
    }

    async fn start_quote_websocket(
        &self,
        symbol: &str,
        signal_sender: broadcast::Sender<QuoteSignal>,
    ) -> ExchangeResult<()> {
        self.start_quote_websocket_batch(&[symbol.to_string()], signal_sender)
            .await
            .map(|_| ())
    }

    async fn start_quote_websocket_batch(
        &self,
        symbols: &[String],
        signal_sender: broadcast::Sender<QuoteSignal>,
    ) -> ExchangeResult<bool> {
        if symbols.is_empty() {
            return Ok(false);
        }
        for chunk in symbols.chunks(100) {
            let channels: Vec<String> = chunk.iter().map(|s| format!("ticker.{s}")).collect();
            start_quote_stream(
                QuoteStreamSpec {
                    url: CDC_WS.to_string(),
                    subscribe: vec![json!({
                        "id": 1,
                        "method": "subscribe",
                        "params": {"channels": channels},
                        "nonce": chrono::Utc::now().timestamp_millis(),
                    })
                    .to_string()],
                    subscribe_delay: Duration::from_secs(1),
                    keep_alive: WsKeepAlive::Frame {
                        interval: Duration::from_secs(20),
                    },
                    codec: FrameCodec::Text,
                    exchange_type: ExchangeType::CryptoCom,
                },
                || CryptoComSession,
                signal_sender.clone(),
            );
        }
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
    fn param_string_sorts_keys_and_flattens_arrays() {
        let params = json!({
            "side": "BUY",
            "instrument_name": "BTC_USDT",
            "exec_inst": ["POST_ONLY"],
            "quantity": "0.01",
        });
        assert_eq!(
            param_string(&params),
            "exec_instPOST_ONLYinstrument_nameBTC_USDTquantity0.01sideBUY"
        );
        assert_eq!(param_string(&json!({})), "");
    }

    #[test]
    fn heartbeat_is_answered_with_its_id() {
        let mut replies = Vec::new();
        let quotes = CryptoComSession.on_frame(
            r#"{"id":1587523073344,"method":"public/heartbeat","code":0}"#,
            &mut replies,
        );
        assert!(quotes.is_empty());
        let reply: Value = serde_json::from_str(&replies[0]).unwrap();
        assert_eq!(reply["id"], json!(1587523073344i64));
        assert_eq!(reply["method"], "public/respond-heartbeat");
    }

    #[test]
    fn ticker_push_parses_bid_and_ask_not_last() {
        let quotes = CryptoComSession.on_frame(
            r#"{"id":-1,"method":"subscribe","code":0,"result":{"instrument_name":"BTC_USDT","subscription":"ticker.BTC_USDT","channel":"ticker","data":[{"h":"77969.91","l":"76450.30","a":"76988.22","c":"-0.0100","b":"76988.22","bs":"0.01949","k":"76988.23","ks":"0.21540","i":"BTC_USDT","v":"2528.5305","t":1789129464084}]}}"#,
            &mut Vec::new(),
        );
        assert_eq!(quotes.len(), 1);
        assert_eq!(quotes[0].symbol, "BTC_USDT");
        assert_eq!(quotes[0].ask_price, dec!(76988.23));
        assert_eq!(quotes[0].bid_size, dec!(0.01949));
    }
}
