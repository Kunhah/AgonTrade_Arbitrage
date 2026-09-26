//! BingX spot, `BTC-USDT` symbol form.
//!
//! Signing is Binance-shaped: the request parameters plus `timestamp` form a
//! query string, HMAC-SHA256'd (hex) into `signature`, with the key in
//! `X-BX-APIKEY`. Parameters travel in the query string for POSTs too.
//!
//! The market WebSocket is gzip-compressed, and BingX pings inside the
//! compression - either the text `Ping` (answered `Pong`) or a JSON
//! `{"ping": id, "time": ...}` (answered with `pong` and the same id).
//!
//! The depth endpoint returns asks *descending*; they are re-sorted so the
//! best ask comes first like every other venue.

use crate::exchanges::gate::interval_millis;
use crate::exchanges::http_client::{
    build_low_latency_client, decimal_field, fmt_decimal_wire, json_decimal, json_or_status,
    parse_level_pairs,
};
use crate::exchanges::signing::{hmac_sha256_hex, sorted_query};
use crate::exchanges::traits::*;
use crate::exchanges::websocket_manager::{
    FrameCodec, ParsedQuote, QuoteStreamSession, QuoteStreamSpec, WsKeepAlive, start_quote_stream,
};
use async_trait::async_trait;
use reqwest::{Client, Method};
use rust_decimal::Decimal;
use serde_json::{Value, json};
use std::time::Duration;
use tokio::sync::broadcast;
use uuid::Uuid;

const BINGX_REST: &str = "https://open-api.bingx.com";
const BINGX_WS: &str = "wss://open-api-ws.bingx.com/market";

pub struct BingXExchange {
    client: Client,
    api_key: String,
    secret_key: String,
    base_url: String,
}

fn bingx_check(response: Value) -> ExchangeResult<Value> {
    match response.get("code").and_then(Value::as_i64) {
        Some(0) => Ok(response),
        code => Err(format!(
            "BingX error {}: {}",
            code.map(|c| c.to_string()).unwrap_or_default(),
            response.get("msg").and_then(Value::as_str).unwrap_or("")
        )
        .into()),
    }
}

impl BingXExchange {
    pub fn new(api_key: String, secret_key: String) -> Self {
        Self {
            client: build_low_latency_client(),
            api_key,
            secret_key,
            base_url: crate::latency::resolve_cex_base_url("bingx", BINGX_REST),
        }
    }

    async fn public_get(&self, path_and_query: &str) -> ExchangeResult<Value> {
        let url = format!("{}{}", self.base_url, path_and_query);
        bingx_check(json_or_status(self.client.get(url).send().await?).await?)
    }

    async fn signed(
        &self,
        method: Method,
        path: &str,
        params: &[(&str, String)],
    ) -> ExchangeResult<Value> {
        let mut all: Vec<(&str, String)> = params.to_vec();
        all.push(("timestamp", chrono::Utc::now().timestamp_millis().to_string()));
        let query = sorted_query(&all);
        let signature = hmac_sha256_hex(&self.secret_key, &query);
        let url = format!("{}{}?{}&signature={}", self.base_url, path, query, signature);
        let response = self
            .client
            .request(method, url)
            .header("X-BX-APIKEY", &self.api_key)
            .send()
            .await?;
        bingx_check(json_or_status(response).await?)
    }

    fn map_interval(interval: &str) -> &'static str {
        match interval {
            "1m" => "1m",
            "3m" => "3m",
            "5m" => "5m",
            "15m" => "15m",
            "30m" => "30m",
            "1h" => "1h",
            "2h" => "2h",
            "4h" => "4h",
            "8h" => "8h",
            "12h" => "12h",
            "1d" => "1d",
            "1w" => "1w",
            _ => "1m",
        }
    }
}

fn bingx_order(data: &Value, symbol: &str, fallback_id: &str) -> OrderResponse {
    let filled = decimal_field(data, "executedQty");
    let quote_filled = decimal_field(data, "cummulativeQuoteQty");
    let status = match data["status"].as_str().unwrap_or("") {
        "FILLED" => OrderStatus::Filled,
        "PARTIALLY_FILLED" => OrderStatus::PartiallyFilled,
        "CANCELED" | "CANCELLED" => OrderStatus::Canceled,
        "FAILED" => OrderStatus::Rejected,
        "NEW" | "PENDING" => OrderStatus::New,
        other => {
            tracing::warn!(target: "bingx", status = other, "unknown BingX order status; treating as New");
            OrderStatus::New
        }
    };
    OrderResponse {
        id: data["orderId"]
            .as_i64()
            .map(|id| id.to_string())
            .or_else(|| data["orderId"].as_str().map(str::to_string))
            .unwrap_or_else(|| fallback_id.to_string()),
        symbol: symbol.to_string(),
        side: match data["side"].as_str() {
            Some("SELL") => OrderSide::Sell,
            _ => OrderSide::Buy,
        },
        quantity: decimal_field(data, "origQty"),
        filled_quantity: filled,
        price: if filled > Decimal::ZERO && quote_filled > Decimal::ZERO {
            quote_filled / filled
        } else {
            decimal_field(data, "price")
        },
        status,
        created_at: chrono::Utc::now(),
    }
}

struct BingXSession;

impl QuoteStreamSession for BingXSession {
    fn on_frame(&mut self, frame: &str, replies: &mut Vec<String>) -> Vec<ParsedQuote> {
        if frame == "Ping" {
            replies.push("Pong".to_string());
            return Vec::new();
        }
        let Ok(value) = serde_json::from_str::<Value>(frame) else {
            return Vec::new();
        };
        if let Some(ping) = value.get("ping") {
            replies.push(
                json!({"pong": ping, "time": value.get("time").cloned().unwrap_or(Value::Null)})
                    .to_string(),
            );
            return Vec::new();
        }
        let is_book_ticker = value
            .get("dataType")
            .and_then(Value::as_str)
            .is_some_and(|t| t.ends_with("@bookTicker"));
        if !is_book_ticker {
            return Vec::new();
        }
        let Some(data) = value.get("data") else {
            return Vec::new();
        };
        let quote = (|| {
            Some(ParsedQuote {
                symbol: data.get("s")?.as_str()?.to_string(),
                bid_price: json_decimal(data.get("b")?)?,
                ask_price: json_decimal(data.get("a")?)?,
                bid_size: data.get("B").and_then(json_decimal).unwrap_or(Decimal::ONE),
                ask_size: data.get("A").and_then(json_decimal).unwrap_or(Decimal::ONE),
            })
        })();
        quote.into_iter().collect()
    }
}

#[async_trait]
impl Exchange for BingXExchange {
    fn get_type(&self) -> ExchangeType {
        ExchangeType::BingX
    }

    async fn get_symbols(&self) -> ExchangeResult<Vec<String>> {
        let response = self.public_get("/openApi/spot/v1/common/symbols").await?;
        Ok(response["data"]["symbols"]
            .as_array()
            .map(|rows| {
                rows.iter()
                    .filter(|row| row["status"].as_i64() == Some(1))
                    .filter_map(|row| row["symbol"].as_str().map(str::to_string))
                    .collect()
            })
            .unwrap_or_default())
    }

    async fn get_symbol_filters(
        &self,
        symbol: &str,
    ) -> ExchangeResult<crate::venue_filters::SymbolFilters> {
        let response = self
            .public_get(&format!("/openApi/spot/v1/common/symbols?symbol={symbol}"))
            .await?;
        let entry = response["data"]["symbols"]
            .as_array()
            .and_then(|rows| rows.first())
            .ok_or_else(|| format!("BingX {symbol}: no symbol entry"))?;
        let step = |key: &str| -> ExchangeResult<u32> {
            json_decimal(&entry[key])
                .and_then(crate::venue_filters::step_to_scale)
                .ok_or_else(|| format!("BingX {symbol}: missing/invalid {key}").into())
        };
        Ok(crate::venue_filters::SymbolFilters {
            quantity_scale: step("stepSize")?,
            price_scale: step("tickSize")?,
            min_notional: json_decimal(&entry["minNotional"]),
            min_qty: json_decimal(&entry["minQty"]),
        })
    }

    async fn get_market_data(&self, symbol: &str) -> ExchangeResult<MarketData> {
        let response = self
            .public_get(&format!(
                "/openApi/spot/v1/ticker/24hr?symbol={symbol}&timestamp={}",
                chrono::Utc::now().timestamp_millis()
            ))
            .await?;
        let ticker = response["data"]
            .as_array()
            .and_then(|rows| rows.first())
            .ok_or_else(|| format!("BingX ticker: no data for {symbol}"))?;
        Ok(MarketData {
            symbol: symbol.to_string(),
            price: decimal_field(ticker, "lastPrice"),
            bid_price: decimal_field(ticker, "bidPrice"),
            ask_price: decimal_field(ticker, "askPrice"),
            volume: decimal_field(ticker, "volume"),
            timestamp: chrono::Utc::now(),
        })
    }

    fn supports_order_book(&self) -> bool {
        true
    }

    async fn get_order_book(&self, symbol: &str, depth: u32) -> ExchangeResult<OrderBookData> {
        let limit = depth.clamp(1, 100);
        let response = self
            .public_get(&format!(
                "/openApi/spot/v1/market/depth?symbol={symbol}&limit={limit}"
            ))
            .await?;
        let mut bids = parse_level_pairs(&response["data"]["bids"]);
        let mut asks = parse_level_pairs(&response["data"]["asks"]);
        bids.sort_by(|a, b| b.0.cmp(&a.0));
        asks.sort_by(|a, b| a.0.cmp(&b.0));
        Ok(OrderBookData {
            symbol: symbol.to_string(),
            bids,
            asks,
        })
    }

    async fn place_order(&self, order: OrderRequest) -> ExchangeResult<OrderResponse> {
        let mut params = vec![
            ("symbol", order.symbol.clone()),
            (
                "side",
                match order.side {
                    OrderSide::Buy => "BUY",
                    OrderSide::Sell => "SELL",
                }
                .to_string(),
            ),
            ("quantity", fmt_decimal_wire(order.quantity)),
        ];
        match order.order_type {
            OrderType::Market => params.push(("type", "MARKET".to_string())),
            OrderType::Limit => {
                let price = order.price.ok_or("BingX: limit orders require a price")?;
                params.push(("type", "LIMIT".to_string()));
                params.push(("price", fmt_decimal_wire(price)));
                params.push((
                    "timeInForce",
                    match order.time_in_force {
                        Some(TimeInForce::IOC) => "IOC",
                        Some(TimeInForce::FOK) => "FOK",
                        Some(TimeInForce::PostOnly) => "PostOnly",
                        _ => "GTC",
                    }
                    .to_string(),
                ));
            }
            _ => return Err("BingX: only market and limit orders are wired".into()),
        }
        let response = self
            .signed(Method::POST, "/openApi/spot/v1/trade/order", &params)
            .await?;
        Ok(bingx_order(&response["data"], &order.symbol, ""))
    }

    async fn cancel_order(&self, symbol: &str, order_id: &str) -> ExchangeResult<()> {
        self.signed(
            Method::POST,
            "/openApi/spot/v1/trade/cancel",
            &[("symbol", symbol.to_string()), ("orderId", order_id.to_string())],
        )
        .await?;
        Ok(())
    }

    async fn get_order(&self, symbol: &str, order_id: &str) -> ExchangeResult<OrderResponse> {
        let response = self
            .signed(
                Method::GET,
                "/openApi/spot/v1/trade/query",
                &[("symbol", symbol.to_string()), ("orderId", order_id.to_string())],
            )
            .await?;
        Ok(bingx_order(&response["data"], symbol, order_id))
    }

    async fn get_balances(&self) -> ExchangeResult<Vec<AccountBalance>> {
        let response = self
            .signed(Method::GET, "/openApi/spot/v1/account/balance", &[])
            .await?;
        Ok(response["data"]["balances"]
            .as_array()
            .map(|rows| {
                rows.iter()
                    .filter_map(|row| {
                        Some(AccountBalance {
                            asset: row["asset"].as_str()?.to_string(),
                            free: decimal_field(row, "free"),
                            locked: decimal_field(row, "locked"),
                        })
                    })
                    .collect()
            })
            .unwrap_or_default())
    }

    async fn get_positions(&self) -> ExchangeResult<Vec<Position>> {
        Err("BingX positions not supported for spot".into())
    }

    async fn set_leverage(&self, _symbol: &str, _leverage: u32) -> ExchangeResult<()> {
        Err("BingX leverage not supported for spot".into())
    }

    async fn get_klines(
        &self,
        symbol: &str,
        interval: &str,
        limit: Option<u32>,
    ) -> ExchangeResult<Vec<Kline>> {
        let response = self
            .public_get(&format!(
                "/openApi/spot/v2/market/kline?symbol={symbol}&interval={}&limit={}",
                Self::map_interval(interval),
                limit.unwrap_or(200).clamp(1, 1000)
            ))
            .await?;
        let interval_ms = interval_millis(interval);
        // `[open_ms, open, high, low, close, volume, close_ms, quote_volume]`,
        // newest first.
        let mut klines: Vec<Kline> = response["data"]
            .as_array()
            .map(|rows| {
                rows.iter()
                    .filter_map(|row| {
                        let open_time = row.get(0)?.as_i64()?;
                        Some(Kline {
                            open_time,
                            close_time: open_time + interval_ms,
                            open: json_decimal(row.get(1)?)?,
                            high: json_decimal(row.get(2)?)?,
                            low: json_decimal(row.get(3)?)?,
                            close: json_decimal(row.get(4)?)?,
                            volume: json_decimal(row.get(5)?)?,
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
        Err("BingX kline websocket not implemented; klines come from REST".into())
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
            start_quote_stream(
                QuoteStreamSpec {
                    url: BINGX_WS.to_string(),
                    subscribe: chunk
                        .iter()
                        .map(|s| {
                            json!({"id": Uuid::new_v4().to_string(), "reqType": "sub",
                                   "dataType": format!("{s}@bookTicker")})
                            .to_string()
                        })
                        .collect(),
                    subscribe_delay: Duration::ZERO,
                    keep_alive: WsKeepAlive::Frame {
                        interval: Duration::from_secs(20),
                    },
                    codec: FrameCodec::Gzip,
                    exchange_type: ExchangeType::BingX,
                },
                || BingXSession,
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
    fn text_and_json_pings_are_both_answered() {
        let mut replies = Vec::new();
        assert!(BingXSession.on_frame("Ping", &mut replies).is_empty());
        assert!(BingXSession
            .on_frame(r#"{"ping":"abc","time":"2026-09-11T10:00:00.000+0800"}"#, &mut replies)
            .is_empty());
        assert_eq!(replies[0], "Pong");
        let pong: Value = serde_json::from_str(&replies[1]).unwrap();
        assert_eq!(pong["pong"], "abc");
    }

    #[test]
    fn book_ticker_parses_from_a_live_frame() {
        let quotes = BingXSession.on_frame(
            r#"{"code":0,"data":{"A":"0.001948","B":"0.005454","E":1789129464034,"a":"76988.62","b":"76988.60","e":"bookTicker","s":"BTC-USDT"},"dataType":"BTC-USDT@bookTicker","success":true,"timestamp":1789129464034}"#,
            &mut Vec::new(),
        );
        assert_eq!(quotes.len(), 1);
        assert_eq!(quotes[0].symbol, "BTC-USDT");
        assert_eq!(quotes[0].bid_price, dec!(76988.60));
        assert_eq!(quotes[0].ask_size, dec!(0.001948));
    }

    #[test]
    fn average_price_comes_from_quote_filled() {
        let order = bingx_order(
            &json!({"orderId": 1789129464034123i64, "side": "BUY", "origQty": "2",
                    "executedQty": "1", "cummulativeQuoteQty": "99.5", "price": "100",
                    "status": "PARTIALLY_FILLED"}),
            "BTC-USDT",
            "",
        );
        assert_eq!(order.id, "1789129464034123");
        assert_eq!(order.price, dec!(99.5));
        assert!(matches!(order.status, OrderStatus::PartiallyFilled));
    }
}
