//! XT.com spot, REST API v4, lowercase `btc_usdt` symbol form.
//!
//! Signing per XT's "Signature generation" page: header string
//! `X = validate-algorithms=HmacSHA256&validate-appkey=..&validate-recvwindow=..&validate-timestamp=..`
//! (keys in alphabetical order), data string `Y = #METHOD#path[#query][#body]`
//! (empty parts omitted, query sorted), `signature = hex(HMAC-SHA256(X + Y))`.
//! Success is `rc: 0`.
//!
//! A market BUY is sized by `quoteQty`, so market buys are refused. Post-only
//! is the `GTX` time-in-force.

use crate::exchanges::gate::interval_millis;
use crate::exchanges::http_client::{
    build_low_latency_client, build_patient_client, decimal_field, fmt_decimal_wire, json_decimal,
    json_or_status, parse_level_pairs,
};
use crate::exchanges::signing::{hmac_sha256_hex, sorted_query};
use crate::exchanges::traits::*;
use crate::exchanges::websocket_manager::{ParsedQuote, WsKeepAlive, start_combined_json_quotes};
use async_trait::async_trait;
use reqwest::{Client, Method};
use rust_decimal::Decimal;
use serde_json::{Value, json};
use std::time::Duration;
use tokio::sync::broadcast;
use uuid::Uuid;

const XT_REST: &str = "https://sapi.xt.com";
const XT_WS: &str = "wss://stream.xt.com/public";
const RECV_WINDOW_MS: &str = "5000";

pub struct XtExchange {
    client: Client,
    meta_client: Client,
    api_key: String,
    secret_key: String,
    base_url: String,
}

fn xt_check(response: Value) -> ExchangeResult<Value> {
    match response.get("rc").and_then(Value::as_i64) {
        Some(0) => Ok(response),
        _ => Err(format!(
            "XT error {}: {}",
            response.get("mc").and_then(Value::as_str).unwrap_or("?"),
            response.get("ma").map(Value::to_string).unwrap_or_default()
        )
        .into()),
    }
}

fn xt_sign_string(
    api_key: &str,
    timestamp: &str,
    method: &str,
    path: &str,
    query: &str,
    body: &str,
) -> String {
    let mut original = format!(
        "validate-algorithms=HmacSHA256&validate-appkey={api_key}\
         &validate-recvwindow={RECV_WINDOW_MS}&validate-timestamp={timestamp}#{method}#{path}"
    );
    if !query.is_empty() {
        original.push('#');
        original.push_str(query);
    }
    if !body.is_empty() {
        original.push('#');
        original.push_str(body);
    }
    original
}

impl XtExchange {
    pub fn new(api_key: String, secret_key: String) -> Self {
        Self {
            client: build_low_latency_client(),
            meta_client: build_patient_client(),
            api_key,
            secret_key,
            base_url: crate::latency::resolve_cex_base_url("xt", XT_REST),
        }
    }

    async fn public_get(&self, path_and_query: &str) -> ExchangeResult<Value> {
        let url = format!("{}{}", self.base_url, path_and_query);
        xt_check(json_or_status(self.client.get(url).send().await?).await?)
    }

    /// Startup metadata and candles. The unfiltered symbol list is ~1.2 MB and
    /// took ~1.8 s to download (measured 2026-09-11) - right at the low-latency
    /// client's 2 s ceiling, which cuts the body off mid-read and surfaces as
    /// a decode error.
    async fn meta_get(&self, path_and_query: &str) -> ExchangeResult<Value> {
        let url = format!("{}{}", self.base_url, path_and_query);
        xt_check(json_or_status(self.meta_client.get(url).send().await?).await?)
    }

    async fn signed(
        &self,
        method: Method,
        path: &str,
        query: &[(&str, String)],
        body: Option<&Value>,
    ) -> ExchangeResult<Value> {
        let body_str = body.map(Value::to_string).unwrap_or_default();
        let query_str = sorted_query(query);
        let timestamp = chrono::Utc::now().timestamp_millis().to_string();
        let signature = hmac_sha256_hex(
            &self.secret_key,
            &xt_sign_string(
                &self.api_key,
                &timestamp,
                method.as_str(),
                path,
                &query_str,
                &body_str,
            ),
        );
        let url = if query_str.is_empty() {
            format!("{}{}", self.base_url, path)
        } else {
            format!("{}{}?{}", self.base_url, path, query_str)
        };
        let mut request = self
            .client
            .request(method, url)
            .header("validate-algorithms", "HmacSHA256")
            .header("validate-appkey", &self.api_key)
            .header("validate-recvwindow", RECV_WINDOW_MS)
            .header("validate-timestamp", timestamp)
            .header("validate-signature", signature)
            .header("Content-Type", "application/json");
        if !body_str.is_empty() {
            request = request.body(body_str);
        }
        xt_check(json_or_status(request.send().await?).await?)
    }
}

fn xt_order(value: &Value, symbol: &str, order_id: &str) -> OrderResponse {
    let filled = decimal_field(value, "executedQty");
    let status = match value["state"].as_str().unwrap_or("") {
        "FILLED" => OrderStatus::Filled,
        "PARTIALLY_FILLED" => OrderStatus::PartiallyFilled,
        "CANCELED" | "EXPIRED" => OrderStatus::Canceled,
        "REJECTED" => OrderStatus::Rejected,
        "NEW" => OrderStatus::New,
        other => {
            tracing::warn!(target: "xt", status = other, "unknown XT order state; treating as New");
            OrderStatus::New
        }
    };
    let average = decimal_field(value, "avgPrice");
    OrderResponse {
        id: order_id.to_string(),
        symbol: symbol.to_string(),
        side: match value["side"].as_str() {
            Some("SELL") => OrderSide::Sell,
            _ => OrderSide::Buy,
        },
        quantity: decimal_field(value, "origQty"),
        filled_quantity: filled,
        price: if average > Decimal::ZERO {
            average
        } else {
            decimal_field(value, "price")
        },
        status,
        created_at: chrono::Utc::now(),
    }
}

/// `depth@{symbol},5` pushes a five-level snapshot per change. (`ticker@`
/// carries no bid/ask on XT.)
fn parse_depth(value: &Value) -> Option<ParsedQuote> {
    if value.get("topic")?.as_str()? != "depth" {
        return None;
    }
    let data = value.get("data")?;
    let (bid_price, bid_size) = *parse_level_pairs(data.get("b")?).first()?;
    let (ask_price, ask_size) = *parse_level_pairs(data.get("a")?).first()?;
    Some(ParsedQuote {
        symbol: data.get("s")?.as_str()?.to_string(),
        bid_price,
        ask_price,
        bid_size,
        ask_size,
    })
}

#[async_trait]
impl Exchange for XtExchange {
    fn get_type(&self) -> ExchangeType {
        ExchangeType::XT
    }

    async fn get_symbols(&self) -> ExchangeResult<Vec<String>> {
        let response = self.meta_get("/v4/public/symbol").await?;
        Ok(response["result"]["symbols"]
            .as_array()
            .map(|rows| {
                rows.iter()
                    .filter(|row| row["state"].as_str() == Some("ONLINE"))
                    .filter(|row| row["openapiEnabled"].as_bool().unwrap_or(true))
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
            .meta_get(&format!("/v4/public/symbol?symbol={symbol}"))
            .await?;
        let entry = response["result"]["symbols"]
            .as_array()
            .and_then(|rows| rows.first())
            .ok_or_else(|| format!("XT {symbol}: no symbol entry"))?;
        // Floors live in a `filters` list keyed by name.
        let filter_min = |name: &str| {
            entry["filters"].as_array().and_then(|filters| {
                filters
                    .iter()
                    .find(|f| f["filter"].as_str() == Some(name))
                    .and_then(|f| json_decimal(&f["min"]))
            })
        };
        Ok(crate::venue_filters::SymbolFilters {
            quantity_scale: entry["quantityPrecision"]
                .as_u64()
                .ok_or_else(|| format!("XT {symbol}: missing quantityPrecision"))?
                as u32,
            price_scale: entry["pricePrecision"]
                .as_u64()
                .ok_or_else(|| format!("XT {symbol}: missing pricePrecision"))?
                as u32,
            min_notional: filter_min("QUOTE_QTY"),
            min_qty: filter_min("QUANTITY"),
        })
    }

    async fn get_market_data(&self, symbol: &str) -> ExchangeResult<MarketData> {
        // The book ticker is the one endpoint with bid and ask; it carries no
        // last price or volume, so `price` is the mid.
        let response = self
            .public_get(&format!("/v4/public/ticker/book?symbol={symbol}"))
            .await?;
        let ticker = response["result"]
            .as_array()
            .and_then(|rows| rows.first())
            .ok_or_else(|| format!("XT ticker: no data for {symbol}"))?;
        let bid = decimal_field(ticker, "bp");
        let ask = decimal_field(ticker, "ap");
        Ok(MarketData {
            symbol: symbol.to_string(),
            price: (bid + ask) / Decimal::TWO,
            bid_price: bid,
            ask_price: ask,
            volume: Decimal::ZERO,
            timestamp: chrono::Utc::now(),
        })
    }

    fn supports_order_book(&self) -> bool {
        true
    }

    async fn get_order_book(&self, symbol: &str, depth: u32) -> ExchangeResult<OrderBookData> {
        let limit = depth.clamp(1, 500);
        let response = self
            .public_get(&format!("/v4/public/depth?symbol={symbol}&limit={limit}"))
            .await?;
        Ok(OrderBookData {
            symbol: symbol.to_string(),
            bids: parse_level_pairs(&response["result"]["bids"]),
            asks: parse_level_pairs(&response["result"]["asks"]),
        })
    }

    async fn place_order(&self, order: OrderRequest) -> ExchangeResult<OrderResponse> {
        let mut body = json!({
            "symbol": order.symbol,
            "side": match order.side { OrderSide::Buy => "BUY", OrderSide::Sell => "SELL" },
            "bizType": "SPOT",
            "quantity": fmt_decimal_wire(order.quantity),
        });
        match order.order_type {
            OrderType::Market => {
                if matches!(order.side, OrderSide::Buy) {
                    return Err("XT sizes market BUY orders by quoteQty; the engine sizes in \
                                base units, so use a limit IOC order instead"
                        .into());
                }
                body["type"] = json!("MARKET");
                body["timeInForce"] = json!("IOC");
            }
            OrderType::Limit => {
                let price = order.price.ok_or("XT: limit orders require a price")?;
                body["type"] = json!("LIMIT");
                body["price"] = json!(fmt_decimal_wire(price));
                body["timeInForce"] = json!(match order.time_in_force {
                    Some(TimeInForce::IOC) => "IOC",
                    Some(TimeInForce::FOK) => "FOK",
                    Some(TimeInForce::PostOnly) => "GTX",
                    _ => "GTC",
                });
            }
            _ => return Err("XT: only market and limit orders are wired".into()),
        }
        let response = self
            .signed(Method::POST, "/v4/order", &[], Some(&body))
            .await?;
        let order_id = response["result"]["orderId"]
            .as_str()
            .map(str::to_string)
            .or_else(|| response["result"]["orderId"].as_i64().map(|id| id.to_string()))
            .ok_or("XT place_order: missing orderId")?;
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
        self.signed(Method::DELETE, &format!("/v4/order/{order_id}"), &[], None)
            .await?;
        Ok(())
    }

    async fn get_order(&self, symbol: &str, order_id: &str) -> ExchangeResult<OrderResponse> {
        let response = self
            .signed(Method::GET, &format!("/v4/order/{order_id}"), &[], None)
            .await?;
        Ok(xt_order(&response["result"], symbol, order_id))
    }

    async fn get_balances(&self) -> ExchangeResult<Vec<AccountBalance>> {
        let response = self.signed(Method::GET, "/v4/balances", &[], None).await?;
        Ok(response["result"]["assets"]
            .as_array()
            .map(|rows| {
                rows.iter()
                    .filter_map(|row| {
                        Some(AccountBalance {
                            asset: row["currency"].as_str()?.to_uppercase(),
                            free: decimal_field(row, "availableAmount"),
                            locked: decimal_field(row, "frozenAmount"),
                        })
                    })
                    .collect()
            })
            .unwrap_or_default())
    }

    async fn get_positions(&self) -> ExchangeResult<Vec<Position>> {
        Err("XT positions not supported for spot".into())
    }

    async fn set_leverage(&self, _symbol: &str, _leverage: u32) -> ExchangeResult<()> {
        Err("XT leverage not supported for spot".into())
    }

    async fn get_klines(
        &self,
        symbol: &str,
        interval: &str,
        limit: Option<u32>,
    ) -> ExchangeResult<Vec<Kline>> {
        // XT accepts the engine's interval spellings (1m, 5m, 1h, 1d, ...).
        let response = self
            .meta_get(&format!(
                "/v4/public/kline?symbol={symbol}&interval={interval}&limit={}",
                limit.unwrap_or(200).clamp(1, 1000)
            ))
            .await?;
        let interval_ms = interval_millis(interval);
        // `{t, o, c, h, l, q (base qty), v (quote value)}`, newest first.
        let mut klines: Vec<Kline> = response["result"]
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
                            volume: json_decimal(&row["q"])?,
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
        Err("XT kline websocket not implemented; klines come from REST".into())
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
        for chunk in symbols.chunks(50) {
            let params: Vec<String> = chunk.iter().map(|s| format!("depth@{s},5")).collect();
            start_combined_json_quotes(
                XT_WS.to_string(),
                vec![json!({"method": "subscribe", "params": params, "id": "quotes"})],
                WsKeepAlive::Text {
                    payload: "ping".to_string(),
                    interval: Duration::from_secs(20),
                },
                ExchangeType::XT,
                parse_depth,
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
    fn sign_string_matches_the_documented_example() {
        // The worked example on XT's "Signature generation" page.
        let original = xt_sign_string(
            "2063495b-85ec-41b3-a810-be84ceb78751",
            "1666026215729",
            "POST",
            "/v4/order",
            "",
            r#"{"symbol":"XT_USDT","side":"BUY","type":"LIMIT","timeInForce":"GTC","bizType":"SPOT","price":3,"quantity":2}"#,
        )
        // The documented example uses a 60000 ms window.
        .replace("validate-recvwindow=5000", "validate-recvwindow=60000");
        assert_eq!(
            original,
            "validate-algorithms=HmacSHA256&validate-appkey=2063495b-85ec-41b3-a810-be84ceb78751\
             &validate-recvwindow=60000&validate-timestamp=1666026215729#POST#/v4/order\
             #{\"symbol\":\"XT_USDT\",\"side\":\"BUY\",\"type\":\"LIMIT\",\"timeInForce\":\"GTC\",\
             \"bizType\":\"SPOT\",\"price\":3,\"quantity\":2}"
        );
    }

    #[test]
    fn empty_query_and_body_are_omitted() {
        assert!(xt_sign_string("k", "1", "GET", "/v4/balances", "", "").ends_with("#GET#/v4/balances"));
    }

    #[test]
    fn depth_frame_parses_from_a_live_frame() {
        let frame: Value = serde_json::from_str(
            r#"{"topic":"depth","event":"depth@btc_usdt,5","data":{"s":"btc_usdt","t":1786816541951,"i":1786816541951,"a":[["76988.62","6.08550"],["76988.65","0.74537"]],"b":[["76988.61","3.26201"],["76988.56","0.73726"]]}}"#,
        )
        .unwrap();
        let quote = parse_depth(&frame).unwrap();
        assert_eq!(quote.symbol, "btc_usdt");
        assert_eq!(quote.bid_price, dec!(76988.61));
        assert_eq!(quote.ask_price, dec!(76988.62));
    }
}
