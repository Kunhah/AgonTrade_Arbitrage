//! BitMart spot, `BTC_USDT` symbol form.
//!
//! Signing is HMAC-SHA256 (hex) over `timestamp#memo#body`, where the memo is
//! the passphrase-like string chosen when the key was created, so this venue
//! needs the passphrase field. For GETs the query string stands in for the
//! body. Success is `code: 1000`.
//!
//! Beware BitMart's field names on symbol details: `quote_increment` is the
//! *quantity* step (not a price step) and `price_max_precision` is the price
//! decimal count.
//!
//! A market BUY is sized by `notional` (quote), so market buys are refused;
//! BitMart has no FOK, which is refused rather than downgraded to IOC.

use crate::exchanges::gate::interval_millis;
use crate::exchanges::http_client::{
    build_low_latency_client, build_patient_client, decimal_field, fmt_decimal_wire, json_decimal,
    json_or_status, parse_level_pairs,
};
use crate::exchanges::signing::hmac_sha256_hex;
use crate::exchanges::traits::*;
use crate::exchanges::websocket_manager::{ParsedQuote, WsKeepAlive, start_combined_json_quotes};
use async_trait::async_trait;
use reqwest::{Client, Method};
use rust_decimal::Decimal;
use serde_json::{Value, json};
use std::time::Duration;
use tokio::sync::{OnceCell, broadcast};
use uuid::Uuid;

const BITMART_REST: &str = "https://api-cloud.bitmart.com";
const BITMART_WS: &str = "wss://ws-manager-compress.bitmart.com/api?protocol=1.1";

pub struct BitMartExchange {
    client: Client,
    api_key: String,
    secret_key: String,
    memo: String,
    base_url: String,
    /// Whole-venue symbol details, fetched once per adapter rather than once
    /// per pair's filter lookup.
    symbol_list: OnceCell<Value>,
}

fn bitmart_check(response: Value) -> ExchangeResult<Value> {
    match response.get("code").and_then(Value::as_i64) {
        Some(1000) => Ok(response),
        code => Err(format!(
            "BitMart error {}: {}",
            code.map(|c| c.to_string()).unwrap_or_default(),
            response.get("message").and_then(Value::as_str).unwrap_or("")
        )
        .into()),
    }
}

impl BitMartExchange {
    pub fn new(api_key: String, secret_key: String, memo: String) -> Self {
        Self {
            client: build_low_latency_client(),
            api_key,
            secret_key,
            memo,
            base_url: crate::latency::resolve_cex_base_url("bitmart", BITMART_REST),
            symbol_list: OnceCell::new(),
        }
    }

    async fn public_get(&self, path_and_query: &str) -> ExchangeResult<Value> {
        let url = format!("{}{}", self.base_url, path_and_query);
        bitmart_check(json_or_status(self.client.get(url).send().await?).await?)
    }

    /// The whole-venue symbol list, on a client whose deadline does not cut a
    /// slow response off: it intermittently overran the 2 s low-latency budget
    /// in live tests (2026-09-11), and it only runs at startup.
    async fn symbol_details(&self) -> ExchangeResult<&Value> {
        self.symbol_list
            .get_or_try_init(|| async {
                let url = format!("{}/spot/v1/symbols/details", self.base_url);
                bitmart_check(json_or_status(build_patient_client().get(url).send().await?).await?)
            })
            .await
    }

    async fn signed(
        &self,
        method: Method,
        path: &str,
        query: &str,
        body: Option<&Value>,
    ) -> ExchangeResult<Value> {
        let body_str = body.map(Value::to_string).unwrap_or_default();
        let timestamp = chrono::Utc::now().timestamp_millis().to_string();
        let signed_part = if body_str.is_empty() { query } else { body_str.as_str() };
        let signature = hmac_sha256_hex(
            &self.secret_key,
            &format!("{timestamp}#{}#{signed_part}", self.memo),
        );
        let url = if query.is_empty() {
            format!("{}{}", self.base_url, path)
        } else {
            format!("{}{}?{}", self.base_url, path, query)
        };
        let mut request = self
            .client
            .request(method, url)
            .header("X-BM-KEY", &self.api_key)
            .header("X-BM-TIMESTAMP", timestamp)
            .header("X-BM-SIGN", signature)
            .header("Content-Type", "application/json");
        if !body_str.is_empty() {
            request = request.body(body_str);
        }
        bitmart_check(json_or_status(request.send().await?).await?)
    }

    fn step_minutes(interval: &str) -> u32 {
        match interval {
            "1m" => 1,
            "5m" => 5,
            "15m" => 15,
            "30m" => 30,
            "1h" => 60,
            "2h" => 120,
            "4h" => 240,
            "1d" => 1440,
            "1w" => 10080,
            _ => 1,
        }
    }
}

fn bitmart_order(data: &Value, symbol: &str, order_id: &str) -> OrderResponse {
    let filled = decimal_field(data, "filledSize");
    let status = match data["state"].as_str().unwrap_or("") {
        "filled" => OrderStatus::Filled,
        "partially_filled" => OrderStatus::PartiallyFilled,
        "canceled" | "partially_canceled" => OrderStatus::Canceled,
        "failed" => OrderStatus::Rejected,
        "new" => OrderStatus::New,
        other => {
            tracing::warn!(target: "bitmart", status = other, "unknown BitMart order state; treating as New");
            OrderStatus::New
        }
    };
    let average = decimal_field(data, "priceAvg");
    OrderResponse {
        id: order_id.to_string(),
        symbol: symbol.to_string(),
        side: match data["side"].as_str() {
            Some("sell") => OrderSide::Sell,
            _ => OrderSide::Buy,
        },
        quantity: decimal_field(data, "size"),
        filled_quantity: filled,
        price: if average > Decimal::ZERO {
            average
        } else {
            decimal_field(data, "price")
        },
        status,
        created_at: chrono::Utc::now(),
    }
}

/// `spot/depth5` pushes a five-level snapshot per change; level one is the
/// quote.
fn parse_depth5(value: &Value) -> Option<ParsedQuote> {
    if value.get("table")?.as_str()? != "spot/depth5" {
        return None;
    }
    let data = value.get("data")?.as_array()?.first()?;
    let (bid_price, bid_size) = *parse_level_pairs(data.get("bids")?).first()?;
    let (ask_price, ask_size) = *parse_level_pairs(data.get("asks")?).first()?;
    Some(ParsedQuote {
        symbol: data.get("symbol")?.as_str()?.to_string(),
        bid_price,
        ask_price,
        bid_size,
        ask_size,
    })
}

#[async_trait]
impl Exchange for BitMartExchange {
    fn get_type(&self) -> ExchangeType {
        ExchangeType::BitMart
    }

    async fn get_symbols(&self) -> ExchangeResult<Vec<String>> {
        let response = self.symbol_details().await?;
        Ok(response["data"]["symbols"]
            .as_array()
            .map(|rows| {
                rows.iter()
                    .filter(|row| row["trade_status"].as_str() == Some("trading"))
                    .filter_map(|row| row["symbol"].as_str().map(str::to_string))
                    .collect()
            })
            .unwrap_or_default())
    }

    async fn get_symbol_filters(
        &self,
        symbol: &str,
    ) -> ExchangeResult<crate::venue_filters::SymbolFilters> {
        let response = self.symbol_details().await?;
        let entry = response["data"]["symbols"]
            .as_array()
            .and_then(|rows| rows.iter().find(|row| row["symbol"].as_str() == Some(symbol)))
            .ok_or_else(|| format!("BitMart: unknown symbol {symbol}"))?;
        let quantity_step = json_decimal(&entry["quote_increment"])
            .ok_or_else(|| format!("BitMart {symbol}: missing quote_increment"))?;
        Ok(crate::venue_filters::SymbolFilters {
            quantity_scale: crate::venue_filters::step_to_scale(quantity_step)
                .ok_or_else(|| format!("BitMart {symbol}: invalid quote_increment"))?,
            price_scale: entry["price_max_precision"]
                .as_u64()
                .ok_or_else(|| format!("BitMart {symbol}: missing price_max_precision"))?
                as u32,
            min_notional: json_decimal(&entry["min_buy_amount"]).filter(|d| *d > Decimal::ZERO),
            min_qty: json_decimal(&entry["base_min_size"]).filter(|d| *d > Decimal::ZERO),
        })
    }

    async fn get_market_data(&self, symbol: &str) -> ExchangeResult<MarketData> {
        let response = self
            .public_get(&format!("/spot/quotation/v3/ticker?symbol={symbol}"))
            .await?;
        let ticker = &response["data"];
        Ok(MarketData {
            symbol: symbol.to_string(),
            price: decimal_field(ticker, "last"),
            bid_price: decimal_field(ticker, "bid_px"),
            ask_price: decimal_field(ticker, "ask_px"),
            volume: decimal_field(ticker, "v_24h"),
            timestamp: chrono::Utc::now(),
        })
    }

    fn supports_order_book(&self) -> bool {
        true
    }

    async fn get_order_book(&self, symbol: &str, depth: u32) -> ExchangeResult<OrderBookData> {
        let limit = depth.clamp(1, 50);
        let response = self
            .public_get(&format!(
                "/spot/quotation/v3/books?symbol={symbol}&limit={limit}"
            ))
            .await?;
        Ok(OrderBookData {
            symbol: symbol.to_string(),
            bids: parse_level_pairs(&response["data"]["bids"]),
            asks: parse_level_pairs(&response["data"]["asks"]),
        })
    }

    async fn place_order(&self, order: OrderRequest) -> ExchangeResult<OrderResponse> {
        let mut body = json!({
            "symbol": order.symbol,
            "side": match order.side { OrderSide::Buy => "buy", OrderSide::Sell => "sell" },
            "size": fmt_decimal_wire(order.quantity),
        });
        match order.order_type {
            OrderType::Market => {
                if matches!(order.side, OrderSide::Buy) {
                    return Err("BitMart sizes market BUY orders by quote notional; the engine \
                                sizes in base units, so use a limit IOC order instead"
                        .into());
                }
                body["type"] = json!("market");
            }
            OrderType::Limit => {
                let price = order.price.ok_or("BitMart: limit orders require a price")?;
                body["price"] = json!(fmt_decimal_wire(price));
                body["type"] = json!(match order.time_in_force {
                    Some(TimeInForce::IOC) => "ioc",
                    Some(TimeInForce::PostOnly) => "limit_maker",
                    Some(TimeInForce::FOK) => {
                        return Err("BitMart has no fill-or-kill order type".into());
                    }
                    _ => "limit",
                });
            }
            _ => return Err("BitMart: only market and limit orders are wired".into()),
        }
        let response = self
            .signed(Method::POST, "/spot/v2/submit_order", "", Some(&body))
            .await?;
        let order_id = response["data"]["order_id"]
            .as_str()
            .map(str::to_string)
            .or_else(|| response["data"]["order_id"].as_i64().map(|id| id.to_string()))
            .ok_or("BitMart submit_order: missing order_id")?;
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
        let body = json!({ "symbol": symbol, "order_id": order_id });
        self.signed(Method::POST, "/spot/v3/cancel_order", "", Some(&body))
            .await?;
        Ok(())
    }

    async fn get_order(&self, symbol: &str, order_id: &str) -> ExchangeResult<OrderResponse> {
        let body = json!({ "orderId": order_id });
        let response = self
            .signed(Method::POST, "/spot/v4/query/order", "", Some(&body))
            .await?;
        Ok(bitmart_order(&response["data"], symbol, order_id))
    }

    async fn get_balances(&self) -> ExchangeResult<Vec<AccountBalance>> {
        let response = self
            .signed(Method::GET, "/spot/v1/wallet", "", None)
            .await?;
        Ok(response["data"]["wallet"]
            .as_array()
            .map(|rows| {
                rows.iter()
                    .filter_map(|row| {
                        let asset = row["id"].as_str().or_else(|| row["currency"].as_str())?;
                        Some(AccountBalance {
                            asset: asset.to_string(),
                            free: decimal_field(row, "available"),
                            locked: decimal_field(row, "frozen"),
                        })
                    })
                    .collect()
            })
            .unwrap_or_default())
    }

    async fn get_positions(&self) -> ExchangeResult<Vec<Position>> {
        Err("BitMart positions not supported for spot".into())
    }

    async fn set_leverage(&self, _symbol: &str, _leverage: u32) -> ExchangeResult<()> {
        Err("BitMart leverage not supported for spot".into())
    }

    async fn get_klines(
        &self,
        symbol: &str,
        interval: &str,
        limit: Option<u32>,
    ) -> ExchangeResult<Vec<Kline>> {
        let response = self
            .public_get(&format!(
                "/spot/quotation/v3/klines?symbol={symbol}&step={}&limit={}",
                Self::step_minutes(interval),
                limit.unwrap_or(200).clamp(1, 200)
            ))
            .await?;
        let interval_ms = interval_millis(interval);
        // `[t_sec, open, high, low, close, base_volume, quote_volume]`.
        let mut klines: Vec<Kline> = response["data"]
            .as_array()
            .map(|rows| {
                rows.iter()
                    .filter_map(|row| {
                        let open_time =
                            row.get(0)?.as_str()?.parse::<i64>().ok()? * 1000;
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
        Err("BitMart kline websocket not implemented; klines come from REST".into())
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
        // BitMart caps a request frame at a few KB; 50 topics stays well inside.
        for chunk in symbols.chunks(50) {
            let args: Vec<String> = chunk.iter().map(|s| format!("spot/depth5:{s}")).collect();
            start_combined_json_quotes(
                BITMART_WS.to_string(),
                vec![json!({"op": "subscribe", "args": args})],
                WsKeepAlive::Text {
                    payload: "ping".to_string(),
                    interval: Duration::from_secs(15),
                },
                ExchangeType::BitMart,
                parse_depth5,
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
    fn depth5_frame_parses_from_a_live_frame() {
        let frame: Value = serde_json::from_str(
            r#"{"data":[{"asks":[["2456.23","2.07661"],["2456.34","1.29511"]],"bids":[["2456.03","0.78745"],["2456.02","0.78175"]],"ms_t":1789129463673,"symbol":"ETH_USDT"}],"table":"spot/depth5"}"#,
        )
        .unwrap();
        let quote = parse_depth5(&frame).unwrap();
        assert_eq!(quote.symbol, "ETH_USDT");
        assert_eq!(quote.bid_price, dec!(2456.03));
        assert_eq!(quote.ask_price, dec!(2456.23));
    }

    #[test]
    fn subscribe_ack_is_not_a_quote() {
        let frame: Value =
            serde_json::from_str(r#"{"topic":"spot/depth5:ETH_USDT","event":"subscribe"}"#)
                .unwrap();
        assert!(parse_depth5(&frame).is_none());
    }

    #[test]
    fn non_1000_code_is_an_error() {
        let err = bitmart_check(json!({"code": 30005, "message": "Header X-BM-SIGN is wrong"}))
            .unwrap_err();
        assert!(err.to_string().contains("X-BM-SIGN"));
    }
}
