//! Bitget spot - REST API v2, `BTCUSDT` symbol form.
//!
//! Signing is OKX-shaped: `ACCESS-SIGN = base64(HMAC-SHA256(timestamp + METHOD +
//! path[?query] + body))` with a millisecond timestamp and a passphrase header,
//! so the account needs all three credentials. Success is `code: "00000"`
//! rather than OKX's `"0"`.
//!
//! As on Gate, a market BUY's `size` is in the quote currency, so market buys
//! are refused rather than silently under-sized.

use crate::exchanges::gate::interval_millis;
use crate::exchanges::http_client::{
    build_low_latency_client, decimal_field, fmt_decimal_wire, json_decimal, json_or_status,
    parse_level_pairs,
};
use crate::exchanges::signing::hmac_sha256_base64;
use crate::exchanges::traits::*;
use crate::exchanges::websocket_manager::{ParsedQuote, WsKeepAlive, start_combined_json_quotes};
use async_trait::async_trait;
use reqwest::{Client, Method};
use rust_decimal::Decimal;
use serde_json::{Value, json};
use std::time::Duration;
use tokio::sync::broadcast;
use uuid::Uuid;

const BITGET_REST: &str = "https://api.bitget.com";
const BITGET_WS: &str = "wss://ws.bitget.com/v2/ws/public";

pub struct BitgetExchange {
    client: Client,
    api_key: String,
    secret_key: String,
    passphrase: String,
    base_url: String,
}

fn bitget_check(response: Value) -> ExchangeResult<Value> {
    match response.get("code").and_then(Value::as_str) {
        Some("00000") => Ok(response),
        code => {
            let msg = response.get("msg").and_then(Value::as_str).unwrap_or("");
            Err(format!("Bitget error {}: {msg}", code.unwrap_or("?")).into())
        }
    }
}

impl BitgetExchange {
    pub fn new(api_key: String, secret_key: String, passphrase: String) -> Self {
        Self {
            client: build_low_latency_client(),
            api_key,
            secret_key,
            passphrase,
            base_url: crate::latency::resolve_cex_base_url("bitget", BITGET_REST),
        }
    }

    async fn public_get(&self, path_and_query: &str) -> ExchangeResult<Value> {
        let url = format!("{}{}", self.base_url, path_and_query);
        bitget_check(json_or_status(self.client.get(url).send().await?).await?)
    }

    /// `path_and_query` is signed exactly as sent, `?` and all.
    async fn signed(
        &self,
        method: Method,
        path_and_query: &str,
        body: Option<&Value>,
    ) -> ExchangeResult<Value> {
        let body_str = body.map(Value::to_string).unwrap_or_default();
        let timestamp = chrono::Utc::now().timestamp_millis().to_string();
        let signature = hmac_sha256_base64(
            &self.secret_key,
            &format!("{timestamp}{}{path_and_query}{body_str}", method.as_str()),
        );
        let mut request = self
            .client
            .request(method, format!("{}{}", self.base_url, path_and_query))
            .header("ACCESS-KEY", &self.api_key)
            .header("ACCESS-SIGN", signature)
            .header("ACCESS-TIMESTAMP", timestamp)
            .header("ACCESS-PASSPHRASE", &self.passphrase)
            .header("locale", "en-US")
            .header("Content-Type", "application/json");
        if !body_str.is_empty() {
            request = request.body(body_str);
        }
        bitget_check(json_or_status(request.send().await?).await?)
    }

    fn map_interval(interval: &str) -> &'static str {
        match interval {
            "1m" => "1min",
            "5m" => "5min",
            "15m" => "15min",
            "30m" => "30min",
            "1h" => "1h",
            "4h" => "4h",
            "12h" => "12h",
            "1d" => "1day",
            "1w" => "1week",
            _ => "1min",
        }
    }
}

fn bitget_order_status(text: &str, filled: Decimal) -> OrderStatus {
    match text {
        "filled" => OrderStatus::Filled,
        "partially_filled" => OrderStatus::PartiallyFilled,
        "cancelled" | "canceled" => OrderStatus::Canceled,
        "live" | "new" | "init" if filled > Decimal::ZERO => OrderStatus::PartiallyFilled,
        "live" | "new" | "init" => OrderStatus::New,
        other => {
            tracing::warn!(target: "bitget", status = other, "unknown Bitget order status; treating as New");
            OrderStatus::New
        }
    }
}

/// `books1` is a full top-of-book snapshot on every change, which is exactly a
/// quote; `ticker` carries the same prices but is throttled. The pair lives in
/// the envelope's `arg`, not in `data`.
fn parse_books1(value: &Value) -> Option<ParsedQuote> {
    let arg = value.get("arg")?;
    if arg.get("channel")?.as_str()? != "books1" {
        return None;
    }
    let book = value.get("data")?.as_array()?.first()?;
    let (bid_price, bid_size) = *parse_level_pairs(book.get("bids")?).first()?;
    let (ask_price, ask_size) = *parse_level_pairs(book.get("asks")?).first()?;
    Some(ParsedQuote {
        symbol: arg.get("instId")?.as_str()?.to_string(),
        bid_price,
        ask_price,
        bid_size,
        ask_size,
    })
}

#[async_trait]
impl Exchange for BitgetExchange {
    fn get_type(&self) -> ExchangeType {
        ExchangeType::Bitget
    }

    async fn get_symbols(&self) -> ExchangeResult<Vec<String>> {
        let response = self.public_get("/api/v2/spot/public/symbols").await?;
        Ok(response["data"]
            .as_array()
            .map(|rows| {
                rows.iter()
                    .filter(|row| row["status"].as_str() == Some("online"))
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
            .public_get(&format!("/api/v2/spot/public/symbols?symbol={symbol}"))
            .await?;
        let entry = response["data"]
            .as_array()
            .and_then(|rows| rows.first())
            .ok_or_else(|| format!("Bitget {symbol}: no symbol entry"))?;
        let scale = |key: &str| -> ExchangeResult<u32> {
            entry[key]
                .as_str()
                .and_then(|raw| raw.parse::<u32>().ok())
                .ok_or_else(|| format!("Bitget {symbol}: missing {key}").into())
        };
        Ok(crate::venue_filters::SymbolFilters {
            quantity_scale: scale("quantityPrecision")?,
            price_scale: scale("pricePrecision")?,
            // `minTradeUSDT` is a notional floor expressed in USDT.
            min_notional: json_decimal(&entry["minTradeUSDT"]).filter(|d| *d > Decimal::ZERO),
            min_qty: json_decimal(&entry["minTradeAmount"]).filter(|d| *d > Decimal::ZERO),
        })
    }

    async fn get_market_data(&self, symbol: &str) -> ExchangeResult<MarketData> {
        let response = self
            .public_get(&format!("/api/v2/spot/market/tickers?symbol={symbol}"))
            .await?;
        let ticker = response["data"]
            .as_array()
            .and_then(|rows| rows.first())
            .ok_or_else(|| format!("Bitget ticker: no data for {symbol}"))?;
        Ok(MarketData {
            symbol: symbol.to_string(),
            price: decimal_field(ticker, "lastPr"),
            bid_price: decimal_field(ticker, "bidPr"),
            ask_price: decimal_field(ticker, "askPr"),
            volume: decimal_field(ticker, "baseVolume"),
            timestamp: chrono::Utc::now(),
        })
    }

    fn supports_order_book(&self) -> bool {
        true
    }

    async fn get_order_book(&self, symbol: &str, depth: u32) -> ExchangeResult<OrderBookData> {
        let limit = depth.clamp(1, 150);
        let response = self
            .public_get(&format!(
                "/api/v2/spot/market/orderbook?symbol={symbol}&type=step0&limit={limit}"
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
                    return Err("Bitget sizes market BUY orders in the quote currency; the \
                                engine sizes in base units, so use a limit IOC order instead"
                        .into());
                }
                body["orderType"] = json!("market");
                body["force"] = json!("gtc");
            }
            OrderType::Limit => {
                let price = order.price.ok_or("Bitget: limit orders require a price")?;
                body["orderType"] = json!("limit");
                body["price"] = json!(fmt_decimal_wire(price));
                body["force"] = json!(match order.time_in_force {
                    Some(TimeInForce::IOC) => "ioc",
                    Some(TimeInForce::FOK) => "fok",
                    Some(TimeInForce::PostOnly) => "post_only",
                    _ => "gtc",
                });
            }
            _ => return Err("Bitget: only market and limit orders are wired".into()),
        }
        let response = self
            .signed(Method::POST, "/api/v2/spot/trade/place-order", Some(&body))
            .await?;
        let order_id = response["data"]["orderId"]
            .as_str()
            .filter(|id| !id.is_empty())
            .ok_or("Bitget place_order: missing orderId")?;
        // The ack carries only ids; fills are read back through `get_order`.
        Ok(OrderResponse {
            id: order_id.to_string(),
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
        let body = json!({ "symbol": symbol, "orderId": order_id });
        self.signed(Method::POST, "/api/v2/spot/trade/cancel-order", Some(&body))
            .await?;
        Ok(())
    }

    async fn get_order(&self, symbol: &str, order_id: &str) -> ExchangeResult<OrderResponse> {
        let response = self
            .signed(
                Method::GET,
                &format!("/api/v2/spot/trade/orderInfo?orderId={order_id}"),
                None,
            )
            .await?;
        let item = response["data"]
            .as_array()
            .and_then(|rows| rows.first())
            .ok_or_else(|| format!("Bitget get_order: order {order_id} not found"))?;
        // `baseVolume` is the filled quantity in base units.
        let filled = decimal_field(item, "baseVolume");
        let average = decimal_field(item, "priceAvg");
        Ok(OrderResponse {
            id: order_id.to_string(),
            symbol: symbol.to_string(),
            side: match item["side"].as_str() {
                Some("sell") => OrderSide::Sell,
                _ => OrderSide::Buy,
            },
            quantity: decimal_field(item, "size"),
            filled_quantity: filled,
            price: if average > Decimal::ZERO {
                average
            } else {
                decimal_field(item, "price")
            },
            status: bitget_order_status(item["status"].as_str().unwrap_or(""), filled),
            created_at: chrono::Utc::now(),
        })
    }

    async fn get_balances(&self) -> ExchangeResult<Vec<AccountBalance>> {
        let response = self
            .signed(Method::GET, "/api/v2/spot/account/assets", None)
            .await?;
        Ok(response["data"]
            .as_array()
            .map(|rows| {
                rows.iter()
                    .filter_map(|row| {
                        Some(AccountBalance {
                            asset: row["coin"].as_str()?.to_string(),
                            free: decimal_field(row, "available"),
                            // `frozen` is held by open orders, `locked` by
                            // other venue features; neither is spendable.
                            locked: decimal_field(row, "frozen") + decimal_field(row, "locked"),
                        })
                    })
                    .collect()
            })
            .unwrap_or_default())
    }

    async fn get_positions(&self) -> ExchangeResult<Vec<Position>> {
        Err("Bitget positions not supported for spot".into())
    }

    async fn set_leverage(&self, _symbol: &str, _leverage: u32) -> ExchangeResult<()> {
        Err("Bitget leverage not supported for spot".into())
    }

    async fn get_klines(
        &self,
        symbol: &str,
        interval: &str,
        limit: Option<u32>,
    ) -> ExchangeResult<Vec<Kline>> {
        let response = self
            .public_get(&format!(
                "/api/v2/spot/market/candles?symbol={symbol}&granularity={}&limit={}",
                Self::map_interval(interval),
                limit.unwrap_or(200).clamp(1, 1000)
            ))
            .await?;
        let interval_ms = interval_millis(interval);
        // Row: [ts_ms, open, high, low, close, base_volume, usdt_volume, quote_volume].
        let mut klines: Vec<Kline> = response["data"]
            .as_array()
            .map(|rows| {
                rows.iter()
                    .filter_map(|row| {
                        let row = row.as_array()?;
                        let open_time = row.first()?.as_str()?.parse::<i64>().ok()?;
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
        Err("Bitget kline websocket not implemented; klines come from REST".into())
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
        // Bitget caps a subscribe frame's size, so large universes are split
        // across connections rather than packed into one oversize request.
        for chunk in symbols.chunks(50) {
            let args: Vec<Value> = chunk
                .iter()
                .map(|s| json!({"instType": "SPOT", "channel": "books1", "instId": s}))
                .collect();
            start_combined_json_quotes(
                BITGET_WS.to_string(),
                vec![json!({"op": "subscribe", "args": args})],
                WsKeepAlive::Text {
                    payload: "ping".to_string(),
                    interval: Duration::from_secs(25),
                },
                ExchangeType::Bitget,
                parse_books1,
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
    fn books1_frame_parses_with_the_pair_from_the_envelope() {
        let frame: Value = serde_json::from_str(
            r#"{"action":"snapshot","arg":{"instType":"SPOT","channel":"books1","instId":"ETHUSDT"},"data":[{"asks":[["2456.27","0.4061"]],"bids":[["2456.26","9.6499"]],"ts":"1789129462999","seq":946821981130,"pseq":0}],"ts":1789129463001}"#,
        )
        .unwrap();
        let quote = parse_books1(&frame).unwrap();
        assert_eq!(quote.symbol, "ETHUSDT");
        assert_eq!(quote.bid_price, dec!(2456.26));
        assert_eq!(quote.ask_price, dec!(2456.27));
        assert_eq!(quote.ask_size, dec!(0.4061));
    }

    #[test]
    fn ticker_channel_is_not_mistaken_for_a_book() {
        let frame: Value = serde_json::from_str(
            r#"{"action":"snapshot","arg":{"instType":"SPOT","channel":"ticker","instId":"BTCUSDT"},"data":[{"bidPr":"1","askPr":"2"}]}"#,
        )
        .unwrap();
        assert!(parse_books1(&frame).is_none());
    }

    #[test]
    fn non_success_code_is_an_error() {
        let err = bitget_check(json!({"code": "40034", "msg": "Parameter does not exist"}))
            .unwrap_err();
        assert!(err.to_string().contains("40034"));
    }
}
