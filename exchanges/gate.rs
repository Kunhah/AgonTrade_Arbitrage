//! Gate (gate.io) spot - REST API v4, `BTC_USDT` symbol form.
//!
//! Two things that differ from the Binance-shaped venues:
//!
//! 1. **The signature hashes the body separately.** The prehash is
//!    `METHOD\nPATH\nQUERY\nhex(SHA512(body))\nTIMESTAMP`, HMAC-SHA512'd and
//!    hex-encoded, with the timestamp in *seconds*. An empty body still
//!    contributes the SHA512 of the empty string, not an empty line.
//! 2. **A market BUY is sized in the quote currency.** `amount` on a market buy
//!    means "spend this much USDT", while the engine sizes every order in base
//!    units. Sending the base quantity through would buy a few cents' worth of
//!    BTC and report success, so a market buy is refused outright; the
//!    executor's IOC limit path covers the same need with a base quantity.

use crate::exchanges::http_client::{
    build_low_latency_client, build_patient_client, decimal_field, fmt_decimal_wire, json_decimal,
    json_or_status, parse_level_pairs,
};
use crate::exchanges::signing::{hmac_sha512_hex, sha512_hex};
use crate::exchanges::traits::*;
use crate::exchanges::websocket_manager::{ParsedQuote, WsKeepAlive, start_combined_json_quotes};
use async_trait::async_trait;
use reqwest::{Client, Method};
use rust_decimal::Decimal;
use serde_json::{Value, json};
use std::time::Duration;
use tokio::sync::broadcast;
use uuid::Uuid;

const GATE_REST: &str = "https://api.gateio.ws";
const GATE_WS: &str = "wss://api.gateio.ws/ws/v4/";

pub struct GateExchange {
    client: Client,
    meta_client: Client,
    api_key: String,
    secret_key: String,
    base_url: String,
}

impl GateExchange {
    pub fn new(api_key: String, secret_key: String) -> Self {
        Self {
            client: build_low_latency_client(),
            meta_client: build_patient_client(),
            api_key,
            secret_key,
            base_url: crate::latency::resolve_cex_base_url("gate", GATE_REST),
        }
    }

    async fn public_get(&self, path_and_query: &str) -> ExchangeResult<Value> {
        let url = format!("{}{}", self.base_url, path_and_query);
        json_or_status(self.client.get(url).send().await?).await
    }

    /// Startup metadata and candles, which are not latency-critical. Gate's API
    /// sits in Tokyo, and from a distant host its TLS handshake alone runs
    /// ~0.9 s (measured 2026-09-11) - past the low-latency client's 500 ms
    /// connect budget, which refuses the request outright.
    async fn meta_get(&self, path_and_query: &str) -> ExchangeResult<Value> {
        let url = format!("{}{}", self.base_url, path_and_query);
        json_or_status(self.meta_client.get(url).send().await?).await
    }

    async fn signed(
        &self,
        method: Method,
        path: &str,
        query: &str,
        body: Option<&Value>,
    ) -> ExchangeResult<Value> {
        let body_str = body.map(Value::to_string).unwrap_or_default();
        let timestamp = chrono::Utc::now().timestamp().to_string();
        let signature = hmac_sha512_hex(
            &self.secret_key,
            &gate_prehash(method.as_str(), path, query, &body_str, &timestamp),
        );
        let url = if query.is_empty() {
            format!("{}{}", self.base_url, path)
        } else {
            format!("{}{}?{}", self.base_url, path, query)
        };
        let mut request = self
            .client
            .request(method, url)
            .header("KEY", &self.api_key)
            .header("Timestamp", timestamp)
            .header("SIGN", signature)
            .header("Accept", "application/json")
            .header("Content-Type", "application/json");
        if !body_str.is_empty() {
            request = request.body(body_str);
        }
        // Gate reports failures as HTTP 4xx with `{"label","message"}`, which
        // `json_or_status` turns into an error carrying the venue's own words.
        json_or_status(request.send().await?).await
    }

    fn map_interval(interval: &str) -> &'static str {
        match interval {
            "1m" => "1m",
            "5m" => "5m",
            "15m" => "15m",
            "30m" => "30m",
            "1h" => "1h",
            "4h" => "4h",
            "8h" => "8h",
            "1d" => "1d",
            "1w" => "7d",
            _ => "1m",
        }
    }
}

fn gate_prehash(method: &str, path: &str, query: &str, body: &str, timestamp: &str) -> String {
    format!(
        "{method}\n{path}\n{query}\n{}\n{timestamp}",
        sha512_hex(body)
    )
}

fn gate_order(value: &Value, symbol: &str) -> ExchangeResult<OrderResponse> {
    let id = value
        .get("id")
        .and_then(Value::as_str)
        .filter(|id| !id.is_empty())
        .ok_or_else(|| format!("Gate order response missing id: {value}"))?;
    let quantity = decimal_field(value, "amount");
    // `filled_amount` is the direct figure; older responses only carry `left`.
    // With neither present, report nothing filled rather than inferring a fill
    // from `amount - 0`.
    let filled_quantity = json_decimal(&value["filled_amount"])
        .or_else(|| json_decimal(&value["left"]).map(|left| quantity - left))
        .unwrap_or(Decimal::ZERO);
    let average = decimal_field(value, "avg_deal_price");
    let status = match value.get("status").and_then(Value::as_str).unwrap_or("") {
        "closed" => OrderStatus::Filled,
        "cancelled" => OrderStatus::Canceled,
        "open" if filled_quantity > Decimal::ZERO => OrderStatus::PartiallyFilled,
        "open" => OrderStatus::New,
        other => {
            tracing::warn!(target: "gate", status = other, "unknown Gate order status; treating as New");
            OrderStatus::New
        }
    };
    Ok(OrderResponse {
        id: id.to_string(),
        symbol: symbol.to_string(),
        side: match value.get("side").and_then(Value::as_str) {
            Some("sell") => OrderSide::Sell,
            _ => OrderSide::Buy,
        },
        quantity,
        filled_quantity,
        price: if average > Decimal::ZERO {
            average
        } else {
            decimal_field(value, "price")
        },
        status,
        created_at: chrono::Utc::now(),
    })
}

fn parse_book_ticker(value: &Value) -> Option<ParsedQuote> {
    if value.get("channel")?.as_str()? != "spot.book_ticker"
        || value.get("event")?.as_str()? != "update"
    {
        return None;
    }
    let result = value.get("result")?;
    Some(ParsedQuote {
        symbol: result.get("s")?.as_str()?.to_string(),
        bid_price: json_decimal(result.get("b")?)?,
        ask_price: json_decimal(result.get("a")?)?,
        bid_size: result.get("B").and_then(json_decimal).unwrap_or(Decimal::ONE),
        ask_size: result.get("A").and_then(json_decimal).unwrap_or(Decimal::ONE),
    })
}

#[async_trait]
impl Exchange for GateExchange {
    fn get_type(&self) -> ExchangeType {
        ExchangeType::Gate
    }

    async fn get_symbols(&self) -> ExchangeResult<Vec<String>> {
        let response = self.meta_get("/api/v4/spot/currency_pairs").await?;
        Ok(response
            .as_array()
            .map(|rows| {
                rows.iter()
                    .filter(|row| row["trade_status"].as_str() == Some("tradable"))
                    .filter_map(|row| row["id"].as_str().map(str::to_string))
                    .collect()
            })
            .unwrap_or_default())
    }

    async fn get_symbol_filters(
        &self,
        symbol: &str,
    ) -> ExchangeResult<crate::venue_filters::SymbolFilters> {
        // Gate reports precision as decimal-place counts, so they map straight
        // onto the engine's scales.
        let pair = self
            .meta_get(&format!("/api/v4/spot/currency_pairs/{symbol}"))
            .await?;
        let price_scale = pair["precision"]
            .as_u64()
            .ok_or_else(|| format!("Gate {symbol}: missing precision"))? as u32;
        let quantity_scale = pair["amount_precision"]
            .as_u64()
            .ok_or_else(|| format!("Gate {symbol}: missing amount_precision"))?
            as u32;
        Ok(crate::venue_filters::SymbolFilters {
            quantity_scale,
            price_scale,
            min_notional: json_decimal(&pair["min_quote_amount"]),
            min_qty: json_decimal(&pair["min_base_amount"]),
        })
    }

    async fn get_market_data(&self, symbol: &str) -> ExchangeResult<MarketData> {
        let response = self
            .public_get(&format!("/api/v4/spot/tickers?currency_pair={symbol}"))
            .await?;
        let ticker = response
            .as_array()
            .and_then(|rows| rows.first())
            .ok_or_else(|| format!("Gate ticker: no data for {symbol}"))?;
        Ok(MarketData {
            symbol: symbol.to_string(),
            price: decimal_field(ticker, "last"),
            bid_price: decimal_field(ticker, "highest_bid"),
            ask_price: decimal_field(ticker, "lowest_ask"),
            volume: decimal_field(ticker, "base_volume"),
            timestamp: chrono::Utc::now(),
        })
    }

    fn supports_order_book(&self) -> bool {
        true
    }

    async fn get_order_book(&self, symbol: &str, depth: u32) -> ExchangeResult<OrderBookData> {
        let limit = depth.clamp(1, 100);
        let book = self
            .public_get(&format!(
                "/api/v4/spot/order_book?currency_pair={symbol}&limit={limit}"
            ))
            .await?;
        Ok(OrderBookData {
            symbol: symbol.to_string(),
            bids: parse_level_pairs(&book["bids"]),
            asks: parse_level_pairs(&book["asks"]),
        })
    }

    async fn place_order(&self, order: OrderRequest) -> ExchangeResult<OrderResponse> {
        let mut body = json!({
            "currency_pair": order.symbol,
            "account": "spot",
            "side": match order.side { OrderSide::Buy => "buy", OrderSide::Sell => "sell" },
            "amount": fmt_decimal_wire(order.quantity),
        });
        match order.order_type {
            OrderType::Market => {
                if matches!(order.side, OrderSide::Buy) {
                    return Err("Gate sizes market BUY orders in the quote currency; the engine \
                                sizes in base units, so use a limit IOC order instead"
                        .into());
                }
                body["type"] = json!("market");
                body["time_in_force"] = json!("ioc");
            }
            OrderType::Limit => {
                let price = order.price.ok_or("Gate: limit orders require a price")?;
                body["type"] = json!("limit");
                body["price"] = json!(fmt_decimal_wire(price));
                body["time_in_force"] = json!(match order.time_in_force {
                    Some(TimeInForce::IOC) => "ioc",
                    Some(TimeInForce::FOK) => "fok",
                    Some(TimeInForce::PostOnly) => "poc",
                    _ => "gtc",
                });
            }
            _ => return Err("Gate: only market and limit orders are wired".into()),
        }
        let response = self
            .signed(Method::POST, "/api/v4/spot/orders", "", Some(&body))
            .await?;
        gate_order(&response, &order.symbol)
    }

    async fn cancel_order(&self, symbol: &str, order_id: &str) -> ExchangeResult<()> {
        self.signed(
            Method::DELETE,
            &format!("/api/v4/spot/orders/{order_id}"),
            &format!("currency_pair={symbol}"),
            None,
        )
        .await?;
        Ok(())
    }

    async fn get_order(&self, symbol: &str, order_id: &str) -> ExchangeResult<OrderResponse> {
        let response = self
            .signed(
                Method::GET,
                &format!("/api/v4/spot/orders/{order_id}"),
                &format!("currency_pair={symbol}"),
                None,
            )
            .await?;
        gate_order(&response, symbol)
    }

    async fn get_balances(&self) -> ExchangeResult<Vec<AccountBalance>> {
        let response = self
            .signed(Method::GET, "/api/v4/spot/accounts", "", None)
            .await?;
        Ok(response
            .as_array()
            .map(|rows| {
                rows.iter()
                    .filter_map(|row| {
                        Some(AccountBalance {
                            asset: row["currency"].as_str()?.to_string(),
                            free: decimal_field(row, "available"),
                            locked: decimal_field(row, "locked"),
                        })
                    })
                    .collect()
            })
            .unwrap_or_default())
    }

    async fn get_positions(&self) -> ExchangeResult<Vec<Position>> {
        Err("Gate positions not supported for spot".into())
    }

    async fn set_leverage(&self, _symbol: &str, _leverage: u32) -> ExchangeResult<()> {
        Err("Gate leverage not supported for spot".into())
    }

    async fn get_klines(
        &self,
        symbol: &str,
        interval: &str,
        limit: Option<u32>,
    ) -> ExchangeResult<Vec<Kline>> {
        let response = self
            .meta_get(&format!(
                "/api/v4/spot/candlesticks?currency_pair={symbol}&interval={}&limit={}",
                Self::map_interval(interval),
                limit.unwrap_or(200).clamp(1, 1000)
            ))
            .await?;
        let interval_ms = interval_millis(interval);
        // Row: [t_sec, quote_volume, close, high, low, open, base_volume, closed].
        Ok(response
            .as_array()
            .map(|rows| {
                rows.iter()
                    .filter_map(|row| {
                        let row = row.as_array()?;
                        let open_time = row.first()?.as_str()?.parse::<i64>().ok()? * 1000;
                        Some(Kline {
                            open_time,
                            close_time: open_time + interval_ms,
                            open: json_decimal(row.get(5)?)?,
                            high: json_decimal(row.get(3)?)?,
                            low: json_decimal(row.get(4)?)?,
                            close: json_decimal(row.get(2)?)?,
                            volume: json_decimal(row.get(6)?)?,
                        })
                    })
                    .collect()
            })
            .unwrap_or_default())
    }

    async fn start_kline_websocket(
        &self,
        _symbol: &str,
        _timeframe: &str,
        _bot_id: Uuid,
        _signal_sender: broadcast::Sender<WebSocketSignal>,
    ) -> ExchangeResult<()> {
        Err("Gate kline websocket not implemented; klines come from REST".into())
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

    /// `spot.book_ticker` pushes every best-bid/ask change with sizes and
    /// names the pair in each update, so one socket carries the universe.
    async fn start_quote_websocket_batch(
        &self,
        symbols: &[String],
        signal_sender: broadcast::Sender<QuoteSignal>,
    ) -> ExchangeResult<bool> {
        if symbols.is_empty() {
            return Ok(false);
        }
        for chunk in symbols.chunks(100) {
            start_combined_json_quotes(
                GATE_WS.to_string(),
                vec![json!({
                    "time": chrono::Utc::now().timestamp(),
                    "channel": "spot.book_ticker",
                    "event": "subscribe",
                    "payload": chunk,
                })],
                WsKeepAlive::Frame {
                    interval: Duration::from_secs(20),
                },
                ExchangeType::Gate,
                parse_book_ticker,
                signal_sender.clone(),
            );
        }
        Ok(true)
    }

    async fn stop_kline_websocket(&self, _bot_id: Uuid) -> ExchangeResult<()> {
        Ok(())
    }
}

pub(crate) fn interval_millis(interval: &str) -> i64 {
    match interval {
        "1m" => 60_000,
        "3m" => 180_000,
        "5m" => 300_000,
        "15m" => 900_000,
        "30m" => 1_800_000,
        "1h" => 3_600_000,
        "2h" => 7_200_000,
        "4h" => 14_400_000,
        "8h" => 28_800_000,
        "12h" => 43_200_000,
        "1d" => 86_400_000,
        "1w" => 604_800_000,
        _ => 60_000,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    #[test]
    fn empty_body_hashes_to_sha512_of_the_empty_string() {
        let prehash = gate_prehash("GET", "/api/v4/spot/accounts", "", "", "1700000000");
        assert_eq!(
            prehash,
            "GET\n/api/v4/spot/accounts\n\n\
             cf83e1357eefb8bdf1542850d66d8007d620e4050b5715dc83f4a921d36ce9ce\
             47d0d13c5d85f2b0ff8318d2877eec2f63b931bd47417a81a538327af927da3e\
             \n1700000000"
        );
    }

    #[test]
    fn book_ticker_update_parses_from_a_live_frame() {
        let frame: Value = serde_json::from_str(
            r#"{"time":1789129463,"channel":"spot.book_ticker","event":"update","result":{"t":1789129463254,"u":39717293313,"s":"BTC_USDT","b":"76987.8","B":"0.083583","a":"76987.9","A":"0.156935"}}"#,
        )
        .unwrap();
        let quote = parse_book_ticker(&frame).unwrap();
        assert_eq!(quote.symbol, "BTC_USDT");
        assert_eq!(quote.bid_price, dec!(76987.8));
        assert_eq!(quote.ask_size, dec!(0.156935));
    }

    #[test]
    fn subscribe_ack_is_not_a_quote() {
        let frame: Value = serde_json::from_str(
            r#"{"time":1789129463,"channel":"spot.book_ticker","event":"subscribe","result":{"status":"success"}}"#,
        )
        .unwrap();
        assert!(parse_book_ticker(&frame).is_none());
    }

    #[test]
    fn open_order_with_fills_is_partially_filled() {
        let order = gate_order(
            &json!({"id": "123", "status": "open", "side": "buy", "amount": "2",
                    "left": "0.5", "price": "10", "avg_deal_price": "9.9"}),
            "BTC_USDT",
        )
        .unwrap();
        assert!(matches!(order.status, OrderStatus::PartiallyFilled));
        assert_eq!(order.filled_quantity, dec!(1.5));
        assert_eq!(order.price, dec!(9.9));
    }

    #[test]
    fn missing_fill_fields_report_nothing_filled() {
        let order = gate_order(
            &json!({"id": "1", "status": "open", "amount": "2"}),
            "BTC_USDT",
        )
        .unwrap();
        assert_eq!(order.filled_quantity, Decimal::ZERO);
    }
}
