//! Bitstamp spot, REST API v2, lowercase `btcusdt` symbol form.
//!
//! Every private call is a form-encoded POST signed with HMAC-SHA256 (lowercase
//! hex) over `"BITSTAMP " + key + METHOD + host + path + query + content_type +
//! nonce + timestamp + "v2" + body`. The content type is part of the signed
//! string *only when there is a body*, and must then not be sent as a header
//! either - a request that includes it with an empty body fails the signature
//! check.
//!
//! Unlike Gate/HTX/Bitget, Bitstamp market orders are sized in base units on
//! both sides, so market buys are supported.

use crate::exchanges::gate::interval_millis;
use crate::exchanges::http_client::{
    build_low_latency_client, decimal_field, fmt_decimal_wire, json_decimal, json_or_status,
    parse_level_pairs,
};
use crate::exchanges::signing::{hmac_sha256_hex, percent_encode};
use crate::exchanges::traits::*;
use crate::exchanges::websocket_manager::{ParsedQuote, WsKeepAlive, start_combined_json_quotes};
use async_trait::async_trait;
use reqwest::Client;
use rust_decimal::Decimal;
use serde_json::{Value, json};
use std::time::Duration;
use tokio::sync::{OnceCell, broadcast};
use uuid::Uuid;

const BITSTAMP_REST: &str = "https://www.bitstamp.net";
const BITSTAMP_WS: &str = "wss://ws.bitstamp.net";
const FORM_CONTENT_TYPE: &str = "application/x-www-form-urlencoded";
/// Quote currencies Bitstamp lists, longest first so `usdt` wins over `usd`.
const QUOTES: &[&str] = &["usdt", "usdc", "pyusd", "usd", "eur", "gbp", "btc", "eth"];

pub struct BitstampExchange {
    client: Client,
    api_key: String,
    secret_key: String,
    base_url: String,
    /// `trading-pairs-info` (~65 KB, every pair), fetched once per adapter
    /// rather than once per pair's filter lookup.
    pairs_info: OnceCell<Value>,
}

/// Split a Bitstamp pair (`btcusdt`) into base and quote.
fn split_pair(symbol: &str) -> (String, String) {
    let lower = symbol.to_lowercase();
    for quote in QUOTES {
        if lower.len() > quote.len() && lower.ends_with(quote) {
            return (lower[..lower.len() - quote.len()].to_string(), quote.to_string());
        }
    }
    (lower, String::new())
}

fn bitstamp_message(
    api_key: &str,
    host: &str,
    path: &str,
    nonce: &str,
    timestamp: &str,
    body: &str,
) -> String {
    let content_type = if body.is_empty() { "" } else { FORM_CONTENT_TYPE };
    format!("BITSTAMP {api_key}POST{host}{path}{content_type}{nonce}{timestamp}v2{body}")
}

fn bitstamp_check(response: Value) -> ExchangeResult<Value> {
    if response.get("status").and_then(Value::as_str) == Some("error") {
        let reason = response
            .get("reason")
            .map(|r| r.to_string())
            .unwrap_or_default();
        return Err(format!("Bitstamp error: {reason}").into());
    }
    Ok(response)
}

impl BitstampExchange {
    pub fn new(api_key: String, secret_key: String) -> Self {
        Self {
            client: build_low_latency_client(),
            api_key,
            secret_key,
            base_url: crate::latency::resolve_cex_base_url("bitstamp", BITSTAMP_REST),
            pairs_info: OnceCell::new(),
        }
    }

    async fn trading_pairs(&self) -> ExchangeResult<&Value> {
        self.pairs_info
            .get_or_try_init(|| self.public_get("/api/v2/trading-pairs-info/"))
            .await
    }

    async fn public_get(&self, path_and_query: &str) -> ExchangeResult<Value> {
        let url = format!("{}{}", self.base_url, path_and_query);
        bitstamp_check(json_or_status(self.client.get(url).send().await?).await?)
    }

    async fn signed_post(&self, path: &str, params: &[(&str, String)]) -> ExchangeResult<Value> {
        let body = params
            .iter()
            .map(|(key, value)| format!("{key}={}", percent_encode(value)))
            .collect::<Vec<_>>()
            .join("&");
        let host = self.base_url.trim_start_matches("https://");
        let nonce = Uuid::new_v4().to_string();
        let timestamp = chrono::Utc::now().timestamp_millis().to_string();
        let signature = hmac_sha256_hex(
            &self.secret_key,
            &bitstamp_message(&self.api_key, host, path, &nonce, &timestamp, &body),
        );
        let mut request = self
            .client
            .post(format!("{}{}", self.base_url, path))
            .header("X-Auth", format!("BITSTAMP {}", self.api_key))
            .header("X-Auth-Signature", signature)
            .header("X-Auth-Nonce", nonce)
            .header("X-Auth-Timestamp", timestamp)
            .header("X-Auth-Version", "v2");
        if !body.is_empty() {
            request = request.header("Content-Type", FORM_CONTENT_TYPE).body(body);
        }
        bitstamp_check(json_or_status(request.send().await?).await?)
    }

    async fn pair_info(&self, symbol: &str) -> ExchangeResult<Value> {
        let pairs = self.trading_pairs().await?;
        pairs
            .as_array()
            .and_then(|rows| rows.iter().find(|row| row["url_symbol"].as_str() == Some(symbol)))
            .cloned()
            .ok_or_else(|| format!("Bitstamp: unknown pair {symbol}").into())
    }

    fn step_seconds(interval: &str) -> u32 {
        match interval {
            "1m" => 60,
            "3m" => 180,
            "5m" => 300,
            "15m" => 900,
            "30m" => 1800,
            "1h" => 3600,
            "2h" => 7200,
            "4h" => 14400,
            "12h" => 43200,
            "1d" => 86400,
            _ => 60,
        }
    }
}

/// Fold an `order_status` response into an `OrderResponse`. Fills are listed
/// per transaction under a key named after the *base* currency (`"btc"`), so
/// the filled quantity and average price are summed from those.
fn bitstamp_order(value: &Value, symbol: &str, order_id: &str) -> OrderResponse {
    let (base, _) = split_pair(symbol);
    let mut filled = Decimal::ZERO;
    let mut notional = Decimal::ZERO;
    for tx in value["transactions"].as_array().unwrap_or(&vec![]) {
        let amount = decimal_field(tx, &base);
        filled += amount;
        notional += amount * decimal_field(tx, "price");
    }
    let remaining = decimal_field(value, "amount_remaining");
    let status = match value["status"].as_str().unwrap_or("") {
        "Finished" => OrderStatus::Filled,
        "Canceled" | "Expired" => OrderStatus::Canceled,
        "Open" if filled > Decimal::ZERO => OrderStatus::PartiallyFilled,
        "Open" => OrderStatus::New,
        other => {
            tracing::warn!(target: "bitstamp", status = other, "unknown Bitstamp order status; treating as New");
            OrderStatus::New
        }
    };
    OrderResponse {
        id: order_id.to_string(),
        symbol: symbol.to_string(),
        side: match value["type"].as_str() {
            Some("1") => OrderSide::Sell,
            _ => OrderSide::Buy,
        },
        quantity: filled + remaining,
        filled_quantity: filled,
        price: if filled > Decimal::ZERO {
            notional / filled
        } else {
            decimal_field(value, "price")
        },
        status,
        created_at: chrono::Utc::now(),
    }
}

/// `order_book_{pair}` pushes the top 100 levels on every change; the first
/// level of each side is the quote. The pair is in the channel name.
fn parse_order_book(value: &Value) -> Option<ParsedQuote> {
    if value.get("event")?.as_str()? != "data" {
        return None;
    }
    let symbol = value
        .get("channel")?
        .as_str()?
        .strip_prefix("order_book_")?
        .to_string();
    let data = value.get("data")?;
    let (bid_price, bid_size) = *parse_level_pairs(data.get("bids")?).first()?;
    let (ask_price, ask_size) = *parse_level_pairs(data.get("asks")?).first()?;
    Some(ParsedQuote {
        symbol,
        bid_price,
        ask_price,
        bid_size,
        ask_size,
    })
}

#[async_trait]
impl Exchange for BitstampExchange {
    fn get_type(&self) -> ExchangeType {
        ExchangeType::Bitstamp
    }

    async fn get_symbols(&self) -> ExchangeResult<Vec<String>> {
        let pairs = self.trading_pairs().await?;
        Ok(pairs
            .as_array()
            .map(|rows| {
                rows.iter()
                    .filter(|row| row["trading"].as_str() == Some("Enabled"))
                    .filter_map(|row| row["url_symbol"].as_str().map(str::to_string))
                    .collect()
            })
            .unwrap_or_default())
    }

    async fn get_symbol_filters(
        &self,
        symbol: &str,
    ) -> ExchangeResult<crate::venue_filters::SymbolFilters> {
        let info = self.pair_info(symbol).await?;
        // `minimum_order` reads like "10.00000 USD" - a notional in the quote.
        let min_notional = info["minimum_order"]
            .as_str()
            .and_then(|raw| raw.split_whitespace().next())
            .and_then(|raw| raw.parse::<Decimal>().ok());
        Ok(crate::venue_filters::SymbolFilters {
            quantity_scale: info["base_decimals"]
                .as_u64()
                .ok_or_else(|| format!("Bitstamp {symbol}: missing base_decimals"))?
                as u32,
            price_scale: info["counter_decimals"]
                .as_u64()
                .ok_or_else(|| format!("Bitstamp {symbol}: missing counter_decimals"))?
                as u32,
            min_notional,
            min_qty: None,
        })
    }

    async fn get_market_data(&self, symbol: &str) -> ExchangeResult<MarketData> {
        let ticker = self
            .public_get(&format!("/api/v2/ticker/{symbol}/"))
            .await?;
        Ok(MarketData {
            symbol: symbol.to_string(),
            price: decimal_field(&ticker, "last"),
            bid_price: decimal_field(&ticker, "bid"),
            ask_price: decimal_field(&ticker, "ask"),
            volume: decimal_field(&ticker, "volume"),
            timestamp: chrono::Utc::now(),
        })
    }

    fn supports_order_book(&self) -> bool {
        true
    }

    async fn get_order_book(&self, symbol: &str, depth: u32) -> ExchangeResult<OrderBookData> {
        let book = self
            .public_get(&format!("/api/v2/order_book/{symbol}/"))
            .await?;
        let depth = depth.max(1) as usize;
        let mut bids = parse_level_pairs(&book["bids"]);
        let mut asks = parse_level_pairs(&book["asks"]);
        bids.truncate(depth);
        asks.truncate(depth);
        Ok(OrderBookData {
            symbol: symbol.to_string(),
            bids,
            asks,
        })
    }

    async fn place_order(&self, order: OrderRequest) -> ExchangeResult<OrderResponse> {
        let side = match order.side {
            OrderSide::Buy => "buy",
            OrderSide::Sell => "sell",
        };
        let mut params = vec![("amount", fmt_decimal_wire(order.quantity))];
        let path = match order.order_type {
            OrderType::Market => format!("/api/v2/{side}/market/{}/", order.symbol),
            OrderType::Limit => {
                let price = order.price.ok_or("Bitstamp: limit orders require a price")?;
                params.push(("price", fmt_decimal_wire(price)));
                match order.time_in_force {
                    Some(TimeInForce::IOC) => params.push(("ioc_order", "True".to_string())),
                    Some(TimeInForce::FOK) => params.push(("fok_order", "True".to_string())),
                    Some(TimeInForce::PostOnly) => params.push(("moc_order", "True".to_string())),
                    _ => {}
                }
                format!("/api/v2/{side}/{}/", order.symbol)
            }
            _ => return Err("Bitstamp: only market and limit orders are wired".into()),
        };
        let response = self.signed_post(&path, &params).await?;
        let order_id = response["id"]
            .as_str()
            .map(str::to_string)
            .or_else(|| response["id"].as_i64().map(|id| id.to_string()))
            .ok_or_else(|| format!("Bitstamp place_order: missing id in {response}"))?;
        Ok(OrderResponse {
            id: order_id,
            symbol: order.symbol,
            side: order.side,
            quantity: order.quantity,
            filled_quantity: Decimal::ZERO,
            price: json_decimal(&response["price"]).unwrap_or(order.price.unwrap_or_default()),
            status: OrderStatus::New,
            created_at: chrono::Utc::now(),
        })
    }

    async fn cancel_order(&self, _symbol: &str, order_id: &str) -> ExchangeResult<()> {
        self.signed_post("/api/v2/cancel_order/", &[("id", order_id.to_string())])
            .await?;
        Ok(())
    }

    async fn get_order(&self, symbol: &str, order_id: &str) -> ExchangeResult<OrderResponse> {
        let response = self
            .signed_post("/api/v2/order_status/", &[("id", order_id.to_string())])
            .await?;
        Ok(bitstamp_order(&response, symbol, order_id))
    }

    async fn get_balances(&self) -> ExchangeResult<Vec<AccountBalance>> {
        let response = self.signed_post("/api/v2/account_balances/", &[]).await?;
        Ok(response
            .as_array()
            .map(|rows| {
                rows.iter()
                    .filter_map(|row| {
                        Some(AccountBalance {
                            asset: row["currency"].as_str()?.to_uppercase(),
                            free: decimal_field(row, "available"),
                            locked: decimal_field(row, "reserved"),
                        })
                    })
                    .collect()
            })
            .unwrap_or_default())
    }

    async fn get_positions(&self) -> ExchangeResult<Vec<Position>> {
        Err("Bitstamp positions not supported for spot".into())
    }

    async fn set_leverage(&self, _symbol: &str, _leverage: u32) -> ExchangeResult<()> {
        Err("Bitstamp leverage not supported for spot".into())
    }

    async fn get_klines(
        &self,
        symbol: &str,
        interval: &str,
        limit: Option<u32>,
    ) -> ExchangeResult<Vec<Kline>> {
        let response = self
            .public_get(&format!(
                "/api/v2/ohlc/{symbol}/?step={}&limit={}",
                Self::step_seconds(interval),
                limit.unwrap_or(200).clamp(1, 1000)
            ))
            .await?;
        let interval_ms = interval_millis(interval);
        Ok(response["data"]["ohlc"]
            .as_array()
            .map(|rows| {
                rows.iter()
                    .filter_map(|row| {
                        let open_time = json_decimal(&row["timestamp"])?.to_string().parse::<i64>().ok()? * 1000;
                        Some(Kline {
                            open_time,
                            close_time: open_time + interval_ms,
                            open: json_decimal(&row["open"])?,
                            high: json_decimal(&row["high"])?,
                            low: json_decimal(&row["low"])?,
                            close: json_decimal(&row["close"])?,
                            volume: json_decimal(&row["volume"])?,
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
        Err("Bitstamp kline websocket not implemented; klines come from REST".into())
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
            start_combined_json_quotes(
                BITSTAMP_WS.to_string(),
                chunk
                    .iter()
                    .map(|s| {
                        json!({"event": "bts:subscribe", "data": {"channel": format!("order_book_{s}")}})
                    })
                    .collect(),
                WsKeepAlive::Json {
                    payload: json!({"event": "bts:heartbeat"}),
                    interval: Duration::from_secs(20),
                },
                ExchangeType::Bitstamp,
                parse_order_book,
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
    fn content_type_is_signed_only_with_a_body() {
        assert_eq!(
            bitstamp_message("KEY", "www.bitstamp.net", "/api/v2/account_balances/", "n", "1", ""),
            "BITSTAMP KEYPOSTwww.bitstamp.net/api/v2/account_balances/n1v2"
        );
        assert_eq!(
            bitstamp_message("KEY", "www.bitstamp.net", "/api/v2/cancel_order/", "n", "1", "id=5"),
            "BITSTAMP KEYPOSTwww.bitstamp.net/api/v2/cancel_order/\
             application/x-www-form-urlencodedn1v2id=5"
        );
    }

    #[test]
    fn pairs_split_on_the_longest_quote() {
        assert_eq!(split_pair("btcusdt"), ("btc".to_string(), "usdt".to_string()));
        assert_eq!(split_pair("ethusd"), ("eth".to_string(), "usd".to_string()));
    }

    #[test]
    fn order_status_sums_fills_from_base_keyed_transactions() {
        let order = bitstamp_order(
            &json!({"status": "Open", "amount_remaining": "0.5", "transactions": [
                {"tid": 1, "price": "100", "btc": "0.25", "usdt": "25"},
                {"tid": 2, "price": "102", "btc": "0.25", "usdt": "25.5"}]}),
            "btcusdt",
            "9",
        );
        assert!(matches!(order.status, OrderStatus::PartiallyFilled));
        assert_eq!(order.filled_quantity, dec!(0.5));
        assert_eq!(order.quantity, dec!(1.0));
        assert_eq!(order.price, dec!(101));
    }

    #[test]
    fn order_book_frame_yields_the_top_of_book() {
        let frame: Value = serde_json::from_str(
            r#"{"data":{"timestamp":"1789129462","bids":[["76963.60","0.00290000"],["76956.39","0.01923302"]],"asks":[["76990.10","0.1"]]},"channel":"order_book_btcusdt","event":"data"}"#,
        )
        .unwrap();
        let quote = parse_order_book(&frame).unwrap();
        assert_eq!(quote.symbol, "btcusdt");
        assert_eq!(quote.bid_price, dec!(76963.60));
        assert_eq!(quote.ask_price, dec!(76990.10));
    }
}
