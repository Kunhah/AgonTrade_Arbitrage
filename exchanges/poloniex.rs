//! Poloniex spot, REST API v3, `BTC_USDT` symbol form.
//!
//! Signing is HMAC-SHA256 (base64) over `METHOD\npath\nparams`, where `params`
//! is the sorted query string *including* `signTimestamp` for requests without
//! a body, and `requestBody=<json>&signTimestamp=<ts>` for requests with one.
//! The timestamp also travels as a header, alongside `signatureMethod` and
//! `signatureVersion`.
//!
//! A market BUY takes `amount` in the quote currency (only market SELL takes a
//! base `quantity`), so market buys are refused.

use crate::exchanges::gate::interval_millis;
use crate::exchanges::http_client::{
    build_low_latency_client, decimal_field, fmt_decimal_wire, json_decimal, json_or_status,
    parse_level_pairs,
};
use crate::exchanges::signing::{hmac_sha256_base64, sorted_query};
use crate::exchanges::traits::*;
use crate::exchanges::websocket_manager::{ParsedQuote, WsKeepAlive, start_combined_json_quotes};
use async_trait::async_trait;
use reqwest::{Client, Method};
use rust_decimal::Decimal;
use serde_json::{Value, json};
use std::time::Duration;
use tokio::sync::broadcast;
use uuid::Uuid;

const POLONIEX_REST: &str = "https://api.poloniex.com";
const POLONIEX_WS: &str = "wss://ws.poloniex.com/ws/public";

pub struct PoloniexExchange {
    client: Client,
    api_key: String,
    secret_key: String,
    base_url: String,
}

/// The string Poloniex signs. `query` excludes `signTimestamp`; it is merged
/// in here, in sorted position, exactly as the venue does.
fn poloniex_prehash(
    method: &str,
    path: &str,
    query: &[(&str, String)],
    body: &str,
    timestamp: &str,
) -> String {
    let params = if body.is_empty() {
        let mut all: Vec<(&str, String)> = query.to_vec();
        all.push(("signTimestamp", timestamp.to_string()));
        sorted_query(&all)
    } else {
        format!("requestBody={body}&signTimestamp={timestamp}")
    };
    format!("{method}\n{path}\n{params}")
}

impl PoloniexExchange {
    pub fn new(api_key: String, secret_key: String) -> Self {
        Self {
            client: build_low_latency_client(),
            api_key,
            secret_key,
            base_url: crate::latency::resolve_cex_base_url("poloniex", POLONIEX_REST),
        }
    }

    async fn public_get(&self, path_and_query: &str) -> ExchangeResult<Value> {
        let url = format!("{}{}", self.base_url, path_and_query);
        json_or_status(self.client.get(url).send().await?).await
    }

    async fn signed(
        &self,
        method: Method,
        path: &str,
        query: &[(&str, String)],
        body: Option<&Value>,
    ) -> ExchangeResult<Value> {
        let body_str = body.map(Value::to_string).unwrap_or_default();
        let timestamp = chrono::Utc::now().timestamp_millis().to_string();
        let signature = hmac_sha256_base64(
            &self.secret_key,
            &poloniex_prehash(method.as_str(), path, query, &body_str, &timestamp),
        );
        let url = if query.is_empty() {
            format!("{}{}", self.base_url, path)
        } else {
            format!("{}{}?{}", self.base_url, path, sorted_query(query))
        };
        let mut request = self
            .client
            .request(method, url)
            .header("key", &self.api_key)
            .header("signatureMethod", "HmacSHA256")
            .header("signatureVersion", "2")
            .header("signTimestamp", timestamp)
            .header("signature", signature)
            .header("Content-Type", "application/json");
        if !body_str.is_empty() {
            request = request.body(body_str);
        }
        // Errors are HTTP 4xx with `{"code","message"}`.
        json_or_status(request.send().await?).await
    }

    fn map_interval(interval: &str) -> &'static str {
        match interval {
            "1m" => "MINUTE_1",
            "5m" => "MINUTE_5",
            "15m" => "MINUTE_15",
            "30m" => "MINUTE_30",
            "1h" => "HOUR_1",
            "2h" => "HOUR_2",
            "4h" => "HOUR_4",
            "12h" => "HOUR_12",
            "1d" => "DAY_1",
            "1w" => "WEEK_1",
            _ => "MINUTE_1",
        }
    }
}

fn poloniex_order(value: &Value, symbol: &str, order_id: &str) -> OrderResponse {
    let filled = decimal_field(value, "filledQuantity");
    let status = match value["state"].as_str().unwrap_or("") {
        "FILLED" => OrderStatus::Filled,
        "PARTIALLY_FILLED" => OrderStatus::PartiallyFilled,
        "CANCELED" | "PARTIALLY_CANCELED" => OrderStatus::Canceled,
        "FAILED" => OrderStatus::Rejected,
        "NEW" | "PENDING_CANCEL" => OrderStatus::New,
        other => {
            tracing::warn!(target: "poloniex", status = other, "unknown Poloniex order state; treating as New");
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
        quantity: decimal_field(value, "quantity"),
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

/// REST order books are a flat `[price, qty, price, qty, ...]` array.
fn parse_flat_levels(node: &Value) -> Vec<(Decimal, Decimal)> {
    node.as_array()
        .map(|flat| {
            flat.chunks(2)
                .filter_map(|pair| Some((json_decimal(pair.first()?)?, json_decimal(pair.get(1)?)?)))
                .filter(|(price, qty)| *price > Decimal::ZERO && *qty > Decimal::ZERO)
                .collect()
        })
        .unwrap_or_default()
}

/// The `book` channel pushes a top-N snapshot per change.
fn parse_book(value: &Value) -> Option<ParsedQuote> {
    if value.get("channel")?.as_str()? != "book" {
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
impl Exchange for PoloniexExchange {
    fn get_type(&self) -> ExchangeType {
        ExchangeType::Poloniex
    }

    async fn get_symbols(&self) -> ExchangeResult<Vec<String>> {
        let response = self.public_get("/markets").await?;
        Ok(response
            .as_array()
            .map(|rows| {
                rows.iter()
                    .filter(|row| row["state"].as_str() == Some("NORMAL"))
                    .filter_map(|row| row["symbol"].as_str().map(str::to_string))
                    .collect()
            })
            .unwrap_or_default())
    }

    async fn get_symbol_filters(
        &self,
        symbol: &str,
    ) -> ExchangeResult<crate::venue_filters::SymbolFilters> {
        let response = self.public_get(&format!("/markets/{symbol}")).await?;
        let limits = response
            .as_array()
            .and_then(|rows| rows.first())
            .map(|row| &row["symbolTradeLimit"])
            .ok_or_else(|| format!("Poloniex {symbol}: no market entry"))?;
        Ok(crate::venue_filters::SymbolFilters {
            quantity_scale: limits["quantityScale"]
                .as_u64()
                .ok_or_else(|| format!("Poloniex {symbol}: missing quantityScale"))?
                as u32,
            price_scale: limits["priceScale"]
                .as_u64()
                .ok_or_else(|| format!("Poloniex {symbol}: missing priceScale"))?
                as u32,
            min_notional: json_decimal(&limits["minAmount"]),
            min_qty: json_decimal(&limits["minQuantity"]),
        })
    }

    async fn get_market_data(&self, symbol: &str) -> ExchangeResult<MarketData> {
        let ticker = self
            .public_get(&format!("/markets/{symbol}/ticker24h"))
            .await?;
        Ok(MarketData {
            symbol: symbol.to_string(),
            price: decimal_field(&ticker, "close"),
            bid_price: decimal_field(&ticker, "bid"),
            ask_price: decimal_field(&ticker, "ask"),
            // `quantity` is base volume; `amount` is quote.
            volume: decimal_field(&ticker, "quantity"),
            timestamp: chrono::Utc::now(),
        })
    }

    fn supports_order_book(&self) -> bool {
        true
    }

    async fn get_order_book(&self, symbol: &str, depth: u32) -> ExchangeResult<OrderBookData> {
        let limit = match depth {
            0..=5 => 5,
            6..=10 => 10,
            11..=20 => 20,
            21..=50 => 50,
            51..=100 => 100,
            _ => 150,
        };
        let book = self
            .public_get(&format!("/markets/{symbol}/orderBook?limit={limit}"))
            .await?;
        Ok(OrderBookData {
            symbol: symbol.to_string(),
            bids: parse_flat_levels(&book["bids"]),
            asks: parse_flat_levels(&book["asks"]),
        })
    }

    async fn place_order(&self, order: OrderRequest) -> ExchangeResult<OrderResponse> {
        let mut body = json!({
            "symbol": order.symbol,
            "side": match order.side { OrderSide::Buy => "BUY", OrderSide::Sell => "SELL" },
            "quantity": fmt_decimal_wire(order.quantity),
        });
        match order.order_type {
            OrderType::Market => {
                if matches!(order.side, OrderSide::Buy) {
                    return Err("Poloniex sizes market BUY orders in the quote currency; the \
                                engine sizes in base units, so use a limit IOC order instead"
                        .into());
                }
                body["type"] = json!("MARKET");
            }
            OrderType::Limit => {
                let price = order.price.ok_or("Poloniex: limit orders require a price")?;
                body["price"] = json!(fmt_decimal_wire(price));
                match order.time_in_force {
                    Some(TimeInForce::PostOnly) => body["type"] = json!("LIMIT_MAKER"),
                    tif => {
                        body["type"] = json!("LIMIT");
                        body["timeInForce"] = json!(match tif {
                            Some(TimeInForce::IOC) => "IOC",
                            Some(TimeInForce::FOK) => "FOK",
                            _ => "GTC",
                        });
                    }
                }
            }
            _ => return Err("Poloniex: only market and limit orders are wired".into()),
        }
        let response = self
            .signed(Method::POST, "/orders", &[], Some(&body))
            .await?;
        let order_id = response["id"]
            .as_str()
            .filter(|id| !id.is_empty())
            .ok_or_else(|| format!("Poloniex place_order: missing id in {response}"))?;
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

    async fn cancel_order(&self, _symbol: &str, order_id: &str) -> ExchangeResult<()> {
        self.signed(Method::DELETE, &format!("/orders/{order_id}"), &[], None)
            .await?;
        Ok(())
    }

    async fn get_order(&self, symbol: &str, order_id: &str) -> ExchangeResult<OrderResponse> {
        let response = self
            .signed(Method::GET, &format!("/orders/{order_id}"), &[], None)
            .await?;
        Ok(poloniex_order(&response, symbol, order_id))
    }

    async fn get_balances(&self) -> ExchangeResult<Vec<AccountBalance>> {
        let response = self
            .signed(Method::GET, "/accounts/balances", &[], None)
            .await?;
        Ok(response
            .as_array()
            .into_iter()
            .flatten()
            .filter(|account| account["accountType"].as_str() == Some("SPOT"))
            .flat_map(|account| account["balances"].as_array().cloned().unwrap_or_default())
            .filter_map(|row| {
                Some(AccountBalance {
                    asset: row["currency"].as_str()?.to_string(),
                    free: decimal_field(&row, "available"),
                    locked: decimal_field(&row, "hold"),
                })
            })
            .collect())
    }

    async fn get_positions(&self) -> ExchangeResult<Vec<Position>> {
        Err("Poloniex positions not supported for spot".into())
    }

    async fn set_leverage(&self, _symbol: &str, _leverage: u32) -> ExchangeResult<()> {
        Err("Poloniex leverage not supported for spot".into())
    }

    async fn get_klines(
        &self,
        symbol: &str,
        interval: &str,
        limit: Option<u32>,
    ) -> ExchangeResult<Vec<Kline>> {
        let response = self
            .public_get(&format!(
                "/markets/{symbol}/candles?interval={}&limit={}",
                Self::map_interval(interval),
                limit.unwrap_or(200).clamp(1, 500)
            ))
            .await?;
        let interval_ms = interval_millis(interval);
        // `[low, high, open, close, amount, quantity, buyTakerAmount,
        //   buyTakerQuantity, tradeCount, ts, weightedAverage, interval,
        //   startTime, closeTime]` - note low/high come *before* open/close.
        let mut klines: Vec<Kline> = response
            .as_array()
            .map(|rows| {
                rows.iter()
                    .filter_map(|row| {
                        let open_time = row.get(12)?.as_i64()?;
                        Some(Kline {
                            open_time,
                            close_time: open_time + interval_ms,
                            low: json_decimal(row.get(0)?)?,
                            high: json_decimal(row.get(1)?)?,
                            open: json_decimal(row.get(2)?)?,
                            close: json_decimal(row.get(3)?)?,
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
        Err("Poloniex kline websocket not implemented; klines come from REST".into())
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
            start_combined_json_quotes(
                POLONIEX_WS.to_string(),
                vec![json!({"event": "subscribe", "channel": ["book"], "symbols": chunk, "depth": 5})],
                WsKeepAlive::Json {
                    payload: json!({"event": "ping"}),
                    interval: Duration::from_secs(20),
                },
                ExchangeType::Poloniex,
                parse_book,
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
    fn get_prehash_sorts_sign_timestamp_into_the_query() {
        assert_eq!(
            poloniex_prehash("GET", "/orders", &[("symbol", "BTC_USDT".to_string())], "", "5"),
            "GET\n/orders\nsignTimestamp=5&symbol=BTC_USDT"
        );
        assert_eq!(
            poloniex_prehash("DELETE", "/orders/1", &[], "", "5"),
            "DELETE\n/orders/1\nsignTimestamp=5"
        );
    }

    #[test]
    fn body_prehash_uses_the_request_body_form() {
        assert_eq!(
            poloniex_prehash("POST", "/orders", &[], r#"{"symbol":"BTC_USDT"}"#, "5"),
            "POST\n/orders\nrequestBody={\"symbol\":\"BTC_USDT\"}&signTimestamp=5"
        );
    }

    #[test]
    fn flat_rest_book_pairs_up() {
        let levels = parse_flat_levels(&json!(["76921.18", "0.000033", "76758.39", "0.000333"]));
        assert_eq!(
            levels,
            vec![(dec!(76921.18), dec!(0.000033)), (dec!(76758.39), dec!(0.000333))]
        );
    }

    #[test]
    fn book_channel_frame_parses_from_a_live_frame() {
        let frame: Value = serde_json::from_str(
            r#"{"channel":"book","data":[{"symbol":"BTC_USDT","createTime":1789129463014,"asks":[["76999.95","0.000237"],["76999.96","0.020000"]],"bids":[["76758.39","0.000333"],["76758.38","0.000049"]],"id":8651638833,"ts":1789129463031}]}"#,
        )
        .unwrap();
        let quote = parse_book(&frame).unwrap();
        assert_eq!(quote.symbol, "BTC_USDT");
        assert_eq!(quote.bid_price, dec!(76758.39));
        assert_eq!(quote.ask_price, dec!(76999.95));
    }
}
