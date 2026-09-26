//! Gemini spot, lowercase `btcusdt` symbol form on REST.
//!
//! * **No market orders.** Gemini's only order type is `exchange limit`, with
//!   `immediate-or-cancel` / `fill-or-kill` / `maker-or-cancel` options, so a
//!   market order is refused rather than approximated with an invented price.
//! * **Private calls carry their parameters in a header.** The JSON payload
//!   (including `request` and `nonce`) is base64'd into `X-GEMINI-PAYLOAD` and
//!   HMAC-SHA384'd into `X-GEMINI-SIGNATURE`; the HTTP body is empty.
//! * **The market-data v2 stream is book *changes*** (`l2_updates`), so the
//!   quote exists only as a book the session maintains. The stream names
//!   symbols in upper case; they are lowered to match the REST form.

use crate::exchanges::gate::interval_millis;
use crate::exchanges::http_client::{
    build_low_latency_client, build_patient_client, decimal_field, fmt_decimal_wire, json_decimal,
    json_or_status,
};
use crate::exchanges::signing::{base64_encode, hmac_sha384_hex};
use crate::exchanges::traits::*;
use crate::exchanges::websocket_manager::{
    FrameCodec, ParsedQuote, QuoteStreamSession, QuoteStreamSpec, WsKeepAlive, start_quote_stream,
};
use async_trait::async_trait;
use reqwest::Client;
use rust_decimal::Decimal;
use serde_json::{Value, json};
use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicI64, Ordering};
use std::time::Duration;
use tokio::sync::broadcast;
use uuid::Uuid;

const GEMINI_REST: &str = "https://api.gemini.com";
const GEMINI_WS: &str = "wss://api.gemini.com/v2/marketdata";

pub struct GeminiExchange {
    client: Client,
    meta_client: Client,
    api_key: String,
    secret_key: String,
    base_url: String,
    last_nonce: AtomicI64,
}

fn gemini_check(response: Value) -> ExchangeResult<Value> {
    if response.get("result").and_then(Value::as_str) == Some("error") {
        return Err(format!(
            "Gemini error {}: {}",
            response.get("reason").and_then(Value::as_str).unwrap_or(""),
            response.get("message").and_then(Value::as_str).unwrap_or("")
        )
        .into());
    }
    Ok(response)
}

impl GeminiExchange {
    pub fn new(api_key: String, secret_key: String) -> Self {
        Self {
            client: build_low_latency_client(),
            meta_client: build_patient_client(),
            api_key,
            secret_key,
            base_url: crate::latency::resolve_cex_base_url("gemini", GEMINI_REST),
            last_nonce: AtomicI64::new(0),
        }
    }

    async fn public_get(&self, path_and_query: &str) -> ExchangeResult<Value> {
        let url = format!("{}{}", self.base_url, path_and_query);
        gemini_check(json_or_status(self.client.get(url).send().await?).await?)
    }

    /// Startup metadata and candles, which are not latency-critical. Gemini's
    /// TLS handshake alone ran ~0.8 s from a distant host (measured
    /// 2026-09-11), past the low-latency client's 500 ms connect budget.
    async fn meta_get(&self, path_and_query: &str) -> ExchangeResult<Value> {
        let url = format!("{}{}", self.base_url, path_and_query);
        gemini_check(json_or_status(self.meta_client.get(url).send().await?).await?)
    }

    fn next_nonce(&self) -> i64 {
        let now = chrono::Utc::now().timestamp_millis();
        let mut last = self.last_nonce.load(Ordering::Relaxed);
        loop {
            let next = now.max(last + 1);
            match self.last_nonce.compare_exchange(last, next, Ordering::Relaxed, Ordering::Relaxed) {
                Ok(_) => return next,
                Err(actual) => last = actual,
            }
        }
    }

    async fn signed_post(&self, path: &str, mut params: Value) -> ExchangeResult<Value> {
        params["request"] = json!(path);
        params["nonce"] = json!(self.next_nonce().to_string());
        let payload = base64_encode(&params.to_string());
        let signature = hmac_sha384_hex(&self.secret_key, &payload);
        let response = self
            .client
            .post(format!("{}{}", self.base_url, path))
            .header("Content-Type", "text/plain")
            .header("Content-Length", "0")
            .header("Cache-Control", "no-cache")
            .header("X-GEMINI-APIKEY", &self.api_key)
            .header("X-GEMINI-PAYLOAD", payload)
            .header("X-GEMINI-SIGNATURE", signature)
            .send()
            .await?;
        gemini_check(json_or_status(response).await?)
    }

    fn map_interval(interval: &str) -> Option<&'static str> {
        Some(match interval {
            "1m" => "1m",
            "5m" => "5m",
            "15m" => "15m",
            "30m" => "30m",
            "1h" => "1hr",
            "6h" => "6hr",
            "1d" => "1day",
            _ => return None,
        })
    }
}

fn gemini_order(value: &Value, symbol: &str) -> ExchangeResult<OrderResponse> {
    let id = value
        .get("order_id")
        .and_then(|v| v.as_str().map(str::to_string).or_else(|| v.as_i64().map(|n| n.to_string())))
        .ok_or_else(|| format!("Gemini order missing order_id: {value}"))?;
    let filled = decimal_field(value, "executed_amount");
    let remaining = decimal_field(value, "remaining_amount");
    let is_live = value["is_live"].as_bool().unwrap_or(false);
    let status = if value["is_cancelled"].as_bool().unwrap_or(false) {
        OrderStatus::Canceled
    } else if is_live && filled > Decimal::ZERO {
        OrderStatus::PartiallyFilled
    } else if is_live {
        OrderStatus::New
    } else {
        // Neither live nor cancelled: the order completed.
        OrderStatus::Filled
    };
    let average = decimal_field(value, "avg_execution_price");
    Ok(OrderResponse {
        id,
        symbol: symbol.to_string(),
        side: match value["side"].as_str() {
            Some("sell") => OrderSide::Sell,
            _ => OrderSide::Buy,
        },
        quantity: json_decimal(&value["original_amount"]).unwrap_or(filled + remaining),
        filled_quantity: filled,
        price: if average > Decimal::ZERO {
            average
        } else {
            decimal_field(value, "price")
        },
        status,
        created_at: chrono::Utc::now(),
    })
}

/// One price-level book per symbol, rebuilt from the snapshot every
/// connection opens with.
#[derive(Default)]
struct GeminiSession {
    books: HashMap<String, (BTreeMap<Decimal, Decimal>, BTreeMap<Decimal, Decimal>)>,
}

impl QuoteStreamSession for GeminiSession {
    fn on_frame(&mut self, frame: &str, _replies: &mut Vec<String>) -> Vec<ParsedQuote> {
        let Ok(value) = serde_json::from_str::<Value>(frame) else {
            return Vec::new();
        };
        if value.get("type").and_then(Value::as_str) != Some("l2_updates") {
            return Vec::new();
        }
        let Some(symbol) = value.get("symbol").and_then(Value::as_str) else {
            return Vec::new();
        };
        let (bids, asks) = self.books.entry(symbol.to_lowercase()).or_default();
        for change in value["changes"].as_array().unwrap_or(&vec![]) {
            let (Some(side), Some(price), Some(qty)) = (
                change.get(0).and_then(Value::as_str),
                change.get(1).and_then(json_decimal),
                change.get(2).and_then(json_decimal),
            ) else {
                continue;
            };
            let book = if side == "buy" { &mut *bids } else { &mut *asks };
            if qty.is_zero() {
                book.remove(&price);
            } else {
                book.insert(price, qty);
            }
        }
        match (bids.iter().next_back(), asks.iter().next()) {
            (Some((bid_price, bid_size)), Some((ask_price, ask_size))) => vec![ParsedQuote {
                symbol: symbol.to_lowercase(),
                bid_price: *bid_price,
                ask_price: *ask_price,
                bid_size: *bid_size,
                ask_size: *ask_size,
            }],
            _ => Vec::new(),
        }
    }
}

#[async_trait]
impl Exchange for GeminiExchange {
    fn get_type(&self) -> ExchangeType {
        ExchangeType::Gemini
    }

    async fn get_symbols(&self) -> ExchangeResult<Vec<String>> {
        let response = self.meta_get("/v1/symbols").await?;
        Ok(response
            .as_array()
            .map(|rows| {
                rows.iter()
                    .filter_map(Value::as_str)
                    // Perpetuals share the symbol list; this adapter is spot.
                    .filter(|s| !s.ends_with("perp"))
                    .map(str::to_string)
                    .collect()
            })
            .unwrap_or_default())
    }

    async fn get_symbol_filters(
        &self,
        symbol: &str,
    ) -> ExchangeResult<crate::venue_filters::SymbolFilters> {
        let details = self
            .meta_get(&format!("/v1/symbols/details/{symbol}"))
            .await?;
        // Gemini names these back to front: `tick_size` is the *quantity*
        // step, `quote_increment` the price step.
        let quantity_step = json_decimal(&details["tick_size"])
            .ok_or_else(|| format!("Gemini {symbol}: missing tick_size"))?;
        let price_step = json_decimal(&details["quote_increment"])
            .ok_or_else(|| format!("Gemini {symbol}: missing quote_increment"))?;
        Ok(crate::venue_filters::SymbolFilters {
            quantity_scale: crate::venue_filters::step_to_scale(quantity_step)
                .ok_or_else(|| format!("Gemini {symbol}: invalid tick_size"))?,
            price_scale: crate::venue_filters::step_to_scale(price_step)
                .ok_or_else(|| format!("Gemini {symbol}: invalid quote_increment"))?,
            min_notional: None,
            min_qty: json_decimal(&details["min_order_size"]),
        })
    }

    async fn get_market_data(&self, symbol: &str) -> ExchangeResult<MarketData> {
        let ticker = self.public_get(&format!("/v1/pubticker/{symbol}")).await?;
        // `volume` is keyed by currency code; the base is the key the symbol
        // starts with.
        let upper = symbol.to_uppercase();
        let volume = ticker["volume"]
            .as_object()
            .and_then(|v| {
                v.iter()
                    .find(|(currency, _)| upper.starts_with(currency.as_str()))
                    .and_then(|(_, amount)| json_decimal(amount))
            })
            .unwrap_or_default();
        Ok(MarketData {
            symbol: symbol.to_string(),
            price: decimal_field(&ticker, "last"),
            bid_price: decimal_field(&ticker, "bid"),
            ask_price: decimal_field(&ticker, "ask"),
            volume,
            timestamp: chrono::Utc::now(),
        })
    }

    fn supports_order_book(&self) -> bool {
        true
    }

    async fn get_order_book(&self, symbol: &str, depth: u32) -> ExchangeResult<OrderBookData> {
        let depth = depth.max(1);
        let book = self
            .public_get(&format!(
                "/v1/book/{symbol}?limit_bids={depth}&limit_asks={depth}"
            ))
            .await?;
        let side = |key: &str| -> Vec<(Decimal, Decimal)> {
            book[key]
                .as_array()
                .map(|levels| {
                    levels
                        .iter()
                        .filter_map(|level| {
                            Some((json_decimal(&level["price"])?, json_decimal(&level["amount"])?))
                        })
                        .collect()
                })
                .unwrap_or_default()
        };
        Ok(OrderBookData {
            symbol: symbol.to_string(),
            bids: side("bids"),
            asks: side("asks"),
        })
    }

    async fn place_order(&self, order: OrderRequest) -> ExchangeResult<OrderResponse> {
        if !matches!(order.order_type, OrderType::Limit) {
            return Err("Gemini has no market orders; use a limit IOC order instead".into());
        }
        let price = order.price.ok_or("Gemini: limit orders require a price")?;
        let mut params = json!({
            "symbol": order.symbol,
            "amount": fmt_decimal_wire(order.quantity),
            "price": fmt_decimal_wire(price),
            "side": match order.side { OrderSide::Buy => "buy", OrderSide::Sell => "sell" },
            "type": "exchange limit",
        });
        let option = match order.time_in_force {
            Some(TimeInForce::IOC) => Some("immediate-or-cancel"),
            Some(TimeInForce::FOK) => Some("fill-or-kill"),
            Some(TimeInForce::PostOnly) => Some("maker-or-cancel"),
            _ => None,
        };
        if let Some(option) = option {
            params["options"] = json!([option]);
        }
        let response = self.signed_post("/v1/order/new", params).await?;
        gemini_order(&response, &order.symbol)
    }

    async fn cancel_order(&self, _symbol: &str, order_id: &str) -> ExchangeResult<()> {
        let id: i64 = order_id
            .parse()
            .map_err(|_| format!("Gemini order id is not numeric: {order_id}"))?;
        self.signed_post("/v1/order/cancel", json!({ "order_id": id }))
            .await?;
        Ok(())
    }

    async fn get_order(&self, symbol: &str, order_id: &str) -> ExchangeResult<OrderResponse> {
        let id: i64 = order_id
            .parse()
            .map_err(|_| format!("Gemini order id is not numeric: {order_id}"))?;
        let response = self
            .signed_post("/v1/order/status", json!({ "order_id": id }))
            .await?;
        gemini_order(&response, symbol)
    }

    async fn get_balances(&self) -> ExchangeResult<Vec<AccountBalance>> {
        let response = self.signed_post("/v1/balances", json!({})).await?;
        Ok(response
            .as_array()
            .map(|rows| {
                rows.iter()
                    .filter_map(|row| {
                        let total = decimal_field(row, "amount");
                        let free = decimal_field(row, "available");
                        Some(AccountBalance {
                            asset: row["currency"].as_str()?.to_uppercase(),
                            free,
                            locked: (total - free).max(Decimal::ZERO),
                        })
                    })
                    .collect()
            })
            .unwrap_or_default())
    }

    async fn get_positions(&self) -> ExchangeResult<Vec<Position>> {
        Err("Gemini positions not supported for spot".into())
    }

    async fn set_leverage(&self, _symbol: &str, _leverage: u32) -> ExchangeResult<()> {
        Err("Gemini leverage not supported for spot".into())
    }

    async fn get_klines(
        &self,
        symbol: &str,
        interval: &str,
        limit: Option<u32>,
    ) -> ExchangeResult<Vec<Kline>> {
        let timeframe = Self::map_interval(interval)
            .ok_or_else(|| format!("Gemini has no {interval} candles"))?;
        let rows = self
            .meta_get(&format!("/v2/candles/{symbol}/{timeframe}"))
            .await?;
        let interval_ms = interval_millis(interval);
        // `[ms, open, high, low, close, volume]`, newest first, no limit param.
        let mut klines: Vec<Kline> = rows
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
        let keep = limit.unwrap_or(200) as usize;
        if klines.len() > keep {
            klines.drain(..klines.len() - keep);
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
        Err("Gemini kline websocket not implemented; klines come from REST".into())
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
            let upper: Vec<String> = chunk.iter().map(|s| s.to_uppercase()).collect();
            start_quote_stream(
                QuoteStreamSpec {
                    url: GEMINI_WS.to_string(),
                    subscribe: vec![json!({
                        "type": "subscribe",
                        "subscriptions": [{"name": "l2", "symbols": upper}],
                    })
                    .to_string()],
                    subscribe_delay: Duration::ZERO,
                    keep_alive: WsKeepAlive::Frame {
                        interval: Duration::from_secs(20),
                    },
                    codec: FrameCodec::Text,
                    exchange_type: ExchangeType::Gemini,
                },
                GeminiSession::default,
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
    fn book_is_maintained_across_l2_updates() {
        let mut session = GeminiSession::default();
        let mut replies = Vec::new();
        let first = session.on_frame(
            r#"{"type":"l2_updates","symbol":"BTCUSDT","changes":[["buy","76984.67","0.006497"],["buy","76976.09","0.01"],["sell","77006.21","0.5"],["sell","77010","1"]]}"#,
            &mut replies,
        );
        assert_eq!(first[0].symbol, "btcusdt");
        assert_eq!(first[0].bid_price, dec!(76984.67));
        assert_eq!(first[0].ask_price, dec!(77006.21));

        // The best ask is removed; the next level becomes the quote.
        let second = session.on_frame(
            r#"{"changes":[["sell","77006.21","0.0"]],"symbol":"BTCUSDT","type":"l2_updates"}"#,
            &mut replies,
        );
        assert_eq!(second[0].ask_price, dec!(77010));
        assert_eq!(second[0].bid_price, dec!(76984.67));
    }

    #[test]
    fn one_sided_book_is_not_a_quote() {
        let mut session = GeminiSession::default();
        let quotes = session.on_frame(
            r#"{"type":"l2_updates","symbol":"BTCUSDT","changes":[["buy","1","1"]]}"#,
            &mut Vec::new(),
        );
        assert!(quotes.is_empty());
    }

    #[test]
    fn finished_order_that_was_not_cancelled_is_filled() {
        let order = gemini_order(
            &json!({"order_id": "77", "side": "sell", "is_live": false, "is_cancelled": false,
                    "executed_amount": "1", "remaining_amount": "0", "original_amount": "1",
                    "avg_execution_price": "100.5", "price": "100"}),
            "btcusdt",
        )
        .unwrap();
        assert!(matches!(order.status, OrderStatus::Filled));
        assert_eq!(order.price, dec!(100.5));
    }
}
