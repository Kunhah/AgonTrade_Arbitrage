use crate::exchanges::http_client::{build_low_latency_client, fmt_decimal_wire};
use crate::exchanges::traits::*;
use crate::exchanges::websocket_manager::*;
use async_trait::async_trait;
use futures_util::{SinkExt, StreamExt};
use reqwest::Client;
use rust_decimal::Decimal;
use rust_decimal::prelude::FromPrimitive;
use serde_json::Value;
use serde_json::json;
use std::collections::HashMap;
use tokio::sync::broadcast;
use tokio_tungstenite::tungstenite::Message;
use uuid::Uuid;

/// Map Coinbase Pro's order status into the trait enum. A `done` order has
/// a `done_reason` field that disambiguates filled vs canceled (Coinbase
/// uses the same top-level status for both terminal cases).
fn parse_coinbase_order_status(status: &str, done_reason: Option<&str>) -> OrderStatus {
    match status {
        "open" | "pending" | "active" => OrderStatus::New,
        "done" | "settled" => match done_reason {
            Some("filled") => OrderStatus::Filled,
            Some("canceled") => OrderStatus::Canceled,
            // Coinbase's `done_reason` can also be "rejected"; treat
            // anything else as canceled-ish so the polling loop ends.
            Some("rejected") => OrderStatus::Rejected,
            _ => OrderStatus::Canceled,
        },
        "rejected" => OrderStatus::Rejected,
        _ => OrderStatus::New,
    }
}

pub struct CoinbaseExchange {
    client: Client,
    api_key: String,
    /// Base64-decoded secret bytes, validated once at construction. Storing
    /// the decoded form lets `generate_signature` be infallible and avoids
    /// panicking on every signed request when the user pastes a malformed key.
    secret_bytes: Vec<u8>,
    passphrase: String,
    base_url: String,
}

impl CoinbaseExchange {
    pub fn new(api_key: String, secret_key: String, passphrase: String) -> ExchangeResult<Self> {
        Self::with_base_url(
            api_key,
            secret_key,
            passphrase,
            "https://api.exchange.coinbase.com".to_string(),
        )
    }

    pub fn new_sandbox(
        api_key: String,
        secret_key: String,
        passphrase: String,
    ) -> ExchangeResult<Self> {
        Self::with_base_url(
            api_key,
            secret_key,
            passphrase,
            "https://api-public.sandbox.exchange.coinbase.com".to_string(),
        )
    }

    fn with_base_url(
        api_key: String,
        secret_key: String,
        passphrase: String,
        base_url: String,
    ) -> ExchangeResult<Self> {
        use base64::{Engine as _, engine::general_purpose};
        let secret_bytes = general_purpose::STANDARD
            .decode(secret_key.trim())
            .map_err(|error| format!("coinbase: secret_key is not valid base64: {error}"))?;
        Ok(Self {
            client: build_low_latency_client(),
            api_key,
            secret_bytes,
            passphrase,
            base_url,
        })
    }

    fn generate_signature(
        &self,
        timestamp: &str,
        method: &str,
        request_path: &str,
        body: &str,
    ) -> ExchangeResult<String> {
        use base64::{Engine as _, engine::general_purpose};
        use hmac::{Hmac, Mac};
        use sha2::Sha256;

        type HmacSha256 = Hmac<Sha256>;
        let mut mac = HmacSha256::new_from_slice(&self.secret_bytes)
            .map_err(|error| format!("coinbase: hmac init failed: {error}"))?;
        let message = format!("{}{}{}{}", timestamp, method, request_path, body);
        mac.update(message.as_bytes());
        Ok(general_purpose::STANDARD.encode(mac.finalize().into_bytes()))
    }
}

#[async_trait]
impl Exchange for CoinbaseExchange {
    fn get_type(&self) -> ExchangeType {
        ExchangeType::Coinbase
    }

    async fn get_symbols(&self) -> ExchangeResult<Vec<String>> {
        let url = format!("{}/products", self.base_url);
        let response: Value = self.client.get(&url).send().await?.json().await?;

        let symbols = response
            .as_array()
            .ok_or_else(|| format!("coinbase products: not an array ({response})"))?
            .iter()
            .filter_map(|product| product["id"].as_str())
            .map(|s| s.to_string())
            .collect();

        Ok(symbols)
    }

    async fn get_symbol_filters(
        &self,
        symbol: &str,
    ) -> ExchangeResult<crate::venue_filters::SymbolFilters> {
        use crate::venue_filters::{SymbolFilters, step_to_scale};

        // symbol is already the Coinbase product id (dash form), the same value
        // get_market_data/get_symbols use in the path. Returns a single product object,
        // or {"message": "NotFound"} for an unknown one.
        let url = format!("{}/products/{}", self.base_url, symbol);
        let response: Value = self.client.get(&url).send().await?.json().await?;

        // A product-not-found (or any error) comes back as `{"message": ...}`
        // with no increment fields. Surface the venue's reason instead of a
        // confusing "missing field" wrapper.
        if let Some(error_message) = response.get("message").and_then(Value::as_str) {
            return Err(format!("coinbase product {symbol}: {error_message}").into());
        }

        let decimal_field = |key: &str| -> Option<Decimal> {
            response
                .get(key)
                .and_then(Value::as_str)
                .and_then(|s| s.parse().ok())
        };

        // quote_increment is the price tick, base_increment the quantity step. Both are
        // required by the schema, so a garbled value is a hard error.
        let price_scale = decimal_field("quote_increment")
            .and_then(step_to_scale)
            .ok_or_else(|| {
                format!("coinbase product {symbol}: missing/invalid quote_increment ({response})")
            })?;
        let quantity_scale = decimal_field("base_increment")
            .and_then(step_to_scale)
            .ok_or_else(|| {
                format!("coinbase product {symbol}: missing/invalid base_increment ({response})")
            })?;

        // `base_min_size` was dropped from newer Coinbase Exchange API
        // versions; `min_market_funds` is the notional floor. Both are soft
        // `None` so the caller falls back to family defaults when absent.
        let min_qty = decimal_field("base_min_size");
        let min_notional = decimal_field("min_market_funds");

        Ok(SymbolFilters {
            quantity_scale,
            price_scale,
            min_notional,
            min_qty,
        })
    }

    async fn get_market_data(&self, symbol: &str) -> ExchangeResult<MarketData> {
        let url = format!("{}/products/{}/ticker", self.base_url, symbol);
        let response: Value = self.client.get(&url).send().await?.json().await?;

        let pick = |field: &str| -> ExchangeResult<Decimal> {
            let raw = response
                .get(field)
                .and_then(Value::as_str)
                .ok_or_else(|| format!("coinbase ticker {symbol}: missing {field} ({response})"))?;
            Ok(raw.parse()?)
        };

        Ok(MarketData {
            symbol: symbol.to_string(),
            price: pick("price")?,
            bid_price: pick("bid")?,
            ask_price: pick("ask")?,
            volume: pick("volume").unwrap_or(Decimal::ZERO),
            timestamp: chrono::Utc::now(),
        })
    }

    async fn place_order(&self, order: OrderRequest) -> ExchangeResult<OrderResponse> {
        let timestamp = chrono::Utc::now().timestamp().to_string();
        let request_path = "/orders";

        // Coinbase Pro models post-only as its own flag and uses time_in_force for the
        // rest. GTT needs a cancel_after we don't carry, so it's omitted.
        let (tif, post_only) = match order.time_in_force.clone() {
            Some(TimeInForce::IOC) => (Some("IOC"), false),
            Some(TimeInForce::FOK) => (Some("FOK"), false),
            Some(TimeInForce::PostOnly) => (Some("GTC"), true),
            Some(TimeInForce::GTC) | None => (Some("GTC"), false),
        };
        let mut order_data = serde_json::json!({
            "product_id": order.symbol,
            "side": match order.side {
                OrderSide::Buy => "buy",
                OrderSide::Sell => "sell",
            },
            "type": match order.order_type {
                OrderType::Market => "market",
                OrderType::Limit => "limit",
                _ => "market",
            },
            "size": fmt_decimal_wire(order.quantity),
            "price": order.price.map(fmt_decimal_wire),
        });
        if matches!(order.order_type, OrderType::Limit) {
            if let Some(tif) = tif {
                order_data["time_in_force"] = serde_json::Value::String(tif.to_string());
            }
            if post_only {
                order_data["post_only"] = serde_json::Value::Bool(true);
            }
        }

        let body = order_data.to_string();
        let signature = self.generate_signature(&timestamp, "POST", request_path, &body)?;

        let url = format!("{}{}", self.base_url, request_path);
        let response = self
            .client
            .post(&url)
            .header("CB-ACCESS-KEY", &self.api_key)
            .header("CB-ACCESS-SIGN", signature)
            .header("CB-ACCESS-TIMESTAMP", timestamp)
            .header("CB-ACCESS-PASSPHRASE", &self.passphrase)
            .header("Content-Type", "application/json")
            .body(body)
            .send()
            .await?;

        let json: Value = response.json().await?;

        // Coinbase returns rejections as HTTP 200 with `{"message":"..."}` and
        // no `id`. Check for the error field first so the operator sees the
        // venue's actual reason instead of a generic "missing id" wrapper.
        if let Some(error_message) = json.get("message").and_then(Value::as_str) {
            return Err(format!("Coinbase place_order rejected: {error_message}").into());
        }
        let id = json
            .get("id")
            .and_then(Value::as_str)
            .ok_or_else(|| format!("coinbase place_order: missing id ({json})"))?
            .to_string();

        Ok(OrderResponse {
            id,
            symbol: order.symbol,
            side: order.side,
            quantity: order.quantity,
            filled_quantity: json["filled_size"].as_str().unwrap_or("0").parse()?,
            price: json["price"].as_str().unwrap_or("0").parse()?,
            // Coinbase returns status (+ done_reason for terminal states) on POST /orders.
            // Hardcoding New forced the executor to poll completed orders.
            status: parse_coinbase_order_status(
                json["status"].as_str().unwrap_or(""),
                json["done_reason"].as_str(),
            ),
            created_at: chrono::Utc::now(),
        })
    }

    async fn cancel_order(&self, _symbol: &str, order_id: &str) -> ExchangeResult<()> {
        let timestamp = chrono::Utc::now().timestamp().to_string();
        let request_path = format!("/orders/{}", order_id);
        let signature = self.generate_signature(&timestamp, "DELETE", &request_path, "")?;

        let url = format!("{}{}", self.base_url, request_path);
        self.client
            .delete(&url)
            .header("CB-ACCESS-KEY", &self.api_key)
            .header("CB-ACCESS-SIGN", signature)
            .header("CB-ACCESS-TIMESTAMP", timestamp)
            .header("CB-ACCESS-PASSPHRASE", &self.passphrase)
            .send()
            .await?;

        Ok(())
    }

    async fn get_order(&self, _symbol: &str, order_id: &str) -> ExchangeResult<OrderResponse> {
        let timestamp = chrono::Utc::now().timestamp().to_string();
        let request_path = format!("/orders/{}", order_id);
        let signature = self.generate_signature(&timestamp, "GET", &request_path, "")?;

        let url = format!("{}{}", self.base_url, request_path);
        let response = self
            .client
            .get(&url)
            .header("CB-ACCESS-KEY", &self.api_key)
            .header("CB-ACCESS-SIGN", signature)
            .header("CB-ACCESS-TIMESTAMP", timestamp)
            .header("CB-ACCESS-PASSPHRASE", &self.passphrase)
            .send()
            .await?;

        let json: Value = response.json().await?;

        Ok(OrderResponse {
            id: order_id.to_string(),
            symbol: json
                .get("product_id")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_string(),
            side: match json["side"].as_str() {
                Some("buy") => OrderSide::Buy,
                Some("sell") => OrderSide::Sell,
                other => {
                    return Err(format!(
                        "coinbase get_order {order_id}: unexpected side {other:?}"
                    )
                    .into());
                }
            },
            quantity: json["size"].as_str().unwrap_or("0").parse()?,
            filled_quantity: json["filled_size"].as_str().unwrap_or("0").parse()?,
            price: json["price"].as_str().unwrap_or("0").parse()?,
            // "done" with done_reason distinguishes filled vs canceled. The polling loop in
            // exchange_adapter treats anything other than New as definitive.
            status: parse_coinbase_order_status(
                json["status"].as_str().unwrap_or(""),
                json["done_reason"].as_str(),
            ),
            created_at: chrono::Utc::now(),
        })
    }

    async fn get_balances(&self) -> ExchangeResult<Vec<AccountBalance>> {
        let timestamp = chrono::Utc::now().timestamp().to_string();
        let request_path = "/accounts";
        let signature = self.generate_signature(&timestamp, "GET", request_path, "")?;

        let url = format!("{}{}", self.base_url, request_path);
        let response = self
            .client
            .get(&url)
            .header("CB-ACCESS-KEY", &self.api_key)
            .header("CB-ACCESS-SIGN", signature)
            .header("CB-ACCESS-TIMESTAMP", timestamp)
            .header("CB-ACCESS-PASSPHRASE", &self.passphrase)
            .send()
            .await?;

        let json: Value = response.json().await?;

        let balances = json
            .as_array()
            .ok_or_else(|| format!("coinbase accounts: not an array ({json})"))?
            .iter()
            .filter_map(|account| {
                let asset = account["currency"].as_str()?.to_string();
                let free: Decimal = account["available"]
                    .as_str()
                    .and_then(|v| v.parse().ok())
                    .unwrap_or(Decimal::ZERO);
                let locked: Decimal = account["hold"]
                    .as_str()
                    .and_then(|v| v.parse().ok())
                    .unwrap_or(Decimal::ZERO);
                Some(AccountBalance {
                    asset,
                    free,
                    locked,
                })
            })
            .collect();

        Ok(balances)
    }

    async fn get_positions(&self) -> ExchangeResult<Vec<Position>> {
        // Coinbase Pro doesn't have traditional positions like futures
        Ok(vec![])
    }

    async fn set_leverage(&self, _symbol: &str, _leverage: u32) -> ExchangeResult<()> {
        Err("Leverage not supported by Coinbase".into())
    }

    async fn get_klines(
        &self,
        symbol: &str,
        interval: &str,
        limit: Option<u32>,
    ) -> ExchangeResult<Vec<Kline>> {
        let granularity = match interval {
            "1m" => 60,
            "5m" => 300,
            "15m" => 900,
            "1h" => 3600,
            "6h" => 21600,
            "1d" => 86400,
            _ => 3600,
        };

        let url = format!(
            "{}/products/{}/candles?granularity={}",
            self.base_url, symbol, granularity
        );

        let response: Value = self.client.get(&url).send().await?.json().await?;

        // Rows are `[time, low, high, open, close, volume]` as bare JSON
        // *numbers*, newest first. They used to be parsed as strings with
        // `unwrap()`, which panicked on the first row - Coinbase klines never
        // worked, and a caller that touched them took the task down with it.
        let rows = response
            .as_array()
            .ok_or_else(|| format!("Coinbase candles: unexpected response {response}"))?;
        let read = |value: Option<&Value>| value.and_then(crate::exchanges::http_client::json_decimal);
        let mut klines: Vec<Kline> = rows
            .iter()
            .take(limit.unwrap_or(500) as usize)
            .filter_map(|candle| {
                let c = candle.as_array()?;
                let open_time = c.first()?.as_i64()?;
                Some(Kline {
                    open_time: open_time * 1000,
                    low: read(c.get(1))?,
                    high: read(c.get(2))?,
                    open: read(c.get(3))?,
                    close: read(c.get(4))?,
                    volume: read(c.get(5))?,
                    close_time: (open_time + granularity) * 1000,
                })
            })
            .collect();
        klines.sort_by_key(|k| k.open_time);

        Ok(klines)
    }

    async fn start_kline_websocket(
        &self,
        symbol: &str,
        timeframe: &str,
        bot_id: Uuid,
        signal_sender: broadcast::Sender<WebSocketSignal>,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let ws_url = "wss://ws-feed.exchange.coinbase.com";

        println!(
            "🔗 Starting Coinbase WebSocket for {} on {} (bot: {})",
            symbol, timeframe, bot_id
        );

        let symbol = symbol.to_string();
        let timeframe = timeframe.to_string();

        tokio::spawn(async move {
            let mut pacer = ReconnectPacer::new();
            loop {
                if signal_sender.receiver_count() == 0 {
                    return;
                }
                match connect_with_retry(ws_url).await {
                    Ok((ws_stream, _)) => {
                        let connected_at = tokio::time::Instant::now();
                        println!("Connected to Coinbase WebSocket");
                        let (mut write, mut read) = ws_stream.split();

                        let subscribe_msg = json!({
                            "type": "subscribe",
                            "product_ids": [symbol.clone()],
                            "channels": [{
                                "name": "candles",
                                "product_ids": [symbol.clone()]
                            }]
                        });

                        if let Err(e) = write
                            .send(Message::Text(subscribe_msg.to_string().into()))
                            .await
                        {
                            println!("Failed to subscribe: {}", e);
                            pacer.session_ended(connected_at).await;
                            continue;
                        }

                        let mut heartbeat_interval =
                            tokio::time::interval(tokio::time::Duration::from_secs(30));

                        loop {
                            tokio::select! {
                                msg = read.next() => {
                                    match msg {
                                        Some(Ok(Message::Text(text))) => {
                                            if let Ok(json) = serde_json::from_str::<serde_json::Value>(&text) {
                                                if let Ok(kline) = parse_coinbase_candle(&json) {
                                                let signal = WebSocketSignal {
                                                    bot_id,
                                                    symbol: symbol.clone(),
                                                    timeframe: timeframe.clone(),
                                                    kline,
                                                    exchange_type: ExchangeType::Coinbase,
                                                };

                                                if signal_sender.send(signal).is_err() {
                                                    println!("Signal sender closed for bot {}", bot_id);
                                                    return;
                                                }
                                                }
                                            }
                                        }
                                        Some(Ok(Message::Close(_))) => {
                                            println!("🔌 Coinbase WebSocket closed by server");
                                            break;
                                        }
                                        Some(Err(e)) => {
                                            println!("Coinbase WebSocket error: {}", e);
                                            break;
                                        }
                                        None => break,
                                        _ => {}
                                    }
                                }

                                _ = heartbeat_interval.tick() => {
                                    let heartbeat = json!({"type": "heartbeat"});
                                    if let Err(e) = write.send(Message::Text(heartbeat.to_string().into())).await {
                                        println!("Failed to send heartbeat: {}", e);
                                        break;
                                    }
                                }
                            }
                        }

                        println!("🔄 Reconnecting Coinbase WebSocket...");
                        pacer.session_ended(connected_at).await;
                    }
                    Err(e) => {
                        println!("Failed to connect to Coinbase WebSocket: {}", e);
                        pacer.connect_failed().await;
                    }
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
        // Coinbase ticker messages carry `product_id`, so one connection
        // subscribed to all products routes cleanly.
        fn parse(value: &Value) -> Option<ParsedQuote> {
            if value.get("type").and_then(|v| v.as_str()) != Some("ticker") {
                return None;
            }
            let size = value
                .get("last_size")
                .and_then(|v| v.as_str())
                .and_then(|s| s.parse().ok())
                .unwrap_or(Decimal::ONE);
            Some(ParsedQuote {
                symbol: value.get("product_id")?.as_str()?.to_string(),
                bid_price: value.get("best_bid")?.as_str()?.parse().ok()?,
                ask_price: value.get("best_ask")?.as_str()?.parse().ok()?,
                bid_size: size,
                ask_size: size,
            })
        }
        let subscribe = vec![json!({
            "type": "subscribe",
            "product_ids": symbols,
            "channels": ["ticker"]
        })];
        start_combined_json_quotes(
            "wss://ws-feed.exchange.coinbase.com".to_string(),
            subscribe,
            WsKeepAlive::Frame {
                interval: std::time::Duration::from_secs(20),
            },
            ExchangeType::Coinbase,
            parse,
            signal_sender,
        );
        Ok(true)
    }

    async fn start_quote_websocket(
        &self,
        symbol: &str,
        signal_sender: broadcast::Sender<QuoteSignal>,
    ) -> ExchangeResult<()> {
        let ws_url = "wss://ws-feed.exchange.coinbase.com";
        let symbol = symbol.to_string();

        tokio::spawn(async move {
            let mut pacer = ReconnectPacer::new();
            loop {
                if signal_sender.receiver_count() == 0 {
                    return;
                }
                match connect_with_retry(ws_url).await {
                    Ok((ws_stream, _)) => {
                        let connected_at = tokio::time::Instant::now();
                        let (mut write, mut read) = ws_stream.split();

                        let subscribe_msg = json!({
                            "type": "subscribe",
                            "product_ids": [symbol.clone()],
                            "channels": ["ticker"]
                        });

                        if write
                            .send(Message::Text(subscribe_msg.to_string().into()))
                            .await
                            .is_err()
                        {
                            pacer.session_ended(connected_at).await;
                            continue;
                        }

                        loop {
                            match read.next().await {
                                Some(Ok(Message::Text(text))) => {
                                    if let Ok(json) = serde_json::from_str::<Value>(&text) {
                                        if json["type"].as_str() != Some("ticker") {
                                            continue;
                                        }

                                        let bid_price = json["best_bid"]
                                            .as_str()
                                            .and_then(|value| value.parse().ok());
                                        let ask_price = json["best_ask"]
                                            .as_str()
                                            .and_then(|value| value.parse().ok());
                                        let last_size = json["last_size"]
                                            .as_str()
                                            .and_then(|value| value.parse().ok());

                                        if let (Some(bid_price), Some(ask_price), Some(size)) =
                                            (bid_price, ask_price, last_size)
                                        {
                                            let signal = QuoteSignal {
                                                symbol: symbol.clone(),
                                                bid_price,
                                                ask_price,
                                                bid_size: size,
                                                ask_size: size,
                                                timestamp: chrono::Utc::now(),
                                                exchange_type: ExchangeType::Coinbase,
                                            };

                                            if signal_sender.send(signal).is_err() {
                                                return;
                                            }
                                        }
                                    }
                                }
                                Some(Ok(Message::Close(_))) | Some(Err(_)) | None => break,
                                _ => {}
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

    async fn stop_kline_websocket(
        &self,
        bot_id: Uuid,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        println!("Stopping Coinbase WebSocket for bot {}", bot_id);
        Ok(())
    }
}
