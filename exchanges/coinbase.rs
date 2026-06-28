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

        // `symbol` is already the Coinbase product id (dash form, e.g.
        // "BTC-USD") — the same value `get_market_data`/`get_symbols` use
        // directly in the path. The Coinbase Exchange API
        // (api.exchange.coinbase.com) returns a single product object here,
        // or `{"message": "NotFound"}` for an unknown product.
        let url = format!("{}/products/{}", self.base_url, symbol);
        let response: Value = self.client.get(&url).send().await?.json().await?;

        // A product-not-found (or any error) comes back as `{"message": …}`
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

        // `quote_increment` is the price tick; `base_increment` is the
        // quantity step. Both are required by the schema, so a missing/
        // garbled value is a hard error (no sane family default to recover
        // the right tick from).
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

        // Coinbase Pro models post-only as a separate `post_only: true` flag
        // and uses a `time_in_force` field for the others. GTT (good-til-time)
        // requires an additional `cancel_after` parameter we don't carry, so
        // we omit it from the mapping.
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

        // Coinbase returns rejections as HTTP 200 with `{"message":"…"}` and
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
            // Coinbase returns `status` (+ `done_reason` for terminal states)
            // on the POST /orders response. Hardcoding `New` here previously
            // forced the executor to poll a completed order and treated
            // rejected orders as still-pending.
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
            // Map Coinbase Pro's status string. "done" with `done_reason`
            // distinguishes filled vs canceled. exchange_adapter's polling
            // loop relies on this returning anything other than `New` as
            // definitive.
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

        let klines = response
            .as_array()
            .unwrap()
            .iter()
            .take(limit.unwrap_or(500) as usize)
            .map(|candle| {
                let c = candle.as_array().unwrap();
                Kline {
                    open_time: c[0].as_i64().unwrap() * 1000,
                    low: c[1].as_str().unwrap().parse().unwrap(),
                    high: c[2].as_str().unwrap().parse().unwrap(),
                    open: c[3].as_str().unwrap().parse().unwrap(),
                    close: c[4].as_str().unwrap().parse().unwrap(),
                    volume: c[5].as_str().unwrap().parse().unwrap(),
                    close_time: (c[0].as_i64().unwrap() + granularity) * 1000,
                }
            })
            .collect();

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
            loop {
                if signal_sender.receiver_count() == 0 {
                    return;
                }
                match connect_with_retry(ws_url).await {
                    Ok((ws_stream, _)) => {
                        println!("✅ Connected to Coinbase WebSocket");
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
                            println!("⚠️ Failed to subscribe: {}", e);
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
                                                    println!("❌ Signal sender closed for bot {}", bot_id);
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
                                            println!("⚠️ Coinbase WebSocket error: {}", e);
                                            break;
                                        }
                                        None => break,
                                        _ => {}
                                    }
                                }

                                _ = heartbeat_interval.tick() => {
                                    let heartbeat = json!({"type": "heartbeat"});
                                    if let Err(e) = write.send(Message::Text(heartbeat.to_string().into())).await {
                                        println!("⚠️ Failed to send heartbeat: {}", e);
                                        break;
                                    }
                                }
                            }
                        }

                        println!("🔄 Reconnecting Coinbase WebSocket...");
                    }
                    Err(e) => {
                        println!("❌ Failed to connect to Coinbase WebSocket: {}", e);
                        tokio::time::sleep(tokio::time::Duration::from_secs(5)).await;
                    }
                }
            }
        });

        Ok(())
    }

    async fn start_quote_websocket(
        &self,
        symbol: &str,
        signal_sender: broadcast::Sender<QuoteSignal>,
    ) -> ExchangeResult<()> {
        let ws_url = "wss://ws-feed.exchange.coinbase.com";
        let symbol = symbol.to_string();

        tokio::spawn(async move {
            loop {
                if signal_sender.receiver_count() == 0 {
                    return;
                }
                match connect_with_retry(ws_url).await {
                    Ok((ws_stream, _)) => {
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
                    }
                    Err(_) => tokio::time::sleep(tokio::time::Duration::from_secs(2)).await,
                }
            }
        });

        Ok(())
    }

    /// Collapse the whole symbol universe onto ONE combined Coinbase socket
    /// instead of a connection per symbol. The Coinbase `ticker` channel
    /// accepts every product id in a single subscribe message and tags each
    /// update with its `product_id` (the venue-native symbol passed in), so we
    /// route purely on that field — no translation. Returns `true` (handled)
    /// so the orchestrator skips the per-symbol path.
    async fn start_quote_websocket_batch(
        &self,
        exchange_symbols: &[String],
        signal_sender: broadcast::Sender<QuoteSignal>,
    ) -> ExchangeResult<bool> {
        if exchange_symbols.is_empty() {
            return Ok(false);
        }

        // One subscribe message carrying the entire universe on the `ticker`
        // channel — identical shape to the single-symbol path, just a wider
        // `product_ids` array.
        let subscribe_msg = json!({
            "type": "subscribe",
            "product_ids": exchange_symbols,
            "channels": ["ticker"],
        })
        .to_string();

        // Parse each text frame: keep only `ticker` events, route by
        // `product_id`, and emit best bid/ask. Coinbase's `ticker` feed does
        // not carry per-side top-of-book sizes, only `last_size` (the trade
        // size). Report ZERO sizes so the downstream depth-cap treats them as
        // "unknown" rather than trusting a misleading last-trade quantity.
        let parse = std::sync::Arc::new(|text: &str| -> Vec<ParsedQuote> {
            let json: Value = match serde_json::from_str(text) {
                Ok(value) => value,
                Err(_) => return Vec::new(),
            };
            if json["type"].as_str() != Some("ticker") {
                return Vec::new();
            }
            let symbol = match json["product_id"].as_str() {
                Some(value) => value.to_string(),
                None => return Vec::new(),
            };
            let bid_price = json["best_bid"]
                .as_str()
                .and_then(|value| value.parse().ok());
            let ask_price = json["best_ask"]
                .as_str()
                .and_then(|value| value.parse().ok());
            match (bid_price, ask_price) {
                (Some(bid_price), Some(ask_price)) => vec![ParsedQuote {
                    symbol,
                    bid_price,
                    ask_price,
                    bid_size: Decimal::ZERO,
                    ask_size: Decimal::ZERO,
                }],
                _ => Vec::new(),
            }
        });

        start_combined_json_quotes(
            "wss://ws-feed.exchange.coinbase.com".to_string(),
            vec![subscribe_msg],
            WsKeepAlive::Frame,
            std::time::Duration::from_secs(30),
            parse,
            signal_sender,
            ExchangeType::Coinbase,
        );
        Ok(true)
    }

    async fn stop_kline_websocket(
        &self,
        bot_id: Uuid,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        println!("Stopping Coinbase WebSocket for bot {}", bot_id);
        Ok(())
    }
}
