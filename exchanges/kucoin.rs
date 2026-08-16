use crate::exchanges::http_client::{build_low_latency_client, fmt_decimal_wire};
use crate::exchanges::traits::{
    AccountBalance, Exchange, ExchangeResult, ExchangeType, Kline, MarketData, OrderRequest,
    OrderResponse, OrderSide, OrderStatus, OrderType, Position, QuoteSignal, TimeInForce,
    WebSocketSignal,
};
use crate::exchanges::websocket_manager::{
    ParsedQuote, WsKeepAlive, connect_with_retry, start_combined_json_quotes,
};
use async_trait::async_trait;
use base64::{Engine as _, engine::general_purpose};
use futures_util::{SinkExt, StreamExt};
use reqwest::Client;
use rust_decimal::Decimal;
use serde_json::{Value, json};
use std::str::FromStr;
use std::time::Duration;
use tokio::sync::broadcast;
use tokio_tungstenite::tungstenite::Message;
use uuid::Uuid;

fn kucoin_decimal(value: &Value, key: &str) -> Decimal {
    value
        .get(key)
        .and_then(Value::as_str)
        .and_then(|raw| Decimal::from_str(raw).ok())
        .unwrap_or(Decimal::ZERO)
}

fn kucoin_check_code(response: &Value) -> ExchangeResult<()> {
    match response.get("code").and_then(Value::as_str) {
        Some("200000") | None => Ok(()),
        Some(code) => {
            let msg = response.get("msg").and_then(Value::as_str).unwrap_or("");
            Err(format!("KuCoin error {code}: {msg}").into())
        }
    }
}

fn kucoin_order_status(text: &str, active: Option<bool>) -> OrderStatus {
    // KuCoin HF responses use a mix: `active`/`inOrderBook` booleans plus a
    // `status` string. Map both into the shared enum so partial fills surface.
    // Default unknown statuses to `New` (keep polling) rather than `Filled`,
    // which previously masked cancelled/rejected orders as phantom fills.
    if let Some(true) = active {
        return OrderStatus::New;
    }
    match text {
        "open" | "new" | "active" => OrderStatus::New,
        "match" | "partial" | "partially_filled" => OrderStatus::PartiallyFilled,
        "done" | "filled" => OrderStatus::Filled,
        "cancel" | "canceled" | "cancelled" => OrderStatus::Canceled,
        other => {
            tracing::warn!(target: "kucoin", status = other, "unknown KuCoin order status; treating as New");
            OrderStatus::New
        }
    }
}

pub struct KuCoinExchange {
    client: Client,
    api_key: String,
    secret_key: String,
    passphrase: String,
    base_url: String,
}

impl KuCoinExchange {
    pub fn new(api_key: String, secret_key: String, passphrase: String) -> Self {
        Self {
            client: build_low_latency_client(),
            api_key,
            secret_key,
            passphrase,
            base_url: "https://api.kucoin.com".to_string(),
        }
    }

    fn map_interval(timeframe: &str) -> &str {
        match timeframe {
            "1m" => "1min",
            "3m" => "3min",
            "5m" => "5min",
            "15m" => "15min",
            "30m" => "30min",
            "1h" => "1hour",
            "2h" => "2hour",
            "4h" => "4hour",
            "6h" => "6hour",
            "8h" => "8hour",
            "12h" => "12hour",
            "1d" => "1day",
            _ => "1min",
        }
    }

    fn interval_millis(timeframe: &str) -> i64 {
        match timeframe {
            "1m" => 60_000,
            "3m" => 180_000,
            "5m" => 300_000,
            "15m" => 900_000,
            "30m" => 1_800_000,
            "1h" => 3_600_000,
            "2h" => 7_200_000,
            "4h" => 14_400_000,
            "6h" => 21_600_000,
            "8h" => 28_800_000,
            "12h" => 43_200_000,
            "1d" => 86_400_000,
            _ => 60_000,
        }
    }

    async fn fetch_ws_token(&self) -> ExchangeResult<(String, String, u64)> {
        let url = format!("{}/api/v1/bullet-public", self.base_url);
        let resp: Value = self.client.post(url).send().await?.json().await?;

        let data = resp
            .get("data")
            .and_then(|d| d.as_object())
            .ok_or("Missing data field from KuCoin bullet response")?;

        let token = data
            .get("token")
            .and_then(|t| t.as_str())
            .ok_or("Missing token from KuCoin bullet response")?
            .to_string();

        let instance = data
            .get("instanceServers")
            .and_then(|v| v.as_array())
            .and_then(|arr| arr.first())
            .ok_or("Missing instanceServers from KuCoin bullet response")?;

        let endpoint = instance
            .get("endpoint")
            .and_then(|t| t.as_str())
            .ok_or("Missing endpoint for KuCoin WebSocket")?
            .to_string();

        let ping_interval = instance
            .get("pingInterval")
            .and_then(|t| t.as_u64())
            .unwrap_or(20_000);

        Ok((endpoint, token, ping_interval))
    }

    fn sign(&self, timestamp: &str, method: &str, endpoint: &str, body: &str) -> String {
        use hmac::{Hmac, Mac};
        use sha2::Sha256;

        type HmacSha256 = Hmac<Sha256>;
        let payload = format!("{timestamp}{method}{endpoint}{body}");
        let mut mac = HmacSha256::new_from_slice(self.secret_key.as_bytes()).unwrap();
        mac.update(payload.as_bytes());
        general_purpose::STANDARD.encode(mac.finalize().into_bytes())
    }

    fn signed_passphrase(&self) -> String {
        use hmac::{Hmac, Mac};
        use sha2::Sha256;

        type HmacSha256 = Hmac<Sha256>;
        let mut mac = HmacSha256::new_from_slice(self.secret_key.as_bytes()).unwrap();
        mac.update(self.passphrase.as_bytes());
        general_purpose::STANDARD.encode(mac.finalize().into_bytes())
    }
}

#[async_trait]
impl Exchange for KuCoinExchange {
    fn get_type(&self) -> ExchangeType {
        ExchangeType::KuCoin
    }

    async fn get_symbols(&self) -> ExchangeResult<Vec<String>> {
        let url = format!("{}/api/v2/symbols", self.base_url);
        let resp: Value = self.client.get(url).send().await?.json().await?;
        let symbols = resp["data"]
            .as_array()
            .unwrap_or(&vec![])
            .iter()
            .filter_map(|s| s.get("symbol").and_then(|v| v.as_str()).map(String::from))
            .collect();
        Ok(symbols)
    }

    async fn get_symbol_filters(
        &self,
        symbol: &str,
    ) -> ExchangeResult<crate::venue_filters::SymbolFilters> {
        // `symbol` arrives in KuCoin's dash format (e.g. "BTC-USDT") via
        // `ExchangeFactory::canonical_exchange_symbol`. KuCoin exposes a
        // tightly-scoped single-symbol endpoint whose `data` is a single
        // object (the all-symbols endpoint returns an array instead), so we
        // avoid scanning the full universe.
        let url = format!("{}/api/v2/symbols/{}", self.base_url, symbol);
        let response: Value = self.client.get(url).send().await?.json().await?;
        kucoin_check_code(&response)?;
        let entry = response
            .get("data")
            .ok_or_else(|| format!("kucoin symbols: no entry for {symbol}"))?;

        let parse_decimal_field = |key: &str| -> Option<Decimal> {
            entry
                .get(key)
                .and_then(Value::as_str)
                .and_then(|s| s.parse().ok())
        };

        // `priceIncrement` is KuCoin's tick size; `baseIncrement` is its lot
        // step. Both are wire strings → Decimal → decimal-place count.
        let price_scale = parse_decimal_field("priceIncrement")
            .and_then(crate::venue_filters::step_to_scale)
            .ok_or_else(|| {
                format!("kucoin symbols: missing/invalid priceIncrement for {symbol}")
            })?;
        let quantity_scale = parse_decimal_field("baseIncrement")
            .and_then(crate::venue_filters::step_to_scale)
            .ok_or_else(|| format!("kucoin symbols: missing/invalid baseIncrement for {symbol}"))?;
        // `baseMinSize` is the min order size in base; `minFunds` is the min
        // order funds in quote (our notional floor). Leave a missing/zero
        // value as `None` so it doesn't override another venue's cap.
        let min_qty = parse_decimal_field("baseMinSize").filter(|d| *d > Decimal::ZERO);
        let min_notional = parse_decimal_field("minFunds").filter(|d| *d > Decimal::ZERO);

        Ok(crate::venue_filters::SymbolFilters {
            quantity_scale,
            price_scale,
            min_notional,
            min_qty,
        })
    }

    async fn get_market_data(&self, symbol: &str) -> ExchangeResult<MarketData> {
        let url = format!(
            "{}/api/v1/market/orderbook/level1?symbol={}",
            self.base_url, symbol
        );
        let resp: Value = self.client.get(url).send().await?.json().await?;
        let data = resp.get("data").ok_or("Missing market data")?;

        Ok(MarketData {
            symbol: symbol.to_string(),
            price: data["price"].as_str().unwrap_or("0").parse()?,
            bid_price: data["bestBid"].as_str().unwrap_or("0").parse()?,
            ask_price: data["bestAsk"].as_str().unwrap_or("0").parse()?,
            volume: data["size"].as_str().unwrap_or("0").parse()?,
            timestamp: chrono::Utc::now(),
        })
    }

    async fn place_order(&self, order: OrderRequest) -> ExchangeResult<OrderResponse> {
        let endpoint = "/api/v1/hf/orders";
        let timestamp = chrono::Utc::now().timestamp_millis().to_string();
        let is_post_only = matches!(order.order_type, OrderType::Limit)
            && matches!(order.time_in_force, Some(TimeInForce::PostOnly));
        let body = json!({
            "clientOid": Uuid::new_v4().to_string(),
            "symbol": order.symbol,
            "type": match order.order_type { OrderType::Market => "market", _ => "limit" },
            "side": match order.side { OrderSide::Buy => "buy", OrderSide::Sell => "sell" },
            "price": order.price.map(fmt_decimal_wire),
            "size": fmt_decimal_wire(order.quantity),
            "timeInForce": match order.time_in_force.unwrap_or(TimeInForce::IOC) {
                TimeInForce::GTC => "GTC",
                TimeInForce::IOC => "IOC",
                TimeInForce::FOK => "FOK",
                // KuCoin expresses post-only through a separate flag and
                // still requires GTC as the time-in-force value.
                TimeInForce::PostOnly => "GTC",
            },
            "postOnly": is_post_only,
        })
        .to_string();
        let signature = self.sign(&timestamp, "POST", endpoint, &body);
        let passphrase = self.signed_passphrase();
        let url = format!("{}{}", self.base_url, endpoint);

        let response: Value = self
            .client
            .post(url)
            .header("KC-API-KEY", &self.api_key)
            .header("KC-API-SIGN", signature)
            .header("KC-API-TIMESTAMP", timestamp)
            .header("KC-API-PASSPHRASE", passphrase)
            .header("KC-API-KEY-VERSION", "2")
            .header("Content-Type", "application/json")
            .body(body)
            .send()
            .await?
            .json()
            .await?;
        kucoin_check_code(&response)?;
        let order_id = response["data"]["orderId"]
            .as_str()
            .unwrap_or_default()
            .to_string();
        if order_id.is_empty() {
            return Err("KuCoin place_order: missing orderId".into());
        }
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
        let endpoint = format!("/api/v1/hf/orders/{order_id}?symbol={symbol}");
        let timestamp = chrono::Utc::now().timestamp_millis().to_string();
        let signature = self.sign(&timestamp, "DELETE", &endpoint, "");
        let passphrase = self.signed_passphrase();
        let url = format!("{}{}", self.base_url, endpoint);
        let response: Value = self
            .client
            .delete(url)
            .header("KC-API-KEY", &self.api_key)
            .header("KC-API-SIGN", signature)
            .header("KC-API-TIMESTAMP", timestamp)
            .header("KC-API-PASSPHRASE", passphrase)
            .header("KC-API-KEY-VERSION", "2")
            .send()
            .await?
            .json()
            .await?;
        kucoin_check_code(&response)?;
        Ok(())
    }

    async fn get_order(&self, symbol: &str, order_id: &str) -> ExchangeResult<OrderResponse> {
        let endpoint = format!("/api/v1/hf/orders/{order_id}?symbol={symbol}");
        let timestamp = chrono::Utc::now().timestamp_millis().to_string();
        let signature = self.sign(&timestamp, "GET", &endpoint, "");
        let passphrase = self.signed_passphrase();
        let url = format!("{}{}", self.base_url, endpoint);
        let response: Value = self
            .client
            .get(url)
            .header("KC-API-KEY", &self.api_key)
            .header("KC-API-SIGN", signature)
            .header("KC-API-TIMESTAMP", timestamp)
            .header("KC-API-PASSPHRASE", passphrase)
            .header("KC-API-KEY-VERSION", "2")
            .send()
            .await?
            .json()
            .await?;
        kucoin_check_code(&response)?;
        let item = response
            .get("data")
            .ok_or("KuCoin get_order: missing data")?;
        let active = item.get("active").and_then(Value::as_bool);
        Ok(OrderResponse {
            id: item["id"].as_str().unwrap_or(order_id).to_string(),
            symbol: symbol.to_string(),
            side: match item["side"].as_str() {
                Some("sell") => OrderSide::Sell,
                _ => OrderSide::Buy,
            },
            quantity: kucoin_decimal(item, "size"),
            filled_quantity: kucoin_decimal(item, "dealSize"),
            price: kucoin_decimal(item, "price").max(kucoin_decimal(item, "dealFunds")),
            status: kucoin_order_status(item["status"].as_str().unwrap_or(""), active),
            created_at: chrono::Utc::now(),
        })
    }

    async fn get_balances(&self) -> ExchangeResult<Vec<AccountBalance>> {
        let endpoint = "/api/v1/accounts?type=trade_hf";
        let timestamp = chrono::Utc::now().timestamp_millis().to_string();
        let signature = self.sign(&timestamp, "GET", endpoint, "");
        let passphrase = self.signed_passphrase();
        let url = format!("{}{}", self.base_url, endpoint);
        let response: Value = self
            .client
            .get(url)
            .header("KC-API-KEY", &self.api_key)
            .header("KC-API-SIGN", signature)
            .header("KC-API-TIMESTAMP", timestamp)
            .header("KC-API-PASSPHRASE", passphrase)
            .header("KC-API-KEY-VERSION", "2")
            .send()
            .await?
            .json()
            .await?;
        kucoin_check_code(&response)?;
        Ok(response["data"]
            .as_array()
            .unwrap_or(&vec![])
            .iter()
            .map(|entry| AccountBalance {
                asset: entry["currency"].as_str().unwrap_or_default().to_string(),
                free: entry["available"]
                    .as_str()
                    .unwrap_or("0")
                    .parse()
                    .unwrap_or(Decimal::ZERO),
                locked: entry["holds"]
                    .as_str()
                    .unwrap_or("0")
                    .parse()
                    .unwrap_or(Decimal::ZERO),
            })
            .collect())
    }

    async fn get_positions(&self) -> ExchangeResult<Vec<Position>> {
        Err("KuCoin positions not supported for spot".into())
    }

    async fn set_leverage(&self, _symbol: &str, _leverage: u32) -> ExchangeResult<()> {
        Err("KuCoin leverage not implemented".into())
    }

    async fn get_klines(
        &self,
        symbol: &str,
        interval: &str,
        limit: Option<u32>,
    ) -> ExchangeResult<Vec<Kline>> {
        let mapped = Self::map_interval(interval);
        let url = format!(
            "{}/api/v1/market/candles?type={}&symbol={}&limit={}",
            self.base_url,
            mapped,
            symbol,
            limit.unwrap_or(200)
        );
        let resp: Value = self.client.get(url).send().await?.json().await?;
        let data = resp["data"].as_array().ok_or("Missing candle data")?;

        let candles = data
            .iter()
            .filter_map(|entry| entry.as_array())
            .filter_map(|values| {
                let ts = values.get(0)?.as_str()?.parse::<i64>().ok()?;
                let open = values.get(1)?.as_str()?.parse().ok()?;
                let close = values.get(2)?.as_str()?.parse().ok()?;
                let high = values.get(3)?.as_str()?.parse().ok()?;
                let low = values.get(4)?.as_str()?.parse().ok()?;
                let volume = values.get(5)?.as_str()?.parse().ok()?;
                Some(Kline {
                    open_time: ts * 1000,
                    close_time: ts * 1000 + Self::interval_millis(interval),
                    open,
                    high,
                    low,
                    close,
                    volume,
                })
            })
            .collect();

        Ok(candles)
    }

    async fn start_kline_websocket(
        &self,
        symbol: &str,
        timeframe: &str,
        bot_id: Uuid,
        signal_sender: broadcast::Sender<WebSocketSignal>,
    ) -> ExchangeResult<()> {
        let (endpoint, token, ping_interval) = self.fetch_ws_token().await?;
        let connect_id = Uuid::new_v4().to_string();
        let ws_url = format!("{endpoint}?token={token}&connectId={connect_id}");

        let topic = format!(
            "/market/candles:{}_{}",
            symbol,
            Self::map_interval(timeframe)
        );
        let symbol = symbol.to_string();
        let timeframe = timeframe.to_string();

        tokio::spawn(async move {
            loop {
                if signal_sender.receiver_count() == 0 {
                    return;
                }
                match connect_with_retry(&ws_url).await {
                    Ok((ws_stream, _)) => {
                        println!("✅ Connected to KuCoin WebSocket: {}", topic);
                        let (mut write, mut read) = ws_stream.split();

                        let sub_msg = json!({
                            "id": connect_id,
                            "type": "subscribe",
                            "topic": topic,
                            "privateChannel": false,
                            "response": true
                        });

                        if let Err(e) = write.send(Message::Text(sub_msg.to_string().into())).await
                        {
                            println!("⚠️ KuCoin subscribe failed: {}", e);
                            continue;
                        }

                        let mut ping_timer = tokio::time::interval(Duration::from_millis(
                            ping_interval.saturating_sub(500),
                        ));

                        loop {
                            tokio::select! {
                                _ = ping_timer.tick() => {
                                    let ping = json!({"id": chrono::Utc::now().timestamp_millis().to_string(), "type": "ping"});
                                    if let Err(e) = write.send(Message::Text(ping.to_string().into())).await {
                                        println!("⚠️ KuCoin ping failed: {}", e);
                                        break;
                                    }
                                }
                                msg = read.next() => {
                                    match msg {
                                        Some(Ok(Message::Text(text))) => {
                                            if let Ok(json_msg) = serde_json::from_str::<Value>(&text) {
                                                match json_msg.get("type").and_then(|v| v.as_str()) {
                                                    Some("message") => {
                                                        if let Some(data) = json_msg.get("data") {
                                                            if let Some(candles) = data.get("candles").and_then(|c| c.as_array()) {
                                                                if candles.len() >= 6 {
                                                                    if let (Some(ts), Some(open), Some(close), Some(high), Some(low), Some(volume)) = (
                                                                        candles.get(0).and_then(|v| v.as_str()).and_then(|s| s.parse::<i64>().ok()),
                                                                        candles.get(1).and_then(|v| v.as_str()).and_then(|s| s.parse::<Decimal>().ok()),
                                                                        candles.get(2).and_then(|v| v.as_str()).and_then(|s| s.parse::<Decimal>().ok()),
                                                                        candles.get(3).and_then(|v| v.as_str()).and_then(|s| s.parse::<Decimal>().ok()),
                                                                        candles.get(4).and_then(|v| v.as_str()).and_then(|s| s.parse::<Decimal>().ok()),
                                                                        candles.get(5).and_then(|v| v.as_str()).and_then(|s| s.parse::<Decimal>().ok()),
                                                                    ) {
                                                                        let kline = Kline {
                                                                            open_time: ts * 1000,
                                                                            close_time: ts * 1000 + Self::interval_millis(&timeframe),
                                                                            open,
                                                                            high,
                                                                            low,
                                                                            close,
                                                                            volume,
                                                                        };
                                                                        let signal = WebSocketSignal {
                                                                            bot_id,
                                                                            symbol: symbol.clone(),
                                                                            timeframe: timeframe.clone(),
                                                                            kline,
                                                                            exchange_type: ExchangeType::KuCoin,
                                                                        };
                                                                        if signal_sender.send(signal).is_err() {
                                                                            println!("❌ KuCoin signal channel closed");
                                                                            return;
                                                                        }
                                                                    }
                                                                }
                                                            }
                                                        }
                                                    }
                                                    Some("ping") => {
                                                        // Respond to KuCoin server ping promptly to avoid disconnects
                                                        let pong = json!({"id": json_msg.get("id").cloned().unwrap_or(Value::Null), "type": "pong"});
                                                        if let Err(e) = write.send(Message::Text(pong.to_string().into())).await {
                                                            println!("⚠️ KuCoin pong failed: {}", e);
                                                            break;
                                                        }
                                                    }
                                                    _ => {}
                                                }
                                            }
                                        }
                                        Some(Ok(Message::Ping(payload))) => {
                                            if let Err(e) = write.send(Message::Pong(payload)).await {
                                                println!("⚠️ KuCoin pong failed: {}", e);
                                                break;
                                            }
                                        }
                                        Some(Ok(Message::Close(_))) => break,
                                        Some(Err(e)) => {
                                            println!("⚠️ KuCoin WebSocket error: {}", e);
                                            break;
                                        }
                                        None => break,
                                        _ => {}
                                    }
                                }
                            }
                        }
                        println!("🔄 Reconnecting KuCoin WebSocket...");
                    }
                    Err(e) => {
                        println!("❌ KuCoin WebSocket connection failed: {}", e);
                        tokio::time::sleep(Duration::from_secs(5)).await;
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
        let (endpoint, token, ping_interval) = self.fetch_ws_token().await?;
        let connect_id = Uuid::new_v4().to_string();
        let ws_url = format!("{endpoint}?token={token}&connectId={connect_id}");
        let topic = format!("/market/ticker:{symbol}");
        let symbol = symbol.to_string();

        tokio::spawn(async move {
            loop {
                if signal_sender.receiver_count() == 0 {
                    return;
                }
                match connect_with_retry(&ws_url).await {
                    Ok((ws_stream, _)) => {
                        let (mut write, mut read) = ws_stream.split();
                        let sub_msg = json!({
                            "id": connect_id,
                            "type": "subscribe",
                            "topic": topic,
                            "privateChannel": false,
                            "response": true
                        });

                        if write
                            .send(Message::Text(sub_msg.to_string().into()))
                            .await
                            .is_err()
                        {
                            continue;
                        }

                        let mut ping_timer = tokio::time::interval(Duration::from_millis(
                            ping_interval.saturating_sub(500),
                        ));

                        loop {
                            tokio::select! {
                                _ = ping_timer.tick() => {
                                    let ping = json!({"id": chrono::Utc::now().timestamp_millis().to_string(), "type": "ping"});
                                    if write.send(Message::Text(ping.to_string().into())).await.is_err() {
                                        break;
                                    }
                                }
                                msg = read.next() => {
                                    match msg {
                                        Some(Ok(Message::Text(text))) => {
                                            if let Ok(json_msg) = serde_json::from_str::<Value>(&text) {
                                                if json_msg.get("type").and_then(|v| v.as_str()) == Some("message") {
                                                    let Some(data) = json_msg.get("data") else {
                                                        continue;
                                                    };
                                                    let best_bid = data["bestBid"].as_str().and_then(|v| v.parse().ok());
                                                    let best_ask = data["bestAsk"].as_str().and_then(|v| v.parse().ok());
                                                    let best_bid_size = data["bestBidSize"].as_str().and_then(|v| v.parse().ok()).unwrap_or(Decimal::ONE);
                                                    let best_ask_size = data["bestAskSize"].as_str().and_then(|v| v.parse().ok()).unwrap_or(Decimal::ONE);

                                                    if let (Some(bid_price), Some(ask_price)) = (best_bid, best_ask) {
                                                        let signal = QuoteSignal {
                                                            symbol: symbol.clone(),
                                                            bid_price,
                                                            ask_price,
                                                            bid_size: best_bid_size,
                                                            ask_size: best_ask_size,
                                                            timestamp: chrono::Utc::now(),
                                                            exchange_type: ExchangeType::KuCoin,
                                                        };

                                                        if signal_sender.send(signal).is_err() {
                                                            return;
                                                        }
                                                    }
                                                } else if json_msg.get("type").and_then(|v| v.as_str()) == Some("ping") {
                                                    let pong = json!({"id": json_msg.get("id").cloned().unwrap_or(Value::Null), "type": "pong"});
                                                    if write.send(Message::Text(pong.to_string().into())).await.is_err() {
                                                        break;
                                                    }
                                                }
                                            }
                                        }
                                        Some(Ok(Message::Ping(payload))) => {
                                            if write.send(Message::Pong(payload)).await.is_err() {
                                                break;
                                            }
                                        }
                                        Some(Ok(Message::Close(_))) | Some(Err(_)) | None => break,
                                        _ => {}
                                    }
                                }
                            }
                        }
                    }
                    Err(_) => tokio::time::sleep(Duration::from_secs(2)).await,
                }
            }
        });

        Ok(())
    }

    /// Collapse the whole symbol universe onto ONE combined socket instead of one
    /// connection per symbol. KuCoin multiplexes by subscribing a separate ticker
    /// topic per symbol on the single bullet-token connection. Returns `true`
    /// (handled) so the orchestrator skips the per-symbol path.
    async fn start_quote_websocket_batch(
        &self,
        exchange_symbols: &[String],
        signal_sender: broadcast::Sender<QuoteSignal>,
    ) -> ExchangeResult<bool> {
        if exchange_symbols.is_empty() {
            return Ok(false);
        }

        // Fetch the bullet token once up front (same logic as the single-symbol
        // path). The driver reuses this ws_url across reconnects, which is fine.
        let (endpoint, token, ping_interval) = self.fetch_ws_token().await?;
        let connect_id = Uuid::new_v4().to_string();
        let ws_url = format!("{endpoint}?token={token}&connectId={connect_id}");

        // One subscribe message per symbol: a distinct ticker topic each, with a
        // unique id per message.
        let subscribe_msgs: Vec<String> = exchange_symbols
            .iter()
            .enumerate()
            .map(|(idx, symbol)| {
                json!({
                    "id": format!("{connect_id}-{idx}"),
                    "type": "subscribe",
                    "topic": format!("/market/ticker:{symbol}"),
                    "privateChannel": false,
                    "response": true
                })
                .to_string()
            })
            .collect();

        // KuCoin keep-alive: a JSON ping text frame at the server-advised
        // interval (fall back to ~18s if unavailable).
        let ping_payload =
            json!({"id": chrono::Utc::now().timestamp_millis().to_string(), "type": "ping"})
                .to_string();
        let ping_interval = if ping_interval == 0 {
            Duration::from_millis(18_000)
        } else {
            Duration::from_millis(ping_interval.saturating_sub(500))
        };

        // Route each push by stripping the "/market/ticker:" prefix off the
        // echoed topic to recover the symbol. Ignore welcome/ack/pong frames.
        let parse = std::sync::Arc::new(|text: &str| -> Vec<ParsedQuote> {
            let Ok(json_msg) = serde_json::from_str::<Value>(text) else {
                return Vec::new();
            };
            if json_msg.get("type").and_then(|v| v.as_str()) != Some("message") {
                return Vec::new();
            }
            let Some(topic) = json_msg.get("topic").and_then(|v| v.as_str()) else {
                return Vec::new();
            };
            let Some(symbol) = topic.strip_prefix("/market/ticker:") else {
                return Vec::new();
            };
            let Some(data) = json_msg.get("data") else {
                return Vec::new();
            };
            let best_bid: Option<Decimal> = data["bestBid"].as_str().and_then(|v| v.parse().ok());
            let best_ask: Option<Decimal> = data["bestAsk"].as_str().and_then(|v| v.parse().ok());
            let best_bid_size = data["bestBidSize"]
                .as_str()
                .and_then(|v| v.parse().ok())
                .unwrap_or(Decimal::ONE);
            let best_ask_size = data["bestAskSize"]
                .as_str()
                .and_then(|v| v.parse().ok())
                .unwrap_or(Decimal::ONE);
            if let (Some(bid_price), Some(ask_price)) = (best_bid, best_ask) {
                vec![ParsedQuote {
                    symbol: symbol.to_string(),
                    bid_price,
                    ask_price,
                    bid_size: best_bid_size,
                    ask_size: best_ask_size,
                }]
            } else {
                Vec::new()
            }
        });

        start_combined_json_quotes(
            ws_url,
            subscribe_msgs,
            WsKeepAlive::Text(ping_payload),
            ping_interval,
            parse,
            signal_sender,
            ExchangeType::KuCoin,
        );
        Ok(true)
    }

    async fn stop_kline_websocket(&self, bot_id: Uuid) -> ExchangeResult<()> {
        println!("Stopping KuCoin WebSocket for bot {}", bot_id);
        Ok(())
    }
}
