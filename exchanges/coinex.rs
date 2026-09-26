use crate::exchanges::http_client::{build_low_latency_client, fmt_decimal_wire};
use crate::exchanges::traits::{
    AccountBalance, Exchange, ExchangeResult, ExchangeType, Kline, MarketData, OrderRequest,
    OrderResponse, OrderSide, OrderStatus, OrderType, Position, QuoteSignal, TimeInForce,
    WebSocketSignal,
};
use crate::exchanges::websocket_manager::{ReconnectPacer, connect_with_retry};
use async_trait::async_trait;
use flate2::read::DeflateDecoder;
use futures_util::{SinkExt, StreamExt};
use reqwest::Client;
use rust_decimal::Decimal;
use serde_json::{Value, json};
use std::io::Read;
use std::str::FromStr;
use std::time::Duration;
use tokio::sync::broadcast;
use tokio_tungstenite::tungstenite::Message;
use uuid::Uuid;

/// CoinEx V2 push frames arrive as Binary. They are **gzip** (magic `1f 8b`,
/// measured live 2026-09-11), not the raw deflate this used to assume: raw
/// deflate fails on the gzip header, every frame decoded to `None`, and the
/// CoinEx quote stream silently produced nothing while REST polling carried
/// the venue. Gzip is tried first, raw deflate kept as a fallback in case the
/// venue switches back; text frames carry plain JSON.
fn coinex_decode_frame(msg: &Message) -> Option<String> {
    match msg {
        Message::Text(text) => Some(text.to_string()),
        Message::Binary(bytes) => {
            let mut out = String::new();
            if bytes.starts_with(&[0x1f, 0x8b]) {
                flate2::read::GzDecoder::new(&bytes[..])
                    .read_to_string(&mut out)
                    .ok()
                    .map(|_| out)
            } else {
                DeflateDecoder::new(&bytes[..])
                    .read_to_string(&mut out)
                    .ok()
                    .map(|_| out)
            }
        }
        _ => None,
    }
}

#[cfg(test)]
mod frame_decode_tests {
    use super::*;
    use std::io::Write;

    fn compressed(payload: &str, gzip: bool) -> Message {
        let bytes = if gzip {
            let mut encoder =
                flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
            encoder.write_all(payload.as_bytes()).unwrap();
            encoder.finish().unwrap()
        } else {
            let mut encoder =
                flate2::write::DeflateEncoder::new(Vec::new(), flate2::Compression::default());
            encoder.write_all(payload.as_bytes()).unwrap();
            encoder.finish().unwrap()
        };
        Message::Binary(bytes.into())
    }

    #[test]
    fn gzip_frames_decode() {
        let payload = r#"{"method":"bbo.update","data":{"market":"BTCUSDT"}}"#;
        assert_eq!(coinex_decode_frame(&compressed(payload, true)).as_deref(), Some(payload));
    }

    #[test]
    fn raw_deflate_frames_still_decode() {
        let payload = r#"{"method":"bbo.update"}"#;
        assert_eq!(coinex_decode_frame(&compressed(payload, false)).as_deref(), Some(payload));
    }
}

fn coinex_check_code(response: &Value) -> ExchangeResult<()> {
    if let Some(code) = response.get("code").and_then(Value::as_i64) {
        if code != 0 {
            let msg = response
                .get("message")
                .and_then(Value::as_str)
                .unwrap_or("");
            return Err(format!("CoinEx error {code}: {msg}").into());
        }
    }
    Ok(())
}

fn coinex_decimal(value: &Value, key: &str) -> Decimal {
    value
        .get(key)
        .and_then(Value::as_str)
        .and_then(|raw| Decimal::from_str(raw).ok())
        .unwrap_or(Decimal::ZERO)
}

fn coinex_order_status(text: &str) -> OrderStatus {
    // Defaulting unknown statuses to New keeps the polling loop running rather than
    // declaring a phantom fill. The previous Filled default masked cancelled orders
    // as fills with zero executed quantity.
    match text {
        "open" | "active" | "new" => OrderStatus::New,
        "part_filled" | "partial_filled" | "partially_filled" => OrderStatus::PartiallyFilled,
        "filled" | "done" => OrderStatus::Filled,
        "cancel" | "cancelled" | "canceled" | "part_canceled" | "part_cancelled" => {
            OrderStatus::Canceled
        }
        other => {
            tracing::warn!(target: "coinex", status = other, "unknown CoinEx order status; treating as New");
            OrderStatus::New
        }
    }
}

pub struct CoinExExchange {
    client: Client,
    api_key: String,
    secret_key: String,
    base_url: String,
}

impl CoinExExchange {
    pub fn new(api_key: String, secret_key: String) -> Self {
        Self {
            client: build_low_latency_client(),
            api_key,
            secret_key,
            base_url: "https://api.coinex.com".to_string(),
        }
    }

    fn sign(&self, payload: &str) -> String {
        use hmac::{Hmac, Mac};
        use sha2::Sha256;
        type HmacSha256 = Hmac<Sha256>;
        let mut mac = HmacSha256::new_from_slice(self.secret_key.as_bytes()).unwrap();
        mac.update(payload.as_bytes());
        hex::encode(mac.finalize().into_bytes())
    }

    /// CoinEx V2 signs `METHOD + request_path + body + timestamp` with HMAC-SHA256;
    /// signature is hex lowercase. `body` is the literal JSON for POST or empty for GET.
    async fn signed_request(
        &self,
        method: reqwest::Method,
        request_path: &str,
        body: Option<&Value>,
    ) -> ExchangeResult<Value> {
        let timestamp = chrono::Utc::now().timestamp_millis().to_string();
        let body_str = body.map(|v| v.to_string()).unwrap_or_default();
        let payload = format!(
            "{}{}{}{}",
            method.as_str(),
            request_path,
            body_str,
            timestamp
        );
        let signature = self.sign(&payload);
        let url = format!("{}{}", self.base_url, request_path);

        let mut request = self
            .client
            .request(method.clone(), url)
            .header("X-COINEX-KEY", &self.api_key)
            .header("X-COINEX-SIGN", signature)
            .header("X-COINEX-TIMESTAMP", timestamp)
            .header("Content-Type", "application/json");

        if !body_str.is_empty() {
            request = request.body(body_str);
        }

        let response: Value = request.send().await?.json().await?;
        coinex_check_code(&response)?;
        Ok(response)
    }

    fn map_interval(interval: &str) -> &str {
        match interval {
            "1m" => "1min",
            "3m" => "3min",
            "5m" => "5min",
            "15m" => "15min",
            "30m" => "30min",
            "1h" => "1hour",
            "4h" => "4hour",
            "1d" => "1day",
            _ => "1min",
        }
    }

    fn interval_millis(interval: &str) -> i64 {
        match interval {
            "1m" => 60_000,
            "3m" => 180_000,
            "5m" => 300_000,
            "15m" => 900_000,
            "30m" => 1_800_000,
            "1h" => 3_600_000,
            "4h" => 14_400_000,
            "1d" => 86_400_000,
            _ => 60_000,
        }
    }
}

#[async_trait]
impl Exchange for CoinExExchange {
    fn get_type(&self) -> ExchangeType {
        ExchangeType::CoinEx
    }

    async fn get_symbols(&self) -> ExchangeResult<Vec<String>> {
        let url = format!("{}/v1/market/list", self.base_url);
        let resp: Value = self.client.get(url).send().await?.json().await?;
        let symbols = resp["data"]
            .as_array()
            .unwrap_or(&vec![])
            .iter()
            .filter_map(|s| s.as_str().map(String::from))
            .collect();
        Ok(symbols)
    }

    async fn get_symbol_filters(
        &self,
        symbol: &str,
    ) -> ExchangeResult<crate::venue_filters::SymbolFilters> {
        // CoinEx V2 spot market info reports precision as integer decimal-place counts,
        // not step strings: base_ccy_precision (quantity) and quote_ccy_precision
        // (price). They map straight onto our scales, no step_to_scale needed.
        let path = format!("/v2/spot/market?market={symbol}");
        let url = format!("{}{}", self.base_url, path);
        let response: Value = self.client.get(url).send().await?.json().await?;
        coinex_check_code(&response)?;
        let entry = response["data"]
            .as_array()
            .and_then(|arr| arr.first())
            .ok_or_else(|| format!("CoinEx get_symbol_filters: no market entry for {symbol}"))?;

        let quantity_scale = entry["base_ccy_precision"].as_u64().ok_or_else(|| {
            format!("CoinEx get_symbol_filters: missing base_ccy_precision for {symbol}")
        })? as u32;
        let price_scale = entry["quote_ccy_precision"].as_u64().ok_or_else(|| {
            format!("CoinEx get_symbol_filters: missing quote_ccy_precision for {symbol}")
        })? as u32;
        // `min_amount` is a base-currency floor (string). CoinEx exposes no
        // direct notional filter on this endpoint, so leave it `None` and
        // let the caller fall back to its family-default notional.
        let min_qty = entry["min_amount"]
            .as_str()
            .and_then(|s| s.parse::<Decimal>().ok());

        Ok(crate::venue_filters::SymbolFilters {
            quantity_scale,
            price_scale,
            min_notional: None,
            min_qty,
        })
    }

    async fn get_market_data(&self, symbol: &str) -> ExchangeResult<MarketData> {
        let url = format!("{}/v1/market/ticker?market={}", self.base_url, symbol);
        let resp: Value = self.client.get(url).send().await?.json().await?;
        let ticker = resp
            .get("data")
            .and_then(|d| d.get("ticker"))
            .ok_or("Missing ticker")?;

        Ok(MarketData {
            symbol: symbol.to_string(),
            price: ticker["last"].as_str().unwrap_or("0").parse()?,
            bid_price: ticker["buy"].as_str().unwrap_or("0").parse()?,
            ask_price: ticker["sell"].as_str().unwrap_or("0").parse()?,
            volume: ticker["vol"].as_str().unwrap_or("0").parse()?,
            timestamp: chrono::Utc::now(),
        })
    }

    async fn place_order(&self, order: OrderRequest) -> ExchangeResult<OrderResponse> {
        let order_type = match (order.order_type.clone(), order.time_in_force.clone()) {
            (OrderType::Market, _) => "market",
            (_, Some(TimeInForce::IOC)) => "ioc",
            (_, Some(TimeInForce::FOK)) => "fok",
            _ => "limit",
        };
        let mut body = json!({
            "market": order.symbol,
            "market_type": "SPOT",
            "side": match order.side { OrderSide::Buy => "buy", OrderSide::Sell => "sell" },
            "type": order_type,
            "amount": fmt_decimal_wire(order.quantity),
        });
        if let Some(price) = order.price {
            body["price"] = json!(fmt_decimal_wire(price));
        }
        let response = self
            .signed_request(reqwest::Method::POST, "/v2/spot/order", Some(&body))
            .await?;
        let data = response
            .get("data")
            .ok_or("CoinEx place_order: missing data")?;
        let order_id = data
            .get("order_id")
            .map(|v| {
                v.as_i64()
                    .map(|n| n.to_string())
                    .or_else(|| v.as_str().map(str::to_string))
                    .unwrap_or_default()
            })
            .unwrap_or_default();
        if order_id.is_empty() {
            return Err("CoinEx place_order: missing order_id".into());
        }
        Ok(OrderResponse {
            id: order_id,
            symbol: order.symbol,
            side: order.side,
            quantity: order.quantity,
            filled_quantity: coinex_decimal(data, "filled_amount"),
            price: coinex_decimal(data, "price").max(order.price.unwrap_or(Decimal::ZERO)),
            status: coinex_order_status(data["status"].as_str().unwrap_or("")),
            created_at: chrono::Utc::now(),
        })
    }

    async fn cancel_order(&self, symbol: &str, order_id: &str) -> ExchangeResult<()> {
        // CoinEx accepts order_id as integer; fall back to passing the raw string
        // when it doesn't parse so any future ID format still flows through.
        let order_id_value = order_id
            .parse::<i64>()
            .map(|n| Value::from(n))
            .unwrap_or_else(|_| Value::from(order_id));
        let body = json!({
            "market": symbol,
            "market_type": "SPOT",
            "order_id": order_id_value,
        });
        self.signed_request(reqwest::Method::POST, "/v2/spot/cancel-order", Some(&body))
            .await?;
        Ok(())
    }

    async fn get_order(&self, symbol: &str, order_id: &str) -> ExchangeResult<OrderResponse> {
        let path = format!("/v2/spot/order-status?market={symbol}&order_id={order_id}");
        let response = self
            .signed_request(reqwest::Method::GET, &path, None)
            .await?;
        let data = response
            .get("data")
            .ok_or("CoinEx get_order: missing data")?;
        Ok(OrderResponse {
            id: data
                .get("order_id")
                .and_then(|v| {
                    v.as_i64()
                        .map(|n| n.to_string())
                        .or_else(|| v.as_str().map(str::to_string))
                })
                .unwrap_or_else(|| order_id.to_string()),
            symbol: symbol.to_string(),
            side: match data["side"].as_str() {
                Some("sell") => OrderSide::Sell,
                _ => OrderSide::Buy,
            },
            quantity: coinex_decimal(data, "amount"),
            filled_quantity: coinex_decimal(data, "filled_amount"),
            price: coinex_decimal(data, "price"),
            status: coinex_order_status(data["status"].as_str().unwrap_or("")),
            created_at: chrono::Utc::now(),
        })
    }

    async fn get_balances(&self) -> ExchangeResult<Vec<AccountBalance>> {
        let response = self
            .signed_request(reqwest::Method::GET, "/v2/assets/spot/balance", None)
            .await?;
        let mut out = Vec::new();
        if let Some(rows) = response["data"].as_array() {
            for row in rows {
                let asset = row["ccy"].as_str().unwrap_or("").to_string();
                if asset.is_empty() {
                    continue;
                }
                out.push(AccountBalance {
                    asset,
                    free: coinex_decimal(row, "available"),
                    locked: coinex_decimal(row, "frozen"),
                });
            }
        }
        Ok(out)
    }

    async fn get_positions(&self) -> ExchangeResult<Vec<Position>> {
        Err("CoinEx positions not supported for spot".into())
    }

    async fn set_leverage(&self, _symbol: &str, _leverage: u32) -> ExchangeResult<()> {
        Err("CoinEx leverage not implemented".into())
    }

    async fn get_klines(
        &self,
        symbol: &str,
        interval: &str,
        limit: Option<u32>,
    ) -> ExchangeResult<Vec<Kline>> {
        let mapped = Self::map_interval(interval);
        let url = format!(
            "{}/v1/market/kline?market={}&type={}&limit={}",
            self.base_url,
            symbol,
            mapped,
            limit.unwrap_or(200)
        );
        let resp: Value = self.client.get(url).send().await?.json().await?;
        let data = resp["data"].as_array().ok_or("Missing kline data")?;

        let klines = data
            .iter()
            .filter_map(|arr| arr.as_array())
            .filter_map(|vals| {
                let ts = vals.get(0)?.as_i64()?;
                let open = vals.get(1)?.as_str()?.parse().ok()?;
                let close = vals.get(2)?.as_str()?.parse().ok()?;
                let high = vals.get(3)?.as_str()?.parse().ok()?;
                let low = vals.get(4)?.as_str()?.parse().ok()?;
                let volume = vals.get(5)?.as_str()?.parse().ok()?;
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

        Ok(klines)
    }

    /// CoinEx V2 spot kline stream over `wss://socket.coinex.com/v2/spot`.
    /// Push frames are gzip/deflate Binary; `coinex_decode_frame` normalises
    /// them to JSON before parsing. Heartbeat is `server.ping` every 25 s -
    /// CoinEx disconnects idle sockets after ~30 s.
    async fn start_kline_websocket(
        &self,
        symbol: &str,
        timeframe: &str,
        bot_id: Uuid,
        signal_sender: broadcast::Sender<WebSocketSignal>,
    ) -> ExchangeResult<()> {
        let symbol = symbol.to_string();
        let timeframe = timeframe.to_string();
        let period_secs = Self::interval_millis(&timeframe) / 1000;
        let interval_ms = period_secs * 1000;
        let ws_url = "wss://socket.coinex.com/v2/spot".to_string();

        tokio::spawn(async move {
            let mut pacer = ReconnectPacer::new();
            loop {
                if signal_sender.receiver_count() == 0 {
                    return;
                }
                match connect_with_retry(&ws_url).await {
                    Ok((ws_stream, _)) => {
                        let connected_at = tokio::time::Instant::now();
                        println!("Connected to CoinEx WebSocket (kline {})", symbol);
                        let (mut write, mut read) = ws_stream.split();

                        let sub = json!({
                            "method": "kline.subscribe",
                            "params": {"market": symbol, "period": period_secs},
                            "id": 1
                        });
                        if write
                            .send(Message::Text(sub.to_string().into()))
                            .await
                            .is_err()
                        {
                            pacer.session_ended(connected_at).await;
                            continue;
                        }

                        let mut ping_timer = tokio::time::interval(Duration::from_secs(25));
                        ping_timer.tick().await; // skip first immediate tick

                        loop {
                            tokio::select! {
                                _ = ping_timer.tick() => {
                                    let ping = json!({"method": "server.ping", "params": {}, "id": 0});
                                    if write.send(Message::Text(ping.to_string().into())).await.is_err() {
                                        break;
                                    }
                                }
                                msg = read.next() => {
                                    let Some(Ok(frame)) = msg else { break };
                                    if matches!(frame, Message::Close(_)) { break; }
                                    let Some(text) = coinex_decode_frame(&frame) else { continue };
                                    let Ok(value) = serde_json::from_str::<Value>(&text) else { continue };
                                    if value.get("method").and_then(Value::as_str) != Some("kline.update") {
                                        continue;
                                    }
                                    let Some(data) = value.get("data") else { continue };
                                    // CoinEx V2 pushes klines as an array of candle objects;
                                    // take the latest entry on every update tick.
                                    let candle = data
                                        .get("kline")
                                        .and_then(Value::as_array)
                                        .and_then(|arr| arr.last());
                                    let Some(candle) = candle else { continue };
                                    let open_time = candle
                                        .get("created_at")
                                        .and_then(Value::as_i64)
                                        .unwrap_or(0);
                                    let open = candle.get("open").and_then(Value::as_str).and_then(|s| s.parse().ok());
                                    let high = candle.get("high").and_then(Value::as_str).and_then(|s| s.parse().ok());
                                    let low = candle.get("low").and_then(Value::as_str).and_then(|s| s.parse().ok());
                                    let close = candle.get("close").and_then(Value::as_str).and_then(|s| s.parse().ok());
                                    let volume = candle.get("volume").and_then(Value::as_str).and_then(|s| s.parse().ok());
                                    if let (Some(open), Some(high), Some(low), Some(close), Some(volume)) =
                                        (open, high, low, close, volume)
                                    {
                                        let signal = WebSocketSignal {
                                            bot_id,
                                            symbol: symbol.clone(),
                                            timeframe: timeframe.clone(),
                                            kline: Kline {
                                                open_time,
                                                close_time: open_time + interval_ms,
                                                open,
                                                high,
                                                low,
                                                close,
                                                volume,
                                            },
                                            exchange_type: ExchangeType::CoinEx,
                                        };
                                        if signal_sender.send(signal).is_err() {
                                            return;
                                        }
                                    }
                                }
                            }
                        }
                        println!("🔄 Reconnecting CoinEx kline WebSocket...");
                        pacer.session_ended(connected_at).await;
                    }
                    Err(_) => pacer.connect_failed().await,
                }
            }
        });

        Ok(())
    }

    /// Combined form of `start_quote_websocket`: one connection subscribed to
    /// every market's BBO. Each `bbo.update` carries `market`, so frames route
    /// to the right pair. Replaces the one-socket-per-symbol fan-out. CoinEx
    /// frames are deflate-compressed binary, so this can't use the shared JSON
    /// driver - it mirrors the per-symbol loop but subscribes the whole list.
    async fn start_quote_websocket_batch(
        &self,
        symbols: &[String],
        signal_sender: broadcast::Sender<QuoteSignal>,
    ) -> ExchangeResult<bool> {
        if symbols.is_empty() {
            return Ok(false);
        }
        let market_list = symbols.to_vec();
        let ws_url = "wss://socket.coinex.com/v2/spot".to_string();

        tokio::spawn(async move {
            let mut pacer = ReconnectPacer::new();
            loop {
                if signal_sender.receiver_count() == 0 {
                    return;
                }
                match connect_with_retry(&ws_url).await {
                    Ok((ws_stream, _)) => {
                        let connected_at = tokio::time::Instant::now();
                        let (mut write, mut read) = ws_stream.split();
                        let sub = json!({
                            "method": "bbo.subscribe",
                            "params": {"market_list": market_list.clone()},
                            "id": 1
                        });
                        if write
                            .send(Message::Text(sub.to_string().into()))
                            .await
                            .is_err()
                        {
                            pacer.session_ended(connected_at).await;
                            continue;
                        }

                        let mut ping_timer = tokio::time::interval(Duration::from_secs(25));
                        ping_timer.tick().await;

                        loop {
                            tokio::select! {
                                _ = ping_timer.tick() => {
                                    let ping = json!({"method": "server.ping", "params": {}, "id": 0});
                                    if write.send(Message::Text(ping.to_string().into())).await.is_err() {
                                        break;
                                    }
                                }
                                msg = read.next() => {
                                    let Some(Ok(frame)) = msg else { break };
                                    if matches!(frame, Message::Close(_)) { break; }
                                    let Some(text) = coinex_decode_frame(&frame) else { continue };
                                    let Ok(value) = serde_json::from_str::<Value>(&text) else { continue };
                                    if value.get("method").and_then(Value::as_str) != Some("bbo.update") {
                                        continue;
                                    }
                                    let Some(data) = value.get("data") else { continue };
                                    // Route by the market in the push, not a captured symbol.
                                    let Some(symbol) = data.get("market").and_then(Value::as_str).map(str::to_string) else { continue };
                                    let bid = data.get("best_bid_price").and_then(Value::as_str).and_then(|s| s.parse().ok());
                                    let ask = data.get("best_ask_price").and_then(Value::as_str).and_then(|s| s.parse().ok());
                                    let bid_size = data.get("best_bid_size").and_then(Value::as_str).and_then(|s| s.parse().ok()).unwrap_or(Decimal::ONE);
                                    let ask_size = data.get("best_ask_size").and_then(Value::as_str).and_then(|s| s.parse().ok()).unwrap_or(Decimal::ONE);
                                    if let (Some(bid_price), Some(ask_price)) = (bid, ask) {
                                        let signal = QuoteSignal {
                                            symbol,
                                            bid_price,
                                            ask_price,
                                            bid_size,
                                            ask_size,
                                            timestamp: chrono::Utc::now(),
                                            exchange_type: ExchangeType::CoinEx,
                                        };
                                        if signal_sender.send(signal).is_err() {
                                            return;
                                        }
                                    }
                                }
                            }
                        }
                        pacer.session_ended(connected_at).await;
                    }
                    Err(_) => pacer.connect_failed().await,
                }
            }
        });
        Ok(true)
    }

    /// CoinEx V2 BBO (best bid/offer) push - one frame per book-top change,
    /// with both prices and sizes. Same socket/heartbeat shape as kline.
    async fn start_quote_websocket(
        &self,
        symbol: &str,
        signal_sender: broadcast::Sender<QuoteSignal>,
    ) -> ExchangeResult<()> {
        let symbol = symbol.to_string();
        let ws_url = "wss://socket.coinex.com/v2/spot".to_string();

        tokio::spawn(async move {
            let mut pacer = ReconnectPacer::new();
            loop {
                if signal_sender.receiver_count() == 0 {
                    return;
                }
                match connect_with_retry(&ws_url).await {
                    Ok((ws_stream, _)) => {
                        let connected_at = tokio::time::Instant::now();
                        let (mut write, mut read) = ws_stream.split();
                        let sub = json!({
                            "method": "bbo.subscribe",
                            "params": {"market_list": [symbol]},
                            "id": 1
                        });
                        if write
                            .send(Message::Text(sub.to_string().into()))
                            .await
                            .is_err()
                        {
                            pacer.session_ended(connected_at).await;
                            continue;
                        }

                        let mut ping_timer = tokio::time::interval(Duration::from_secs(25));
                        ping_timer.tick().await;

                        loop {
                            tokio::select! {
                                _ = ping_timer.tick() => {
                                    let ping = json!({"method": "server.ping", "params": {}, "id": 0});
                                    if write.send(Message::Text(ping.to_string().into())).await.is_err() {
                                        break;
                                    }
                                }
                                msg = read.next() => {
                                    let Some(Ok(frame)) = msg else { break };
                                    if matches!(frame, Message::Close(_)) { break; }
                                    let Some(text) = coinex_decode_frame(&frame) else { continue };
                                    let Ok(value) = serde_json::from_str::<Value>(&text) else { continue };
                                    if value.get("method").and_then(Value::as_str) != Some("bbo.update") {
                                        continue;
                                    }
                                    let Some(data) = value.get("data") else { continue };
                                    let bid = data.get("best_bid_price").and_then(Value::as_str).and_then(|s| s.parse().ok());
                                    let ask = data.get("best_ask_price").and_then(Value::as_str).and_then(|s| s.parse().ok());
                                    let bid_size = data.get("best_bid_size").and_then(Value::as_str).and_then(|s| s.parse().ok()).unwrap_or(Decimal::ONE);
                                    let ask_size = data.get("best_ask_size").and_then(Value::as_str).and_then(|s| s.parse().ok()).unwrap_or(Decimal::ONE);
                                    if let (Some(bid_price), Some(ask_price)) = (bid, ask) {
                                        let signal = QuoteSignal {
                                            symbol: symbol.clone(),
                                            bid_price,
                                            ask_price,
                                            bid_size,
                                            ask_size,
                                            timestamp: chrono::Utc::now(),
                                            exchange_type: ExchangeType::CoinEx,
                                        };
                                        if signal_sender.send(signal).is_err() {
                                            return;
                                        }
                                    }
                                }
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

    async fn stop_kline_websocket(&self, _bot_id: Uuid) -> ExchangeResult<()> {
        Ok(())
    }
}
