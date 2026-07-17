use crate::exchanges::http_client::{
    build_low_latency_client, fmt_decimal_wire, parse_binance_filters, parse_book_ticker_array,
    parse_level_pairs,
};
use crate::exchanges::traits::*;
use crate::exchanges::websocket_manager::*;
use async_trait::async_trait;
use futures_util::{SinkExt, StreamExt};
use reqwest::Client;
use rust_decimal::Decimal;
use rust_decimal::prelude::FromPrimitive;
use serde::Deserialize;
use serde_json::Value;
use serde_json::json;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;
use tokio::net::TcpStream;
use tokio::sync::Mutex;
use tokio::sync::broadcast;
use tokio::time::timeout;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream, connect_async};
use uuid::Uuid;

/// Map Binance Spot's stringly-typed order status into the trait enum.
/// Used by `get_order`; the polling loop in `exchange_adapter.rs` relies on
/// `OrderStatus::New` meaning "not yet decided by the matching engine".
fn parse_binance_order_status(value: &str) -> OrderStatus {
    match value {
        "FILLED" => OrderStatus::Filled,
        "PARTIALLY_FILLED" => OrderStatus::PartiallyFilled,
        "CANCELED" | "PENDING_CANCEL" => OrderStatus::Canceled,
        "REJECTED" => OrderStatus::Rejected,
        "EXPIRED" | "EXPIRED_IN_MATCH" => OrderStatus::Expired,
        // Default ("NEW" and anything unknown) maps to New, which keeps
        // the polling loop spinning rather than incorrectly reporting a
        // definitive state.
        _ => OrderStatus::New,
    }
}

/// Cap on the WebSocket order attempt before falling back to REST. The WS
/// path is faster on the happy path but we don't want a stalled connection
/// to sink the whole order — REST is fine as a backstop within ~200 ms.
const WS_ORDER_PLACE_TIMEOUT: Duration = Duration::from_millis(200);

#[derive(Deserialize)]
struct BookTickerMsg<'a> {
    #[serde(borrow)]
    b: &'a str,
    #[serde(borrow)]
    a: &'a str,
    #[serde(rename = "B", borrow)]
    bid_size: &'a str,
    #[serde(rename = "A", borrow)]
    ask_size: &'a str,
}

pub struct BinanceSpotExchange {
    client: Client,
    api_key: String,
    secret_key: String,
    base_url: String,
    ws_api_url: String,
    order_ws: Arc<Mutex<Option<WebSocketStream<MaybeTlsStream<TcpStream>>>>>,
}

impl BinanceSpotExchange {
    pub fn new(api_key: String, secret_key: String) -> Self {
        Self {
            client: build_low_latency_client(),
            api_key,
            secret_key,
            // Adopt the latency optimizer's fastest measured mirror when CEX
            // endpoint auto-adoption is enabled; otherwise the canonical host.
            base_url: crate::latency::resolve_cex_base_url(
                "binance_spot",
                "https://api.binance.com",
            ),
            ws_api_url: "wss://ws-api.binance.com:443/ws-api/v3".to_string(),
            order_ws: Arc::new(Mutex::new(None)),
        }
    }

    pub fn new_testnet(api_key: String, secret_key: String) -> Self {
        Self {
            client: build_low_latency_client(),
            api_key,
            secret_key,
            base_url: "https://testnet.binance.vision".to_string(),
            ws_api_url: "wss://ws-api.testnet.binance.vision/ws-api/v3".to_string(),
            order_ws: Arc::new(Mutex::new(None)),
        }
    }

    fn generate_signature(&self, query_string: &str) -> String {
        use hmac::{Hmac, Mac};
        use sha2::Sha256;

        type HmacSha256 = Hmac<Sha256>;
        let mut mac = HmacSha256::new_from_slice(self.secret_key.as_bytes()).unwrap();
        mac.update(query_string.as_bytes());
        hex::encode(mac.finalize().into_bytes())
    }

    /// Sends a signed Binance Spot request using the supplied HTTP method.
    /// Different endpoints require different verbs (account is GET-only,
    /// order/place is POST, order/cancel is DELETE, order/query is GET);
    /// using the wrong verb returns a 405 with an HTML body, which surfaces
    /// as "error decoding response body" further up.
    async fn signed_request(
        &self,
        method: reqwest::Method,
        endpoint: &str,
        params: &mut HashMap<String, String>,
    ) -> ExchangeResult<Value> {
        let timestamp = chrono::Utc::now().timestamp_millis();
        params.insert("timestamp".to_string(), timestamp.to_string());

        let query_string = params
            .iter()
            .map(|(k, v)| format!("{}={}", k, v))
            .collect::<Vec<_>>()
            .join("&");

        let signature = self.generate_signature(&query_string);
        // Binance always accepts the signed query in the URL regardless of
        // method — keeping it there means the same code path works for GET,
        // POST, and DELETE endpoints alike.
        let url = format!(
            "{}/api/v3/{}?{}&signature={}",
            self.base_url, endpoint, query_string, signature
        );
        let response = self
            .client
            .request(method, &url)
            .header("X-MBX-APIKEY", &self.api_key)
            .send()
            .await?;

        // Binance error responses come back as JSON `{"code": -123, "msg": "..."}`
        // with HTTP 4xx; the previous decode would silently surface "error
        // decoding response body" when the body was HTML (e.g. a 405). Read
        // the body as text first so we can produce a useful error.
        let status = response.status();
        let body = response.text().await?;
        let json: Value = serde_json::from_str(&body).map_err(|_| {
            format!(
                "binance {endpoint}: unexpected non-JSON response (status {status}): {}",
                body.chars().take(200).collect::<String>()
            )
        })?;

        if !status.is_success() {
            let msg = json
                .get("msg")
                .and_then(Value::as_str)
                .unwrap_or("unknown error");
            let code = json.get("code").and_then(Value::as_i64).unwrap_or(0);
            return Err(format!("Binance error {code}: {msg} (HTTP {status})").into());
        }
        Ok(json)
    }

    async fn websocket_order_place(&self, order: OrderRequest) -> ExchangeResult<OrderResponse> {
        let timestamp = chrono::Utc::now().timestamp_millis();
        let request_id = format!("{}-{}", order.symbol, timestamp);
        let side = match order.side {
            OrderSide::Buy => "BUY",
            OrderSide::Sell => "SELL",
        };

        // Same `(order_type, time_in_force)` → Binance `(type, timeInForce)`
        // resolution as the REST path; see place_order for the rationale.
        let is_post_only = matches!(order.order_type, OrderType::Limit)
            && matches!(order.time_in_force, Some(TimeInForce::PostOnly));
        let binance_type = if is_post_only {
            "LIMIT_MAKER"
        } else {
            match order.order_type {
                OrderType::Market => "MARKET",
                OrderType::Limit => "LIMIT",
                _ => return Err("Unsupported order type for spot trading".into()),
            }
        };

        let mut params = vec![
            ("apiKey".to_string(), self.api_key.clone()),
            ("newOrderRespType".to_string(), "ACK".to_string()),
            (
                "price".to_string(),
                fmt_decimal_wire(order.price.unwrap_or(Decimal::ZERO)),
            ),
            ("quantity".to_string(), fmt_decimal_wire(order.quantity)),
            ("recvWindow".to_string(), "1000".to_string()),
            ("side".to_string(), side.to_string()),
            ("symbol".to_string(), order.symbol.clone()),
            ("timestamp".to_string(), timestamp.to_string()),
            ("type".to_string(), binance_type.to_string()),
        ];
        if matches!(order.order_type, OrderType::Limit) && !is_post_only {
            let tif = match order.time_in_force.clone().unwrap_or(TimeInForce::GTC) {
                TimeInForce::GTC => "GTC",
                TimeInForce::IOC => "IOC",
                TimeInForce::FOK => "FOK",
                TimeInForce::PostOnly => unreachable!("handled by LIMIT_MAKER branch above"),
            };
            params.push(("timeInForce".to_string(), tif.to_string()));
        }
        params.sort_by(|left, right| left.0.cmp(&right.0));

        // Sign over the canonical query string, then build the JSON params
        // map directly — the previous version round-tripped through a query
        // string and re-parsed it, which is wasted work on the order path.
        let query_string = params
            .iter()
            .map(|(key, value)| format!("{}={}", key, value))
            .collect::<Vec<_>>()
            .join("&");
        let signature = self.generate_signature(&query_string);

        let mut payload_params = serde_json::Map::with_capacity(params.len() + 1);
        for (key, value) in params {
            payload_params.insert(key, Value::String(value));
        }
        payload_params.insert("signature".to_string(), Value::String(signature));

        let payload = json!({
            "id": request_id,
            "method": "order.place",
            "params": payload_params,
        });

        let mut guard = self.order_ws.lock().await;
        if guard.is_none() {
            let (stream, _) = connect_async(&self.ws_api_url).await?;
            *guard = Some(stream);
        }

        let ws = guard.as_mut().ok_or("missing Binance order websocket")?;
        if let Err(error) = ws.send(Message::Text(payload.to_string().into())).await {
            *guard = None;
            return Err(error.into());
        }

        while let Some(message) = ws.next().await {
            let text = match message {
                Ok(Message::Text(text)) => text,
                Ok(Message::Ping(payload)) => {
                    ws.send(Message::Pong(payload)).await?;
                    continue;
                }
                Ok(Message::Close(_)) => {
                    *guard = None;
                    return Err("Binance order websocket closed".into());
                }
                Ok(_) => continue,
                Err(error) => {
                    *guard = None;
                    return Err(error.into());
                }
            };

            let response: Value = serde_json::from_str(&text)?;
            if response["id"].as_str() != Some(&request_id) {
                continue;
            }

            let status = response["status"].as_i64().unwrap_or_default();
            if status != 200 {
                return Err(format!("Binance WebSocket order failed: {}", response).into());
            }

            let result = &response["result"];
            // Same orderId-validation guard as the REST path. The WS API's
            // `result.orderId` is a number when the order placed, missing
            // when it didn't — a bare `.to_string()` would silently yield
            // `"null"` and leak an invalid id to the executor.
            let order_id = result
                .get("orderId")
                .and_then(|value| {
                    value
                        .as_i64()
                        .map(|n| n.to_string())
                        .or_else(|| value.as_str().map(str::to_string))
                })
                .unwrap_or_default();
            if order_id.is_empty() {
                let msg = response
                    .get("error")
                    .and_then(|e| e.get("msg"))
                    .and_then(Value::as_str)
                    .unwrap_or("missing orderId");
                return Err(format!("Binance Spot WS place_order: {msg}").into());
            }
            return Ok(OrderResponse {
                id: order_id,
                symbol: order.symbol,
                side: order.side,
                quantity: order.quantity,
                filled_quantity: Decimal::ZERO,
                price: order.price.unwrap_or(Decimal::ZERO),
                status: OrderStatus::New,
                created_at: chrono::Utc::now(),
            });
        }

        *guard = None;
        Err("Binance order websocket ended".into())
    }
}

#[async_trait]
impl Exchange for BinanceSpotExchange {
    fn get_type(&self) -> ExchangeType {
        ExchangeType::BinanceSpot
    }

    async fn get_symbols(&self) -> ExchangeResult<Vec<String>> {
        let url = format!("{}/api/v3/exchangeInfo", self.base_url);
        let response: Value = self.client.get(&url).send().await?.json().await?;

        let symbols = response["symbols"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|symbol| symbol["symbol"].as_str())
            .map(|s| s.to_string())
            .collect();

        Ok(symbols)
    }

    async fn get_symbol_filters(
        &self,
        symbol: &str,
    ) -> ExchangeResult<crate::venue_filters::SymbolFilters> {
        // Querying with `?symbol=…` returns a tightly-scoped response so we
        // don't have to scan ~2000 symbol entries. Binance returns a `symbols`
        // array of length 1 either way.
        let url = format!("{}/api/v3/exchangeInfo?symbol={}", self.base_url, symbol);
        let response: Value = self.client.get(&url).send().await?.json().await?;
        let entry = response["symbols"]
            .as_array()
            .and_then(|arr| arr.first())
            .ok_or_else(|| format!("binance exchangeInfo: no entry for {symbol}"))?;
        parse_binance_filters(entry)
    }

    async fn get_market_data(&self, symbol: &str) -> ExchangeResult<MarketData> {
        let url = format!(
            "{}/api/v3/ticker/bookTicker?symbol={}",
            self.base_url, symbol
        );
        let response: Value = self.client.get(&url).send().await?.json().await?;

        // bookTicker returns bidPrice/askPrice/bidQty/askQty only — there is no
        // `price` field. We synthesize one from the midpoint so downstream code
        // (which only consumes bid_price/ask_price) keeps working, and we
        // surface a real error instead of panicking when Binance returns an
        // error envelope (rate limit, bad symbol, etc.) that lacks these keys.
        let bid_price: Decimal = response
            .get("bidPrice")
            .and_then(Value::as_str)
            .ok_or_else(|| {
                format!("binance bookTicker {symbol}: missing bidPrice ({response})")
            })?
            .parse()?;
        let ask_price: Decimal = response
            .get("askPrice")
            .and_then(Value::as_str)
            .ok_or_else(|| {
                format!("binance bookTicker {symbol}: missing askPrice ({response})")
            })?
            .parse()?;

        Ok(MarketData {
            symbol: symbol.to_string(),
            price: (bid_price + ask_price) / Decimal::from(2u32),
            bid_price,
            ask_price,
            volume: Decimal::ZERO,
            timestamp: chrono::Utc::now(),
        })
    }

    fn supports_batch_quotes(&self) -> bool {
        true
    }

    async fn get_market_data_batch(
        &self,
        _symbols: &[String],
    ) -> ExchangeResult<HashMap<String, MarketData>> {
        // Called with no `symbol` param, bookTicker returns the *entire* book
        // for every spot symbol in one request — one REST call replaces N
        // per-symbol calls. We ignore `_symbols` and let the caller pick out
        // the ones it tracks from the returned map.
        let url = format!("{}/api/v3/ticker/bookTicker", self.base_url);
        let response: Value = self.client.get(&url).send().await?.json().await?;
        Ok(parse_book_ticker_array(&response))
    }

    async fn get_order_book(&self, symbol: &str, depth: u32) -> ExchangeResult<OrderBookData> {
        // Binance caps `limit` to discrete buckets (5/10/20/50/100/...). The
        // matching engine returns the requested top-N either way; we just
        // pass the operator's depth through and let Binance round it.
        let url = format!(
            "{}/api/v3/depth?symbol={}&limit={}",
            self.base_url, symbol, depth
        );
        let response: Value = self.client.get(&url).send().await?.json().await?;
        let bids = parse_level_pairs(&response["bids"]);
        let asks = parse_level_pairs(&response["asks"]);
        if bids.is_empty() && asks.is_empty() {
            return Err(format!("binance depth {symbol}: empty/invalid book ({response})").into());
        }
        Ok(OrderBookData {
            symbol: symbol.to_string(),
            bids,
            asks,
        })
    }

    async fn place_order(&self, order: OrderRequest) -> ExchangeResult<OrderResponse> {
        let mut params = HashMap::new();
        params.insert("symbol".to_string(), order.symbol.clone());
        params.insert(
            "side".to_string(),
            match order.side {
                OrderSide::Buy => "BUY".to_string(),
                OrderSide::Sell => "SELL".to_string(),
            },
        );
        // Binance models post-only as a separate order type (`LIMIT_MAKER`),
        // not as a `timeInForce` value, and rejects `timeInForce` on
        // post-only / market orders. We resolve `(order_type, time_in_force)`
        // into Binance's `(type, timeInForce)` pair here so callers don't
        // have to know that wire detail.
        let is_post_only = matches!(order.order_type, OrderType::Limit)
            && matches!(order.time_in_force, Some(TimeInForce::PostOnly));
        let binance_type = if is_post_only {
            "LIMIT_MAKER"
        } else {
            match order.order_type {
                OrderType::Market => "MARKET",
                OrderType::Limit => "LIMIT",
                _ => return Err("Unsupported order type for spot trading".into()),
            }
        };
        params.insert("type".to_string(), binance_type.to_string());
        if matches!(order.order_type, OrderType::Limit) && !is_post_only {
            // Binance requires `timeInForce` on plain LIMIT orders. Default
            // to GTC if the caller didn't specify, matching Binance's own
            // documented default and preserving prior behaviour for callers
            // that omitted it.
            let tif = match order.time_in_force.clone().unwrap_or(TimeInForce::GTC) {
                TimeInForce::GTC => "GTC",
                TimeInForce::IOC => "IOC",
                TimeInForce::FOK => "FOK",
                TimeInForce::PostOnly => unreachable!("handled by LIMIT_MAKER branch above"),
            };
            params.insert("timeInForce".to_string(), tif.to_string());
        }
        params.insert("quantity".to_string(), fmt_decimal_wire(order.quantity));

        if let Some(price) = order.price {
            params.insert("price".to_string(), fmt_decimal_wire(price));
        }

        let response = self
            .signed_request(reqwest::Method::POST, "order", &mut params)
            .await?;

        // `signed_request` only catches HTTP-level errors. A 200 with a
        // venue-level rejection still has a missing or non-string orderId,
        // and a bare `.to_string()` on the missing Value yields the literal
        // `"null"` — surface that as Err instead of leaking an invalid id.
        let order_id = response
            .get("orderId")
            .and_then(|value| {
                value
                    .as_i64()
                    .map(|n| n.to_string())
                    .or_else(|| value.as_str().map(str::to_string))
            })
            .unwrap_or_default();
        if order_id.is_empty() {
            let msg = response
                .get("msg")
                .and_then(Value::as_str)
                .unwrap_or("missing orderId");
            return Err(format!("Binance Spot place_order: {msg}").into());
        }

        Ok(OrderResponse {
            id: order_id,
            symbol: order.symbol,
            side: order.side,
            quantity: order.quantity,
            filled_quantity: response["executedQty"]
                .as_str()
                .unwrap_or("0")
                .parse()?,
            price: response["price"].as_str().unwrap_or("0").parse()?,
            // Binance returns the real `status` synchronously for MARKET / IOC
            // orders. Hardcoding `New` here forced the executor to keep polling
            // a completed order and could mask same-tick fills as still-pending.
            status: parse_binance_order_status(response["status"].as_str().unwrap_or("")),
            created_at: chrono::Utc::now(),
        })
    }

    async fn place_order_fast(&self, order: OrderRequest) -> ExchangeResult<OrderResponse> {
        // The WS order channel is faster but only useful for limit orders
        // that have a price; market orders fall through to REST. Both IOC
        // (taker arb leg) and PostOnly (future maker leg) benefit from the
        // lower latency, so we don't gate on a specific TIF here.
        let is_fast_limit = matches!(order.order_type, OrderType::Limit)
            && order.price.is_some();

        if is_fast_limit {
            // Bound the WebSocket attempt so a stalled connection can't sink
            // the whole place_order — REST is the backstop and 200 ms is
            // comfortably above p99 for a healthy ws-api session.
            if let Ok(Ok(response)) =
                timeout(WS_ORDER_PLACE_TIMEOUT, self.websocket_order_place(order.clone())).await
            {
                return Ok(response);
            }
        }

        self.place_order(order).await
    }

    async fn cancel_order(&self, symbol: &str, order_id: &str) -> ExchangeResult<()> {
        let mut params = HashMap::new();
        params.insert("symbol".to_string(), symbol.to_string());
        params.insert("orderId".to_string(), order_id.to_string());

        self.signed_request(reqwest::Method::DELETE, "order", &mut params)
            .await?;
        Ok(())
    }

    async fn get_order(&self, symbol: &str, order_id: &str) -> ExchangeResult<OrderResponse> {
        let mut params = HashMap::new();
        params.insert("symbol".to_string(), symbol.to_string());
        params.insert("orderId".to_string(), order_id.to_string());

        let response = self
            .signed_request(reqwest::Method::GET, "order", &mut params)
            .await?;

        Ok(OrderResponse {
            id: order_id.to_string(),
            symbol: symbol.to_string(),
            side: match response["side"].as_str() {
                Some("BUY") => OrderSide::Buy,
                Some("SELL") => OrderSide::Sell,
                other => {
                    return Err(format!(
                        "binance get_order {order_id}: unexpected side {other:?}"
                    )
                    .into());
                }
            },
            quantity: response["origQty"].as_str().unwrap_or("0").parse()?,
            filled_quantity: response["executedQty"].as_str().unwrap_or("0").parse()?,
            price: response["price"].as_str().unwrap_or("0").parse()?,
            // Map Binance Spot's order status field — load-bearing for the
            // exchange_adapter polling loop that distinguishes "still
            // pending" (status=New, keep polling) from "definitive"
            // (filled / canceled / rejected / expired). Without this
            // mapping the polling loop spins for its full 200ms budget on
            // every order and then redundantly calls cancel_order.
            status: parse_binance_order_status(response["status"].as_str().unwrap_or("")),
            created_at: chrono::Utc::now(),
        })
    }

    async fn get_balances(&self) -> ExchangeResult<Vec<AccountBalance>> {
        let mut params = HashMap::new();
        let response = self
            .signed_request(reqwest::Method::GET, "account", &mut params)
            .await?;

        let balances = response["balances"]
            .as_array()
            .ok_or_else(|| format!("binance account: missing balances array ({response})"))?
            .iter()
            .filter_map(|balance| {
                let asset = balance["asset"].as_str()?.to_string();
                let free = balance["free"]
                    .as_str()
                    .and_then(|v| v.parse().ok())
                    .unwrap_or(Decimal::ZERO);
                let locked = balance["locked"]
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
        // Spot trading doesn't have positions
        Ok(vec![])
    }

    async fn set_leverage(&self, _symbol: &str, _leverage: u32) -> ExchangeResult<()> {
        Err("Leverage not supported in spot trading".into())
    }

    async fn get_klines(
        &self,
        symbol: &str,
        interval: &str,
        limit: Option<u32>,
    ) -> ExchangeResult<Vec<Kline>> {
        let limit = limit.unwrap_or(500);
        let url = format!(
            "{}/api/v3/klines?symbol={}&interval={}&limit={}",
            self.base_url, symbol, interval, limit
        );

        let response: Value = self.client.get(&url).send().await?.json().await?;

        let klines = response
            .as_array()
            .unwrap()
            .iter()
            .map(|kline| {
                let k = kline.as_array().unwrap();
                Kline {
                    open_time: k[0].as_i64().unwrap(),
                    open: k[1].as_str().unwrap().parse().unwrap(),
                    high: k[2].as_str().unwrap().parse().unwrap(),
                    low: k[3].as_str().unwrap().parse().unwrap(),
                    close: k[4].as_str().unwrap().parse().unwrap(),
                    volume: k[5].as_str().unwrap().parse().unwrap(),
                    close_time: k[6].as_i64().unwrap(),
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
        let stream_name = format!("{}@kline_{}", symbol.to_lowercase(), timeframe);
        let ws_url = format!("wss://stream.binance.com:9443/ws/{}", stream_name);

        println!(
            "🔗 Starting Binance Spot WebSocket for {} on {} (bot: {})",
            symbol, timeframe, bot_id
        );

        let symbol = symbol.to_string();
        let timeframe = timeframe.to_string();

        tokio::spawn(async move {
            loop {
                if signal_sender.receiver_count() == 0 {
                    return;
                }
                match connect_with_retry_binance(&ws_url).await {
                    Ok((ws_stream, _)) => {
                        println!("✅ Connected to Binance Spot WebSocket: {}", stream_name);
                        let (mut write, mut read) = ws_stream.split();

                        let mut last_ping = tokio::time::Instant::now();
                        let mut last_send_at =
                            tokio::time::Instant::now() - tokio::time::Duration::from_secs(1);
                        let ping_interval = tokio::time::Duration::from_secs(20);

                        loop {
                            tokio::select! {
                                msg = read.next() => {
                                    match msg {
                                        Some(Ok(Message::Text(text))) => {
                                            if let Ok(json) = serde_json::from_str::<serde_json::Value>(&text) {
                                                if let Ok(kline) = parse_binance_kline(&json) {
                                                let signal = WebSocketSignal {
                                                    bot_id,
                                                    symbol: symbol.clone(),
                                                    timeframe: timeframe.clone(),
                                                    kline,
                                                    exchange_type: ExchangeType::BinanceSpot,
                                                };

                                                if signal_sender.send(signal).is_err() {
                                                    println!("❌ Signal sender closed for bot {}", bot_id);
                                                    return;
                                                }
                                                }
                                            }
                                        }
                                        Some(Ok(Message::Ping(payload))) => {
                                            binance_wait_for_send_slot(&mut last_send_at).await;
                                            if let Err(e) = write.send(Message::Pong(payload)).await {
                                                println!("⚠️ Failed to send pong: {}", e);
                                                break;
                                            }
                                        }
                                        Some(Ok(Message::Close(_))) => {
                                            println!("🔌 WebSocket closed by server");
                                            break;
                                        }
                                        Some(Err(e)) => {
                                            println!("⚠️ WebSocket error: {}", e);
                                            break;
                                        }
                                        None => {
                                            println!("⚠️ WebSocket stream ended");
                                            break;
                                        }
                                        _ => {}
                                    }
                                }

                                _ = tokio::time::sleep_until(last_ping + ping_interval) => {
                                    binance_wait_for_send_slot(&mut last_send_at).await;
                                    if let Err(e) = send_ping(&mut write).await {
                                        println!("⚠️ Failed to send ping: {}", e);
                                        break;
                                    }
                                    last_ping = tokio::time::Instant::now();
                                }
                            }
                        }

                        println!("🔄 Reconnecting Binance Spot WebSocket...");
                    }
                    Err(e) => {
                        println!("❌ Failed to connect to Binance Spot WebSocket: {}", e);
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
        let stream_name = format!("{}@bookTicker", symbol.to_lowercase());
        let ws_url = format!("wss://stream.binance.com:9443/ws/{}", stream_name);
        let symbol = symbol.to_string();

        tokio::spawn(async move {
            loop {
                if signal_sender.receiver_count() == 0 {
                    return;
                }
                match connect_with_retry_binance(&ws_url).await {
                    Ok((ws_stream, _)) => {
                        let (mut write, mut read) = ws_stream.split();
                        let mut last_ping = tokio::time::Instant::now();
                        let mut last_send_at =
                            tokio::time::Instant::now() - tokio::time::Duration::from_secs(1);
                        let ping_interval = tokio::time::Duration::from_secs(20);

                        loop {
                            tokio::select! {
                                msg = read.next() => {
                                    match msg {
                                        Some(Ok(Message::Text(text))) => {
                                            // Borrow the four price/size strings directly out of
                                            // the message buffer instead of building a full Value
                                            // tree per tick — this is the single hottest parse in
                                            // the bot.
                                            if let Ok(parsed) = serde_json::from_str::<BookTickerMsg>(&text) {
                                                if let (Ok(bid_price), Ok(ask_price), Ok(bid_size), Ok(ask_size)) = (
                                                    parsed.b.parse(),
                                                    parsed.a.parse(),
                                                    parsed.bid_size.parse(),
                                                    parsed.ask_size.parse(),
                                                ) {
                                                    let signal = QuoteSignal {
                                                        symbol: symbol.clone(),
                                                        bid_price,
                                                        ask_price,
                                                        bid_size,
                                                        ask_size,
                                                        timestamp: chrono::Utc::now(),
                                                        exchange_type: ExchangeType::BinanceSpot,
                                                    };

                                                    if signal_sender.send(signal).is_err() {
                                                        return;
                                                    }
                                                }
                                            }
                                        }
                                        Some(Ok(Message::Ping(payload))) => {
                                            binance_wait_for_send_slot(&mut last_send_at).await;
                                            if write.send(Message::Pong(payload)).await.is_err() {
                                                break;
                                            }
                                        }
                                        Some(Ok(Message::Close(_))) | Some(Err(_)) | None => break,
                                        _ => {}
                                    }
                                }
                                _ = tokio::time::sleep_until(last_ping + ping_interval) => {
                                    binance_wait_for_send_slot(&mut last_send_at).await;
                                    if send_ping(&mut write).await.is_err() {
                                        break;
                                    }
                                    last_ping = tokio::time::Instant::now();
                                }
                            }
                        }
                    }
                    Err(_) => tokio::time::sleep(tokio::time::Duration::from_secs(2)).await,
                }
            }
        });

        Ok(())
    }

    /// Collapse the whole symbol universe onto a few combined sockets instead of
    /// one connection per symbol. Returns `true` (handled) so the orchestrator
    /// skips the per-symbol path.
    async fn start_quote_websocket_batch(
        &self,
        exchange_symbols: &[String],
        signal_sender: broadcast::Sender<QuoteSignal>,
    ) -> ExchangeResult<bool> {
        if exchange_symbols.is_empty() {
            return Ok(false);
        }
        start_binance_combined_book_ticker(
            "wss://stream.binance.com:9443",
            exchange_symbols,
            ExchangeType::BinanceSpot,
            signal_sender,
        );
        Ok(true)
    }

    async fn stop_kline_websocket(
        &self,
        bot_id: Uuid,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        println!("Stopping Binance Spot WebSocket for bot {}", bot_id);
        // In real implementation, close the WebSocket connection
        Ok(())
    }
}
