use crate::exchanges::http_client::{build_low_latency_client, fmt_decimal_wire};
use crate::exchanges::traits::*;
use crate::exchanges::websocket_manager::{
    ParsedQuote, WsKeepAlive, connect_with_retry, send_ping, start_combined_json_quotes,
};
use async_trait::async_trait;
use futures_util::{SinkExt, StreamExt};
use reqwest::Client;
use rust_decimal::Decimal;
use rust_decimal::prelude::FromPrimitive;
use serde_json::Value;
use serde_json::json;
use std::str::FromStr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::SystemTime;
use tokio::sync::broadcast;
use tokio_tungstenite::tungstenite::Message;
use uuid::Uuid;

/// Kraken Futures REST adapter. API docs:
/// https://docs.kraken.com/api/docs/futures-api/
///
/// Untested against the live venue from this checkout — auth, signing, and
/// endpoint paths follow the documented scheme but verify against the demo
/// environment (`demo-futures.kraken.com`) before going to production.
pub struct KrakenFuturesExchange {
    client: Client,
    api_key: String,
    secret_key: String,
    base_url: String,
    /// Monotonic nonce. Kraken Futures rejects orders with a nonce that
    /// isn't strictly increasing per API key, so we never call
    /// `SystemTime::now()` twice for the same nonce — instead we maintain
    /// our own monotonic counter seeded from the wall clock.
    nonce: AtomicU64,
}

/// Build a `application/x-www-form-urlencoded` body from key/value pairs.
/// All values we pass here are alphanumeric / `_` / `-` / `.` (order types,
/// venue symbols, signed decimal strings, UUIDs, etc.) so a percent-encoder
/// would be overkill — the manual `format!` is correct for our inputs and
/// drops the `serde_urlencoded` dependency.
fn form_encode<I, K, V>(pairs: I) -> String
where
    I: IntoIterator<Item = (K, V)>,
    K: std::fmt::Display,
    V: std::fmt::Display,
{
    pairs
        .into_iter()
        .map(|(k, v)| format!("{k}={v}"))
        .collect::<Vec<_>>()
        .join("&")
}

/// Kraken Futures wraps every REST response in
/// `{ "result": "success"|"error", ... }`. On rejection there's an `error`
/// or `errors` field; surface its content as an `Err` instead of silently
/// constructing an `OrderResponse` from a missing `orderId`.
fn kraken_futures_check_error(response: &Value) -> ExchangeResult<()> {
    let result = response.get("result").and_then(Value::as_str).unwrap_or("");
    if result == "success" {
        return Ok(());
    }
    let error_message = response
        .get("error")
        .and_then(Value::as_str)
        .or_else(|| {
            response.get("errors").and_then(|errs| {
                errs.as_array()
                    .and_then(|arr| arr.first())
                    .and_then(|first| first.get("message").and_then(Value::as_str))
            })
        })
        .unwrap_or("Kraken Futures rejected request");
    Err(format!("Kraken Futures error: {error_message}").into())
}

impl KrakenFuturesExchange {
    pub fn new(api_key: String, secret_key: String) -> Self {
        Self::with_base_url(api_key, secret_key, "https://futures.kraken.com")
    }

    pub fn new_demo(api_key: String, secret_key: String) -> Self {
        Self::with_base_url(api_key, secret_key, "https://demo-futures.kraken.com")
    }

    fn with_base_url(api_key: String, secret_key: String, base_url: &str) -> Self {
        let seed = SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)
            .map(|d| d.as_millis() as u64)
            .unwrap_or(0);
        Self {
            client: build_low_latency_client(),
            api_key,
            secret_key,
            base_url: base_url.to_string(),
            nonce: AtomicU64::new(seed),
        }
    }

    fn next_nonce(&self) -> String {
        // Strict monotonic increase per API key — never reuse, never go
        // backwards. `fetch_add` on AtomicU64 guarantees ordering across
        // concurrent exchange callers within the same process.
        self.nonce.fetch_add(1, Ordering::SeqCst).to_string()
    }

    /// Kraken Futures signature scheme (per docs):
    ///   sign = base64( HMAC_SHA512( base64_decode(secret),
    ///                                SHA256(postData + nonce + endpoint_path) ) )
    ///
    /// `endpoint_path` is the path *after* `/derivatives` — e.g.
    /// `/api/v3/sendorder`. `postData` is the form-encoded body for POSTs or
    /// the query string for GETs (empty when neither).
    fn sign(&self, endpoint_path: &str, nonce: &str, post_data: &str) -> ExchangeResult<String> {
        use base64::{Engine as _, engine::general_purpose};
        use hmac::{Hmac, Mac};
        use sha2::{Digest, Sha256, Sha512};

        let message = format!("{post_data}{nonce}{endpoint_path}");
        let hashed = Sha256::digest(message.as_bytes());

        let secret_bytes = general_purpose::STANDARD
            .decode(self.secret_key.as_bytes())
            .map_err(|err| format!("invalid Kraken Futures secret (not valid base64): {err}"))?;
        type HmacSha512 = Hmac<Sha512>;
        let mut mac = HmacSha512::new_from_slice(&secret_bytes)
            .map_err(|err| format!("Kraken Futures HMAC init failed: {err}"))?;
        mac.update(&hashed);
        Ok(general_purpose::STANDARD.encode(mac.finalize().into_bytes()))
    }

    async fn signed_get(&self, endpoint_path: &str) -> ExchangeResult<Value> {
        self.signed_request(reqwest::Method::GET, endpoint_path, "")
            .await
    }

    async fn signed_post(&self, endpoint_path: &str, body: &str) -> ExchangeResult<Value> {
        self.signed_request(reqwest::Method::POST, endpoint_path, body)
            .await
    }

    async fn signed_request(
        &self,
        method: reqwest::Method,
        endpoint_path: &str,
        body: &str,
    ) -> ExchangeResult<Value> {
        let nonce = self.next_nonce();
        let signature = self.sign(endpoint_path, &nonce, body)?;
        let url = format!("{}/derivatives{}", self.base_url, endpoint_path);

        let request = self
            .client
            .request(method.clone(), &url)
            .header("APIKey", &self.api_key)
            .header("Nonce", &nonce)
            .header("Authent", signature);

        let response = match method {
            reqwest::Method::POST => {
                request
                    .header("Content-Type", "application/x-www-form-urlencoded")
                    .body(body.to_string())
                    .send()
                    .await?
            }
            _ => request.send().await?,
        };

        let status = response.status();
        let text = response.text().await?;
        let json: Value = serde_json::from_str(&text).map_err(|_| {
            format!(
                "Kraken Futures {endpoint_path}: non-JSON response (status {status}): {}",
                text.chars().take(200).collect::<String>()
            )
        })?;
        if !status.is_success() {
            return Err(format!("Kraken Futures HTTP {status} on {endpoint_path}: {text}").into());
        }
        Ok(json)
    }
}

#[async_trait]
impl Exchange for KrakenFuturesExchange {
    fn get_type(&self) -> ExchangeType {
        ExchangeType::KrakenFutures
    }

    async fn get_symbols(&self) -> ExchangeResult<Vec<String>> {
        let response = self.signed_get("/api/v3/instruments").await?;
        kraken_futures_check_error(&response)?;
        let instruments = response
            .get("instruments")
            .and_then(Value::as_array)
            .ok_or("Kraken Futures: missing instruments array")?;
        Ok(instruments
            .iter()
            .filter_map(|inst| inst.get("symbol").and_then(Value::as_str))
            .map(String::from)
            .collect())
    }

    async fn get_market_data(&self, symbol: &str) -> ExchangeResult<MarketData> {
        // /tickers returns *all* tickers; finding the one we want here is
        // O(N) but the response is small and this isn't on the hot path
        // (exchange_adapter polls quotes from its own loop).
        let response = self.signed_get("/api/v3/tickers").await?;
        kraken_futures_check_error(&response)?;
        let tickers = response
            .get("tickers")
            .and_then(Value::as_array)
            .ok_or("Kraken Futures: missing tickers array")?;
        let ticker = tickers
            .iter()
            .find(|t| t.get("symbol").and_then(Value::as_str) == Some(symbol))
            .ok_or_else(|| format!("Kraken Futures: ticker for {symbol} not found"))?;
        let to_dec = |key: &str| -> Decimal {
            ticker
                .get(key)
                .and_then(|v| {
                    v.as_f64()
                        .or_else(|| v.as_str().and_then(|s| s.parse::<f64>().ok()))
                })
                .and_then(Decimal::from_f64_retain)
                .unwrap_or_default()
        };
        Ok(MarketData {
            symbol: symbol.to_string(),
            price: to_dec("last"),
            bid_price: to_dec("bid"),
            ask_price: to_dec("ask"),
            volume: to_dec("vol24h"),
            timestamp: chrono::Utc::now(),
        })
    }

    async fn get_funding_rate(&self, symbol: &str) -> ExchangeResult<FundingInfo> {
        let response = self.signed_get("/api/v3/tickers").await?;
        kraken_futures_check_error(&response)?;
        let tickers = response
            .get("tickers")
            .and_then(Value::as_array)
            .ok_or("Kraken Futures: missing tickers array")?;
        let ticker = tickers
            .iter()
            .find(|t| t.get("symbol").and_then(Value::as_str) == Some(symbol))
            .ok_or_else(|| format!("Kraken Futures: ticker for {symbol} not found"))?;
        let to_dec = |key: &str| -> Option<Decimal> {
            ticker
                .get(key)
                .and_then(|v| {
                    v.as_f64()
                        .or_else(|| v.as_str().and_then(|s| s.parse::<f64>().ok()))
                })
                .and_then(Decimal::from_f64_retain)
        };

        let mark_price = to_dec("markPrice").unwrap_or_default();
        let index_price = to_dec("indexPrice").unwrap_or(mark_price);
        // Kraken exposes `relativeFundingRate` (a fraction) on most perps;
        // when absent, normalize the absolute `fundingRate` by the index.
        // NOTE: Kraken's funding accrues hourly. This normalization is
        // best-effort for the data layer — VERIFY against Kraken's funding
        // docs before sizing a live carry position on this rate.
        let rate = to_dec("relativeFundingRate").unwrap_or_else(|| {
            let absolute = to_dec("fundingRate").unwrap_or_default();
            if index_price > Decimal::ZERO {
                absolute / index_price
            } else {
                Decimal::ZERO
            }
        });

        Ok(FundingInfo {
            symbol: symbol.to_string(),
            rate,
            interval_hours: 1,
            mark_price,
            index_price,
            next_funding_time_ms: 0,
        })
    }

    async fn place_order(&self, order: OrderRequest) -> ExchangeResult<OrderResponse> {
        // Kraken Futures folds TIF semantics into `orderType` — there's no
        // separate timeInForce field. Mirrors OKX's model.
        let order_type = match order.order_type {
            OrderType::Market => "mkt",
            _ => match order.time_in_force {
                Some(TimeInForce::IOC) => "ioc",
                Some(TimeInForce::PostOnly) => "post",
                // Kraken Futures doesn't have a native FOK; the closest
                // approximation is IOC, which is what most desks substitute.
                // Surface as IOC rather than silently downgrading to GTC.
                Some(TimeInForce::FOK) => "ioc",
                Some(TimeInForce::GTC) | None => "lmt",
            },
        };

        let mut params: Vec<(&str, String)> = vec![
            ("orderType", order_type.to_string()),
            ("symbol", order.symbol.clone()),
            (
                "side",
                match order.side {
                    OrderSide::Buy => "buy",
                    OrderSide::Sell => "sell",
                }
                .to_string(),
            ),
            ("size", fmt_decimal_wire(order.quantity)),
        ];
        if let Some(price) = order.price {
            params.push(("limitPrice", fmt_decimal_wire(price)));
        }
        if let Some(stop_price) = order.stop_price {
            params.push(("stopPrice", fmt_decimal_wire(stop_price)));
        }

        let body = form_encode(params.iter().map(|(k, v)| (*k, v.as_str())));
        let response = self.signed_post("/api/v3/sendorder", &body).await?;
        kraken_futures_check_error(&response)?;

        // The `/sendorder` response shape is `sendStatus: { order_id, status, ... }`.
        // Top-level `kraken_futures_check_error` catches transport-level
        // rejection; this block guards against per-order rejection (status
        // can be "rejected", "fullyExecuted", "placed", etc.) and the
        // missing-order_id case that previously produced phantom "zero-fill"
        // errors at the next layer up.
        let send_status = response
            .get("sendStatus")
            .ok_or("Kraken Futures: missing sendStatus")?;
        if let Some(status) = send_status.get("status").and_then(Value::as_str) {
            if status == "rejected" || status.contains("Rejected") {
                let reason = send_status
                    .get("reason")
                    .and_then(Value::as_str)
                    .unwrap_or("(no reason given)");
                return Err(format!("Kraken Futures order rejected: {reason}").into());
            }
        }
        let order_id = send_status
            .get("order_id")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string();
        if order_id.is_empty() {
            return Err(
                format!("Kraken Futures place_order: missing order_id ({send_status})").into(),
            );
        }

        Ok(OrderResponse {
            id: order_id,
            symbol: order.symbol,
            side: order.side,
            quantity: order.quantity,
            // Kraken Futures fills are reported asynchronously via the
            // fills feed; the synchronous ack just confirms placement.
            // exchange_adapter's zero-fill guard will get_order to confirm.
            filled_quantity: Decimal::ZERO,
            price: order.price.unwrap_or(Decimal::ZERO),
            status: OrderStatus::New,
            created_at: chrono::Utc::now(),
        })
    }

    async fn cancel_order(&self, _symbol: &str, order_id: &str) -> ExchangeResult<()> {
        let body = form_encode([("order_id", order_id)]);
        let response = self.signed_post("/api/v3/cancelorder", &body).await?;
        kraken_futures_check_error(&response)?;
        Ok(())
    }

    async fn get_order(&self, _symbol: &str, order_id: &str) -> ExchangeResult<OrderResponse> {
        let body = form_encode([("orderIds", order_id)]);
        let response = self.signed_post("/api/v3/orderstatus", &body).await?;
        kraken_futures_check_error(&response)?;
        let order_status = response
            .get("orders")
            .and_then(Value::as_array)
            .and_then(|arr| arr.first())
            .ok_or("Kraken Futures: order not found")?;
        let symbol_str = order_status
            .get("symbol")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string();
        let side = match order_status.get("side").and_then(Value::as_str) {
            Some("sell") => OrderSide::Sell,
            _ => OrderSide::Buy,
        };
        let to_dec = |key: &str| -> Decimal {
            order_status
                .get(key)
                .and_then(|v| v.as_str())
                .and_then(|s| Decimal::from_str(s).ok())
                .unwrap_or_default()
        };
        let status_str = order_status
            .get("status")
            .and_then(Value::as_str)
            .unwrap_or("");
        let status = match status_str {
            "fullyExecuted" | "filled" => OrderStatus::Filled,
            "partiallyFilled" => OrderStatus::PartiallyFilled,
            "cancelled" | "canceled" => OrderStatus::Canceled,
            "rejected" => OrderStatus::Rejected,
            _ => OrderStatus::New,
        };
        Ok(OrderResponse {
            id: order_id.to_string(),
            symbol: symbol_str,
            side,
            quantity: to_dec("size"),
            filled_quantity: to_dec("filledSize"),
            price: to_dec("limitPrice").max(to_dec("price")),
            status,
            created_at: chrono::Utc::now(),
        })
    }

    async fn get_balances(&self) -> ExchangeResult<Vec<AccountBalance>> {
        let response = self.signed_get("/api/v3/accounts").await?;
        kraken_futures_check_error(&response)?;
        // Kraken Futures returns a map under `accounts` keyed by currency
        // (e.g. "cash_xbt": { "balances": {...} }). Walk every flex/cash
        // account and aggregate the per-asset balance so the arb bot sees
        // one row per currency it can actually trade with.
        let accounts = response
            .get("accounts")
            .and_then(Value::as_object)
            .ok_or("Kraken Futures: missing accounts object")?;
        let mut totals: std::collections::HashMap<String, Decimal> =
            std::collections::HashMap::new();
        for account in accounts.values() {
            if let Some(balances) = account.get("balances").and_then(Value::as_object) {
                for (asset, value) in balances {
                    let amount = value
                        .as_f64()
                        .and_then(Decimal::from_f64_retain)
                        .or_else(|| value.as_str().and_then(|s| Decimal::from_str(s).ok()))
                        .unwrap_or_default();
                    if amount > Decimal::ZERO {
                        *totals.entry(asset.to_uppercase()).or_insert(Decimal::ZERO) += amount;
                    }
                }
            }
        }
        Ok(totals
            .into_iter()
            .map(|(asset, free)| AccountBalance {
                asset,
                free,
                locked: Decimal::ZERO,
            })
            .collect())
    }

    async fn get_positions(&self) -> ExchangeResult<Vec<Position>> {
        let response = self.signed_get("/api/v3/openpositions").await?;
        kraken_futures_check_error(&response)?;
        let positions = response
            .get("openPositions")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();
        Ok(positions
            .into_iter()
            .filter_map(|pos| {
                let symbol = pos.get("symbol").and_then(Value::as_str)?.to_string();
                let size_f = pos.get("size").and_then(|v| v.as_f64())?;
                let side = if pos.get("side").and_then(Value::as_str) == Some("short") {
                    OrderSide::Sell
                } else {
                    OrderSide::Buy
                };
                let entry = pos
                    .get("price")
                    .and_then(|v| v.as_f64())
                    .and_then(Decimal::from_f64_retain)
                    .unwrap_or_default();
                Some(Position {
                    symbol,
                    side,
                    size: Decimal::from_f64_retain(size_f.abs()).unwrap_or_default(),
                    entry_price: entry,
                    mark_price: entry,
                    unrealized_pnl: Decimal::ZERO,
                    leverage: None,
                })
            })
            .collect())
    }

    async fn set_leverage(&self, symbol: &str, leverage: u32) -> ExchangeResult<()> {
        let body = form_encode([
            ("symbol", symbol.to_string()),
            ("maxLeverage", leverage.to_string()),
        ]);
        let response = self
            .signed_post("/api/v3/leveragepreferences", &body)
            .await?;
        kraken_futures_check_error(&response)?;
        Ok(())
    }

    async fn get_klines(
        &self,
        _symbol: &str,
        _interval: &str,
        _limit: Option<u32>,
    ) -> ExchangeResult<Vec<Kline>> {
        // The historical OHLC endpoint is on a different host
        // (futures.kraken.com/api/charts/v1) with no auth — not wired up
        // here because the arb engine doesn't depend on historical bars.
        Err("Kraken Futures klines not implemented".into())
    }

    async fn start_kline_websocket(
        &self,
        _symbol: &str,
        _timeframe: &str,
        _bot_id: Uuid,
        _signal_sender: broadcast::Sender<WebSocketSignal>,
    ) -> ExchangeResult<()> {
        Err("Kraken Futures kline websocket not implemented".into())
    }

    async fn start_quote_websocket(
        &self,
        symbol: &str,
        signal_sender: broadcast::Sender<QuoteSignal>,
    ) -> ExchangeResult<()> {
        // Kraken Futures keys everything by product id (e.g. "PI_XBTUSD").
        // The canonical symbol the arb engine hands us already *is* the
        // venue product id here — `get_symbols`/`get_market_data` use it
        // verbatim — so we subscribe with it and echo it back unchanged in
        // the QuoteSignal so downstream code keys quotes consistently.
        let ws_url = "wss://futures.kraken.com/ws/v1";
        let product_id = symbol.to_string();
        let symbol = symbol.to_string();
        let subscribe = json!({
            "event": "subscribe",
            "feed": "ticker",
            "product_ids": [product_id.clone()],
        })
        .to_string();

        tokio::spawn(async move {
            loop {
                if signal_sender.receiver_count() == 0 {
                    return;
                }
                match connect_with_retry(ws_url).await {
                    Ok((ws_stream, _)) => {
                        let (mut write, mut read) = ws_stream.split();

                        // Send the subscribe frame once per (re)connection.
                        if write
                            .send(Message::Text(subscribe.clone().into()))
                            .await
                            .is_err()
                        {
                            tokio::time::sleep(tokio::time::Duration::from_secs(2)).await;
                            continue;
                        }

                        let mut last_ping = tokio::time::Instant::now();
                        let ping_interval = tokio::time::Duration::from_secs(20);

                        loop {
                            if signal_sender.receiver_count() == 0 {
                                return;
                            }
                            tokio::select! {
                                msg = read.next() => {
                                    match msg {
                                        Some(Ok(Message::Text(text))) => {
                                            let json: Value = match serde_json::from_str(&text) {
                                                Ok(value) => value,
                                                Err(_) => continue,
                                            };
                                            // Ignore subscription acks / heartbeats / the
                                            // info banner, and any feed we didn't ask for
                                            // (e.g. an unsolicited "ticker_lite").
                                            if json.get("feed").and_then(Value::as_str)
                                                != Some("ticker")
                                            {
                                                continue;
                                            }
                                            if json.get("product_id").and_then(Value::as_str)
                                                != Some(product_id.as_str())
                                            {
                                                continue;
                                            }
                                            // Kraken Futures sends these as JSON numbers,
                                            // not strings — pull as_f64 then convert to
                                            // Decimal the same way get_market_data does.
                                            let to_dec = |key: &str| -> Option<Decimal> {
                                                json.get(key)
                                                    .and_then(Value::as_f64)
                                                    .and_then(Decimal::from_f64_retain)
                                            };
                                            if let (
                                                Some(bid_price),
                                                Some(ask_price),
                                                Some(bid_size),
                                                Some(ask_size),
                                            ) = (
                                                to_dec("bid"),
                                                to_dec("ask"),
                                                to_dec("bid_size"),
                                                to_dec("ask_size"),
                                            ) {
                                                let signal = QuoteSignal {
                                                    symbol: symbol.clone(),
                                                    bid_price,
                                                    ask_price,
                                                    bid_size,
                                                    ask_size,
                                                    timestamp: chrono::Utc::now(),
                                                    exchange_type: ExchangeType::KrakenFutures,
                                                };
                                                if signal_sender.send(signal).is_err() {
                                                    return;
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
                                _ = tokio::time::sleep_until(last_ping + ping_interval) => {
                                    if send_ping(&mut write).await.is_err() {
                                        break;
                                    }
                                    last_ping = tokio::time::Instant::now();
                                }
                            }
                        }
                    }
                    Err(_) => {
                        tokio::time::sleep(tokio::time::Duration::from_secs(2)).await;
                    }
                }
            }
        });

        Ok(())
    }

    /// Collapse the whole symbol universe onto ONE combined socket instead of
    /// one connection per symbol. Returns `true` (handled) so the orchestrator
    /// skips the per-symbol path. Kraken Futures keys everything by product id
    /// (e.g. "PI_XBTUSD"); the symbols handed to us already *are* the venue
    /// product ids and every ticker frame echoes `product_id`, so we route by
    /// it directly with no translation table.
    async fn start_quote_websocket_batch(
        &self,
        exchange_symbols: &[String],
        signal_sender: broadcast::Sender<QuoteSignal>,
    ) -> ExchangeResult<bool> {
        if exchange_symbols.is_empty() {
            return Ok(false);
        }
        let ws_url = "wss://futures.kraken.com/ws/v1".to_string();
        // One subscribe carrying the whole universe.
        let subscribe = json!({
            "event": "subscribe",
            "feed": "ticker",
            "product_ids": exchange_symbols,
        })
        .to_string();

        let parse = std::sync::Arc::new(|text: &str| -> Vec<ParsedQuote> {
            let json: Value = match serde_json::from_str(text) {
                Ok(value) => value,
                Err(_) => return Vec::new(),
            };
            // Ignore subscription acks / heartbeats / the info banner and any
            // feed we didn't ask for (e.g. an unsolicited "ticker_lite").
            if json.get("feed").and_then(Value::as_str) != Some("ticker") {
                return Vec::new();
            }
            // Snapshot/info frames without a product_id are skipped.
            let symbol = match json.get("product_id").and_then(Value::as_str) {
                Some(p) => p.to_string(),
                None => return Vec::new(),
            };
            // Kraken Futures sends these as JSON numbers, not strings.
            let to_dec = |key: &str| -> Option<Decimal> {
                json.get(key)
                    .and_then(Value::as_f64)
                    .and_then(Decimal::from_f64_retain)
            };
            // Require a usable book top; sizes default to ZERO when absent.
            let (bid_price, ask_price) = match (to_dec("bid"), to_dec("ask")) {
                (Some(bid), Some(ask)) => (bid, ask),
                _ => return Vec::new(),
            };
            vec![ParsedQuote {
                symbol,
                bid_price,
                ask_price,
                bid_size: to_dec("bid_size").unwrap_or(Decimal::ZERO),
                ask_size: to_dec("ask_size").unwrap_or(Decimal::ZERO),
            }]
        });

        start_combined_json_quotes(
            ws_url,
            vec![subscribe],
            WsKeepAlive::Frame,
            std::time::Duration::from_secs(20),
            parse,
            signal_sender,
            ExchangeType::KrakenFutures,
        );
        Ok(true)
    }

    async fn stop_kline_websocket(&self, _bot_id: Uuid) -> ExchangeResult<()> {
        Ok(())
    }
}
