use crate::exchanges::http_client::{
    build_low_latency_client, fmt_decimal_wire, parse_level_pairs,
};
use crate::exchanges::traits::*;
use crate::exchanges::websocket_manager::{
    ParsedQuote, WsKeepAlive, connect_with_retry, start_combined_json_quotes,
};
use async_trait::async_trait;
use futures_util::{SinkExt, StreamExt};
use reqwest::Client;
use rust_decimal::Decimal;
use serde_json::{Value, json};
use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;
use tokio::net::TcpStream;
use tokio::sync::{Mutex, broadcast};
use tokio::time::timeout;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream, connect_async};
use uuid::Uuid;

/// Cap on the WS order attempt before falling back to REST. Same rationale
/// as the Binance Spot adapter: WS is faster on the happy path, REST is the
/// backstop, ~200 ms is comfortably above p99 for a healthy session.
const WS_ORDER_PLACE_TIMEOUT: Duration = Duration::from_millis(200);

type OkxWsStream = WebSocketStream<MaybeTlsStream<TcpStream>>;

/// State machine for the persistent private WS used by `place_order_fast`.
/// `logged_in` is set once after the auth round-trip succeeds; if any step
/// fails we drop the whole `OkxWsState` so the next call rebuilds it. Single
/// mutex, single in-flight request — same pattern as the Binance Spot WS.
struct OkxWsState {
    socket: OkxWsStream,
    logged_in: bool,
}

pub struct OkxExchange {
    client: Client,
    api_key: String,
    secret_key: String,
    passphrase: String,
    base_url: String,
    /// Demo trading mode. OKX has no separate testnet host — REST calls use
    /// the same base URL with an `x-simulated-trading: 1` header, and the
    /// public/business WebSockets use the `wspap.okx.com` host.
    is_demo: bool,
    order_ws: Arc<Mutex<Option<OkxWsState>>>,
}

impl OkxExchange {
    pub fn new(api_key: String, secret_key: String, passphrase: String) -> Self {
        Self {
            client: build_low_latency_client(),
            api_key,
            secret_key,
            passphrase,
            // Adopt the latency optimizer's fastest measured mirror (e.g. the
            // AWS endpoint) when CEX auto-adoption is enabled; else canonical.
            base_url: crate::latency::resolve_cex_base_url("okx", "https://www.okx.com"),
            is_demo: false,
            order_ws: Arc::new(Mutex::new(None)),
        }
    }

    pub fn new_demo(api_key: String, secret_key: String, passphrase: String) -> Self {
        Self {
            client: build_low_latency_client(),
            api_key,
            secret_key,
            passphrase,
            base_url: "https://www.okx.com".to_string(),
            is_demo: true,
            order_ws: Arc::new(Mutex::new(None)),
        }
    }

    fn ws_public_url(&self) -> &'static str {
        if self.is_demo {
            "wss://wspap.okx.com:8443/ws/v5/public"
        } else {
            "wss://ws.okx.com:8443/ws/v5/public"
        }
    }

    fn ws_business_url(&self) -> &'static str {
        if self.is_demo {
            "wss://wspap.okx.com:8443/ws/v5/business"
        } else {
            "wss://ws.okx.com:8443/ws/v5/business"
        }
    }

    fn ws_private_url(&self) -> &'static str {
        if self.is_demo {
            "wss://wspap.okx.com:8443/ws/v5/private"
        } else {
            "wss://ws.okx.com:8443/ws/v5/private"
        }
    }

    /// OKX WS login uses the canonical `/users/self/verify` GET signature
    /// (timestamp is UNIX seconds as a string, not the ISO format used by
    /// REST). Returns the JSON payload to send on the private channel.
    fn ws_login_payload(&self) -> Value {
        let timestamp = chrono::Utc::now().timestamp().to_string();
        let sign = self.sign(&timestamp, "GET", "/users/self/verify", "");
        json!({
            "op": "login",
            "args": [{
                "apiKey": self.api_key,
                "passphrase": self.passphrase,
                "timestamp": timestamp,
                "sign": sign,
            }]
        })
    }

    /// Resolve `(order_type, time_in_force)` into OKX's `ordType` string.
    /// Mirrors the REST mapping in `place_order` so WS and REST behave
    /// identically.
    fn ws_ord_type(order_type: &OrderType, tif: &Option<TimeInForce>) -> &'static str {
        match order_type {
            OrderType::Market => "market",
            _ => match tif {
                Some(TimeInForce::IOC) => "ioc",
                Some(TimeInForce::FOK) => "fok",
                Some(TimeInForce::PostOnly) => "post_only",
                Some(TimeInForce::GTC) | None => "limit",
            },
        }
    }

    /// Place a single order over the persistent private WS. Establishes the
    /// connection and logs in on first use; on any error the entire WS
    /// state is dropped so the caller's REST fallback can take over and the
    /// next attempt rebuilds the connection from scratch.
    async fn websocket_order_place(&self, order: OrderRequest) -> ExchangeResult<OrderResponse> {
        let mut guard = self.order_ws.lock().await;

        // Connect + log in if we don't have a usable session yet. Failures
        // here propagate to the caller, who falls back to REST.
        if guard.is_none() {
            let (socket, _response) = connect_async(self.ws_private_url()).await?;
            *guard = Some(OkxWsState {
                socket,
                logged_in: false,
            });
        }
        let state = guard.as_mut().ok_or("missing OKX private websocket")?;

        if !state.logged_in {
            let login = self.ws_login_payload().to_string();
            if let Err(error) = state.socket.send(Message::Text(login.into())).await {
                *guard = None;
                return Err(error.into());
            }
            // Wait for `event: "login"` with `code: "0"`. Other events
            // (subscribe acks, pings, etc.) shouldn't arrive on a freshly
            // authenticated channel, but tolerate them by skipping.
            loop {
                match state.socket.next().await {
                    Some(Ok(Message::Text(text))) => {
                        let value: Value = serde_json::from_str(&text)?;
                        if value["event"] == "login" {
                            if value["code"] == "0" {
                                state.logged_in = true;
                                break;
                            } else {
                                let msg = value["msg"].as_str().unwrap_or("login rejected");
                                let err: ExchangeResult<OrderResponse> =
                                    Err(format!("OKX WS login failed: {msg}").into());
                                *guard = None;
                                return err;
                            }
                        }
                        // Pings/keepalives are sent server-side as Ping
                        // frames; text messages other than the login ack
                        // are unexpected — log via continue and keep reading.
                    }
                    Some(Ok(Message::Ping(payload))) => {
                        if state.socket.send(Message::Pong(payload)).await.is_err() {
                            *guard = None;
                            return Err("OKX WS pong send failed during login".into());
                        }
                    }
                    Some(Ok(_)) => continue,
                    Some(Err(error)) => {
                        *guard = None;
                        return Err(error.into());
                    }
                    None => {
                        *guard = None;
                        return Err("OKX WS closed during login".into());
                    }
                }
            }
        }

        // Send the order op. `id` is echoed back in the response so we can
        // confidently match the next read with this request even if other
        // server-pushed messages arrive in between.
        let req_id = Uuid::new_v4().to_string();
        let ord_type = Self::ws_ord_type(&order.order_type, &order.time_in_force);
        let payload = json!({
            "id": req_id,
            "op": "order",
            "args": [{
                "instId": order.symbol,
                "tdMode": "cash",
                "side": match order.side { OrderSide::Buy => "buy", OrderSide::Sell => "sell" },
                "ordType": ord_type,
                "sz": fmt_decimal_wire(order.quantity),
                "px": order.price.map(fmt_decimal_wire),
            }]
        });

        if let Err(error) = state
            .socket
            .send(Message::Text(payload.to_string().into()))
            .await
        {
            *guard = None;
            return Err(error.into());
        }

        // Read until we see the response keyed by our req_id. Skip ping
        // frames and unrelated server pushes (subscribe acks, etc).
        loop {
            match state.socket.next().await {
                Some(Ok(Message::Text(text))) => {
                    let value: Value = serde_json::from_str(&text)?;
                    if value["id"].as_str() != Some(req_id.as_str()) {
                        continue;
                    }
                    // OKX has two codes: top-level `code` is "the WS message
                    // was processed", inner `data[0].sCode` is "the order
                    // itself succeeded". A rejected order (insufficient
                    // balance, bad tick, etc.) returns code="0", sCode!="0".
                    // The previous version only checked the top-level code
                    // and silently passed rejected orders through as empty
                    // ordId responses.
                    let top_code = value["code"].as_str().unwrap_or_default();
                    let inner_code = value["data"][0]["sCode"].as_str().unwrap_or_default();
                    let order_failed =
                        top_code != "0" || (!inner_code.is_empty() && inner_code != "0");
                    if order_failed {
                        let msg = value["data"][0]["sMsg"]
                            .as_str()
                            .or_else(|| value["msg"].as_str())
                            .unwrap_or("OKX rejected order");
                        return Err(format!(
                            "OKX WS order rejected (code={top_code}, sCode={inner_code}): {msg}"
                        )
                        .into());
                    }
                    let order_id = value["data"][0]["ordId"]
                        .as_str()
                        .unwrap_or_default()
                        .to_string();
                    if order_id.is_empty() {
                        return Err("OKX WS order ack had empty ordId (venue accepted the message but no order was created)".into());
                    }
                    return Ok(OrderResponse {
                        id: order_id,
                        symbol: order.symbol,
                        side: order.side,
                        quantity: order.quantity,
                        // OKX's WS order ack doesn't include fill state;
                        // exchange_adapter's zero-fill guard will round-trip
                        // get_order to confirm the actual fill before
                        // reporting success to the executor.
                        filled_quantity: Decimal::ZERO,
                        price: order.price.unwrap_or(Decimal::ZERO),
                        status: OrderStatus::New,
                        created_at: chrono::Utc::now(),
                    });
                }
                Some(Ok(Message::Ping(payload))) => {
                    if state.socket.send(Message::Pong(payload)).await.is_err() {
                        *guard = None;
                        return Err("OKX WS pong send failed".into());
                    }
                }
                Some(Ok(_)) => continue,
                Some(Err(error)) => {
                    *guard = None;
                    return Err(error.into());
                }
                None => {
                    *guard = None;
                    return Err("OKX WS closed during order placement".into());
                }
            }
        }
    }

    /// OKX uses suffixes (`m`, `H`, `D`) and uppercase letters that don't
    /// match what Binance/MEXC use; centralise the mapping so callers only
    /// see the canonical timeframe.
    fn map_interval(timeframe: &str) -> &'static str {
        match timeframe {
            "1m" => "1m",
            "3m" => "3m",
            "5m" => "5m",
            "15m" => "15m",
            "30m" => "30m",
            "1h" => "1H",
            "2h" => "2H",
            "4h" => "4H",
            "6h" => "6H",
            "12h" => "12H",
            "1d" => "1D",
            "1w" => "1W",
            _ => "1m",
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
            "12h" => 43_200_000,
            "1d" => 86_400_000,
            "1w" => 604_800_000,
            _ => 60_000,
        }
    }

    fn sign(&self, timestamp: &str, method: &str, request_path: &str, body: &str) -> String {
        use base64::{Engine as _, engine::general_purpose};
        use hmac::{Hmac, Mac};
        use sha2::Sha256;
        type HmacSha256 = Hmac<Sha256>;
        let payload = format!("{timestamp}{method}{request_path}{body}");
        let mut mac = HmacSha256::new_from_slice(self.secret_key.as_bytes()).unwrap();
        mac.update(payload.as_bytes());
        general_purpose::STANDARD.encode(mac.finalize().into_bytes())
    }

    async fn signed_get(&self, request_path: &str) -> ExchangeResult<Value> {
        let timestamp = chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true);
        let signature = self.sign(&timestamp, "GET", request_path, "");
        let mut request = self
            .client
            .get(format!("{}{}", self.base_url, request_path))
            .header("OK-ACCESS-KEY", &self.api_key)
            .header("OK-ACCESS-SIGN", signature)
            .header("OK-ACCESS-TIMESTAMP", timestamp)
            .header("OK-ACCESS-PASSPHRASE", &self.passphrase);
        if self.is_demo {
            request = request.header("x-simulated-trading", "1");
        }
        let response: Value = request.send().await?.json().await?;
        okx_check_code(&response)?;
        Ok(response)
    }

    async fn signed_post(&self, request_path: &str, body: &Value) -> ExchangeResult<Value> {
        let timestamp = chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true);
        let body_str = body.to_string();
        let signature = self.sign(&timestamp, "POST", request_path, &body_str);
        let mut request = self
            .client
            .post(format!("{}{}", self.base_url, request_path))
            .header("OK-ACCESS-KEY", &self.api_key)
            .header("OK-ACCESS-SIGN", signature)
            .header("OK-ACCESS-TIMESTAMP", timestamp)
            .header("OK-ACCESS-PASSPHRASE", &self.passphrase)
            .header("Content-Type", "application/json")
            .body(body_str);
        if self.is_demo {
            request = request.header("x-simulated-trading", "1");
        }
        let response: Value = request.send().await?.json().await?;
        okx_check_code(&response)?;
        Ok(response)
    }
}

fn okx_check_code(response: &Value) -> ExchangeResult<()> {
    match response["code"].as_str() {
        Some("0") => Ok(()),
        Some(code) => {
            let msg = response["msg"].as_str().unwrap_or("");
            // Some endpoints (cancel/get) put real errors inside data[0]; surface them.
            let inner = response["data"][0]["sMsg"].as_str().unwrap_or("");
            Err(format!("OKX error {code}: {msg} {inner}").trim().into())
        }
        None => Err("OKX response missing code".into()),
    }
}

fn okx_decimal(value: &Value, key: &str) -> Decimal {
    value
        .get(key)
        .and_then(Value::as_str)
        .and_then(|raw| Decimal::from_str(raw).ok())
        .unwrap_or(Decimal::ZERO)
}

fn okx_order_status(text: &str) -> OrderStatus {
    match text {
        "live" | "effective" => OrderStatus::New,
        "partially_filled" => OrderStatus::PartiallyFilled,
        "filled" => OrderStatus::Filled,
        "canceled" | "cancelled" => OrderStatus::Canceled,
        _ => OrderStatus::Rejected,
    }
}

#[async_trait]
impl Exchange for OkxExchange {
    fn get_type(&self) -> ExchangeType {
        ExchangeType::OKX
    }

    async fn get_symbols(&self) -> ExchangeResult<Vec<String>> {
        let url = format!("{}/api/v5/public/instruments?instType=SPOT", self.base_url);
        let response: Value = self.client.get(url).send().await?.json().await?;
        Ok(response["data"]
            .as_array()
            .unwrap_or(&vec![])
            .iter()
            .filter_map(|item| item["instId"].as_str().map(str::to_string))
            .collect())
    }

    async fn get_symbol_filters(
        &self,
        symbol: &str,
    ) -> ExchangeResult<crate::venue_filters::SymbolFilters> {
        // OKX returns one entry per instId when we scope the request, so
        // we don't pull the full SPOT universe just to read one row.
        // Fields of interest: `lotSz` (LOT_SIZE.stepSize), `tickSz`
        // (PRICE_FILTER.tickSize), `minSz` (LOT_SIZE.minQty). OKX
        // doesn't expose a separate min-notional filter — pairs are
        // gated by `minSz` alone, which we surface to the merge step.
        let url = format!(
            "{}/api/v5/public/instruments?instType=SPOT&instId={}",
            self.base_url, symbol
        );
        let response: Value = self.client.get(url).send().await?.json().await?;
        let entry = response["data"]
            .as_array()
            .and_then(|arr| arr.first())
            .ok_or_else(|| format!("okx instruments: no entry for {symbol}"))?;

        let parse_decimal_field = |key: &str| -> Option<Decimal> {
            entry
                .get(key)
                .and_then(Value::as_str)
                .and_then(|s| s.parse().ok())
        };

        let quantity_scale = parse_decimal_field("lotSz")
            .and_then(crate::venue_filters::step_to_scale)
            .ok_or("okx instruments: missing/invalid lotSz")?;
        let price_scale = parse_decimal_field("tickSz")
            .and_then(crate::venue_filters::step_to_scale)
            .ok_or("okx instruments: missing/invalid tickSz")?;
        let min_qty = parse_decimal_field("minSz").filter(|d| *d > Decimal::ZERO);

        Ok(crate::venue_filters::SymbolFilters {
            quantity_scale,
            price_scale,
            min_notional: None,
            min_qty,
        })
    }

    async fn get_market_data(&self, symbol: &str) -> ExchangeResult<MarketData> {
        let url = format!("{}/api/v5/market/ticker?instId={}", self.base_url, symbol);
        let response: Value = self.client.get(url).send().await?.json().await?;
        let ticker = &response["data"][0];
        Ok(MarketData {
            symbol: symbol.to_string(),
            price: ticker["last"].as_str().unwrap_or("0").parse()?,
            bid_price: ticker["bidPx"].as_str().unwrap_or("0").parse()?,
            ask_price: ticker["askPx"].as_str().unwrap_or("0").parse()?,
            volume: ticker["vol24h"].as_str().unwrap_or("0").parse()?,
            timestamp: chrono::Utc::now(),
        })
    }

    async fn get_order_book(&self, symbol: &str, depth: u32) -> ExchangeResult<OrderBookData> {
        let url = format!(
            "{}/api/v5/market/books?instId={}&sz={}",
            self.base_url, symbol, depth
        );
        let response: Value = self.client.get(url).send().await?.json().await?;
        // OKX nests the book under data[0]; each level is
        // [px, sz, liqOrders, numOrders] — parse_level_pairs reads the first
        // two and ignores the order-count tail.
        let book = &response["data"][0];
        let bids = parse_level_pairs(&book["bids"]);
        let asks = parse_level_pairs(&book["asks"]);
        if bids.is_empty() && asks.is_empty() {
            return Err(format!("okx books {symbol}: empty/invalid book ({response})").into());
        }
        Ok(OrderBookData {
            symbol: symbol.to_string(),
            bids,
            asks,
        })
    }

    async fn place_order(&self, order: OrderRequest) -> ExchangeResult<OrderResponse> {
        let timestamp = chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true);
        let request_path = "/api/v5/trade/order";
        // OKX folds time-in-force semantics into `ordType` rather than a
        // separate field — `ioc`/`fok`/`post_only` are first-class order
        // types alongside `market`/`limit`. A plain `limit` order rests on
        // the book (GTC), which is what we get when no TIF is supplied.
        let ord_type = match order.order_type {
            OrderType::Market => "market",
            _ => match order.time_in_force {
                Some(TimeInForce::IOC) => "ioc",
                Some(TimeInForce::FOK) => "fok",
                Some(TimeInForce::PostOnly) => "post_only",
                Some(TimeInForce::GTC) | None => "limit",
            },
        };
        let body = json!({
            "instId": order.symbol,
            "tdMode": "cash",
            "side": match order.side { OrderSide::Buy => "buy", OrderSide::Sell => "sell" },
            "ordType": ord_type,
            "sz": fmt_decimal_wire(order.quantity),
            "px": order.price.map(fmt_decimal_wire),
        })
        .to_string();
        let signature = self.sign(&timestamp, "POST", request_path, &body);
        let url = format!("{}{}", self.base_url, request_path);
        let mut request = self
            .client
            .post(url)
            .header("OK-ACCESS-KEY", &self.api_key)
            .header("OK-ACCESS-SIGN", signature)
            .header("OK-ACCESS-TIMESTAMP", timestamp)
            .header("OK-ACCESS-PASSPHRASE", &self.passphrase)
            .header("Content-Type", "application/json")
            .body(body);
        if self.is_demo {
            request = request.header("x-simulated-trading", "1");
        }
        let response: Value = request.send().await?.json().await?;
        // Surface the venue's per-order rejection reason instead of
        // silently returning an empty-id response that becomes a generic
        // "zero-fill" error two layers up. See the WS path for the full
        // explanation of OKX's top-level `code` vs inner `data[0].sCode`.
        let top_code = response["code"].as_str().unwrap_or_default();
        let inner_code = response["data"][0]["sCode"].as_str().unwrap_or_default();
        let order_failed = top_code != "0" || (!inner_code.is_empty() && inner_code != "0");
        if order_failed {
            let msg = response["data"][0]["sMsg"]
                .as_str()
                .or_else(|| response["msg"].as_str())
                .unwrap_or("OKX rejected order");
            return Err(format!(
                "OKX REST order rejected (code={top_code}, sCode={inner_code}): {msg}"
            )
            .into());
        }
        let order_id = response["data"][0]["ordId"]
            .as_str()
            .unwrap_or_default()
            .to_string();
        if order_id.is_empty() {
            return Err("OKX REST order ack had empty ordId (venue accepted the message but no order was created)".into());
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

    async fn place_order_fast(&self, order: OrderRequest) -> ExchangeResult<OrderResponse> {
        // Limit orders with a price benefit from the WS path (lower latency
        // than REST for both IOC and PostOnly). Market orders fall straight
        // through to REST. WS attempt is bounded by WS_ORDER_PLACE_TIMEOUT
        // so a stalled session can't sink the entire place_order.
        let is_fast_limit = matches!(order.order_type, OrderType::Limit) && order.price.is_some();
        if is_fast_limit {
            if let Ok(Ok(response)) = timeout(
                WS_ORDER_PLACE_TIMEOUT,
                self.websocket_order_place(order.clone()),
            )
            .await
            {
                return Ok(response);
            }
        }
        self.place_order(order).await
    }

    async fn cancel_order(&self, symbol: &str, order_id: &str) -> ExchangeResult<()> {
        let body = json!({
            "instId": symbol,
            "ordId": order_id,
        });
        self.signed_post("/api/v5/trade/cancel-order", &body)
            .await?;
        Ok(())
    }
    async fn get_order(&self, symbol: &str, order_id: &str) -> ExchangeResult<OrderResponse> {
        let path = format!("/api/v5/trade/order?instId={symbol}&ordId={order_id}");
        let response = self.signed_get(&path).await?;
        let item = response["data"]
            .as_array()
            .and_then(|list| list.first())
            .ok_or("OKX get_order: order not found")?;
        Ok(OrderResponse {
            id: item["ordId"].as_str().unwrap_or(order_id).to_string(),
            symbol: symbol.to_string(),
            side: match item["side"].as_str() {
                Some("sell") => OrderSide::Sell,
                _ => OrderSide::Buy,
            },
            quantity: okx_decimal(item, "sz"),
            filled_quantity: okx_decimal(item, "accFillSz"),
            price: okx_decimal(item, "avgPx").max(okx_decimal(item, "px")),
            status: okx_order_status(item["state"].as_str().unwrap_or("")),
            created_at: chrono::Utc::now(),
        })
    }
    async fn get_balances(&self) -> ExchangeResult<Vec<AccountBalance>> {
        let response = self.signed_get("/api/v5/account/balance").await?;
        let mut out = Vec::new();
        if let Some(rows) = response["data"].as_array() {
            for row in rows {
                if let Some(details) = row["details"].as_array() {
                    for detail in details {
                        let asset = detail["ccy"].as_str().unwrap_or("").to_string();
                        if asset.is_empty() {
                            continue;
                        }
                        out.push(AccountBalance {
                            asset,
                            free: okx_decimal(detail, "availBal")
                                .max(okx_decimal(detail, "availEq")),
                            locked: okx_decimal(detail, "frozenBal"),
                        });
                    }
                }
            }
        }
        Ok(out)
    }
    async fn get_positions(&self) -> ExchangeResult<Vec<Position>> {
        Ok(vec![])
    }
    async fn set_leverage(&self, _symbol: &str, _leverage: u32) -> ExchangeResult<()> {
        Err("OKX leverage not supported for spot".into())
    }
    async fn get_klines(
        &self,
        symbol: &str,
        interval: &str,
        limit: Option<u32>,
    ) -> ExchangeResult<Vec<Kline>> {
        let bar = Self::map_interval(interval);
        let limit = limit.unwrap_or(100).clamp(1, 300);
        let url = format!(
            "{}/api/v5/market/candles?instId={}&bar={}&limit={}",
            self.base_url, symbol, bar, limit
        );
        let response: Value = self.client.get(url).send().await?.json().await?;
        okx_check_code(&response)?;
        let data = response["data"]
            .as_array()
            .ok_or("OKX klines: missing data")?;
        let interval_ms = Self::interval_millis(interval);

        // OKX candle row: [ts, o, h, l, c, vol, volCcy, volCcyQuote, confirm].
        // Returned newest-first; reverse for chronological order.
        let mut klines: Vec<Kline> = data
            .iter()
            .filter_map(|row| row.as_array())
            .filter_map(|row| {
                let ts = row.get(0)?.as_str()?.parse::<i64>().ok()?;
                let open = row.get(1)?.as_str()?.parse().ok()?;
                let high = row.get(2)?.as_str()?.parse().ok()?;
                let low = row.get(3)?.as_str()?.parse().ok()?;
                let close = row.get(4)?.as_str()?.parse().ok()?;
                let volume = row.get(5)?.as_str()?.parse().ok()?;
                Some(Kline {
                    open_time: ts,
                    close_time: ts + interval_ms,
                    open,
                    high,
                    low,
                    close,
                    volume,
                })
            })
            .collect();
        klines.reverse();
        Ok(klines)
    }

    async fn start_kline_websocket(
        &self,
        symbol: &str,
        timeframe: &str,
        bot_id: Uuid,
        signal_sender: broadcast::Sender<WebSocketSignal>,
    ) -> ExchangeResult<()> {
        let ws_url = self.ws_business_url();
        let bar = Self::map_interval(timeframe);
        let channel = format!("candle{bar}");
        let symbol = symbol.to_string();
        let timeframe = timeframe.to_string();
        let interval_ms = Self::interval_millis(&timeframe);

        tokio::spawn(async move {
            loop {
                if signal_sender.receiver_count() == 0 {
                    return;
                }
                match connect_with_retry(ws_url).await {
                    Ok((stream, _)) => {
                        println!("✅ Connected to OKX kline WebSocket: {}", channel);
                        let (mut write, mut read) = stream.split();
                        let payload = json!({
                            "op": "subscribe",
                            "args": [{"channel": channel, "instId": symbol}],
                        });
                        if write
                            .send(Message::Text(payload.to_string().into()))
                            .await
                            .is_err()
                        {
                            continue;
                        }

                        let mut ping_timer = tokio::time::interval(Duration::from_secs(20));

                        loop {
                            tokio::select! {
                                _ = ping_timer.tick() => {
                                    // OKX accepts the literal "ping" frame and replies with "pong".
                                    if write.send(Message::Text("ping".to_string().into())).await.is_err() {
                                        break;
                                    }
                                }
                                message = read.next() => {
                                    match message {
                                        Some(Ok(Message::Text(text))) => {
                                            if text == "pong" { continue; }
                                            if let Ok(json_msg) = serde_json::from_str::<Value>(&text) {
                                                let Some(rows) = json_msg.get("data").and_then(|v| v.as_array()) else {
                                                    continue;
                                                };
                                                for row in rows.iter().filter_map(|r| r.as_array()) {
                                                    let ts = row.get(0).and_then(|v| v.as_str()).and_then(|s| s.parse::<i64>().ok());
                                                    let open = row.get(1).and_then(|v| v.as_str()).and_then(|s| s.parse().ok());
                                                    let high = row.get(2).and_then(|v| v.as_str()).and_then(|s| s.parse().ok());
                                                    let low = row.get(3).and_then(|v| v.as_str()).and_then(|s| s.parse().ok());
                                                    let close = row.get(4).and_then(|v| v.as_str()).and_then(|s| s.parse().ok());
                                                    let volume = row.get(5).and_then(|v| v.as_str()).and_then(|s| s.parse().ok());
                                                    if let (Some(ts), Some(open), Some(high), Some(low), Some(close), Some(volume)) =
                                                        (ts, open, high, low, close, volume)
                                                    {
                                                        let kline = Kline {
                                                            open_time: ts,
                                                            close_time: ts + interval_ms,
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
                                                            exchange_type: ExchangeType::OKX,
                                                        };
                                                        if signal_sender.send(signal).is_err() {
                                                            return;
                                                        }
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
                        println!("🔄 Reconnecting OKX kline WebSocket...");
                    }
                    Err(_) => tokio::time::sleep(Duration::from_secs(5)).await,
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
        let ws_url = self.ws_public_url();
        let symbol = symbol.to_string();
        tokio::spawn(async move {
            loop {
                if signal_sender.receiver_count() == 0 {
                    return;
                }
                match tokio_tungstenite::connect_async(ws_url).await {
                    Ok((stream, _)) => {
                        let (mut write, mut read) = stream.split();
                        let payload = json!({"op":"subscribe","args":[{"channel":"tickers","instId":symbol}]});
                        if write
                            .send(Message::Text(payload.to_string().into()))
                            .await
                            .is_err()
                        {
                            continue;
                        }

                        // OKX closes idle connections at 30s. Drive a 20s
                        // application-level ping so quiet symbols still keep
                        // the stream alive (mirrors the kline WS).
                        let mut ping_timer = tokio::time::interval(Duration::from_secs(20));

                        loop {
                            tokio::select! {
                                _ = ping_timer.tick() => {
                                    if write.send(Message::Text("ping".to_string().into())).await.is_err() {
                                        break;
                                    }
                                }
                                message = read.next() => {
                                    match message {
                                        Some(Ok(Message::Text(text))) => {
                                            if text == "pong" { continue; }
                                            let Ok(json_msg) = serde_json::from_str::<Value>(&text) else {
                                                continue;
                                            };
                                            let Some(data) = json_msg
                                                .get("data")
                                                .and_then(|v| v.as_array())
                                                .and_then(|v| v.first())
                                            else {
                                                continue;
                                            };
                                            let bid =
                                                data["bidPx"].as_str().and_then(|v| v.parse().ok());
                                            let ask =
                                                data["askPx"].as_str().and_then(|v| v.parse().ok());
                                            let bid_size = data["bidSz"]
                                                .as_str()
                                                .and_then(|v| v.parse().ok())
                                                .unwrap_or(Decimal::ONE);
                                            let ask_size = data["askSz"]
                                                .as_str()
                                                .and_then(|v| v.parse().ok())
                                                .unwrap_or(Decimal::ONE);
                                            if let (Some(bid_price), Some(ask_price)) = (bid, ask) {
                                                // `send` returns Err iff there
                                                // are no live receivers — i.e.
                                                // the parent dropped quote_rx
                                                // and this task should exit.
                                                // Without this check the WS
                                                // connection stays open
                                                // forever (the ping-timer
                                                // arm keeps it alive), so
                                                // every parent restart leaks
                                                // the old socket until the
                                                // FD table is exhausted.
                                                if signal_sender
                                                    .send(QuoteSignal {
                                                        symbol: symbol.clone(),
                                                        bid_price,
                                                        ask_price,
                                                        bid_size,
                                                        ask_size,
                                                        timestamp: chrono::Utc::now(),
                                                        exchange_type: ExchangeType::OKX,
                                                    })
                                                    .is_err()
                                                {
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
                            }
                        }
                    }
                    Err(_) => tokio::time::sleep(Duration::from_secs(2)).await,
                }
            }
        });
        Ok(())
    }

    /// Collapse the whole symbol universe onto ONE combined socket instead of
    /// one connection per symbol. OKX multiplexes any number of `tickers`
    /// subscriptions on a single public WS, so we subscribe to every instId in
    /// a single `subscribe` message. Returns `true` (handled) so the
    /// orchestrator skips the per-symbol path; `false` only when there is
    /// nothing to subscribe.
    async fn start_quote_websocket_batch(
        &self,
        exchange_symbols: &[String],
        signal_sender: broadcast::Sender<QuoteSignal>,
    ) -> ExchangeResult<bool> {
        if exchange_symbols.is_empty() {
            return Ok(false);
        }

        // One subscribe frame carrying the whole universe:
        // {"op":"subscribe","args":[{"channel":"tickers","instId":S}, ...]}
        let args: Vec<Value> = exchange_symbols
            .iter()
            .map(|s| json!({"channel": "tickers", "instId": s}))
            .collect();
        let subscribe_msg = json!({"op": "subscribe", "args": args}).to_string();

        let parse: Arc<dyn Fn(&str) -> Vec<ParsedQuote> + Send + Sync> = Arc::new(|text: &str| {
            // Acks/pong carry no "data" array — return empty so the driver
            // skips them.
            if text == "pong" {
                return Vec::new();
            }
            let Ok(json_msg) = serde_json::from_str::<Value>(text) else {
                return Vec::new();
            };
            let Some(data) = json_msg.get("data").and_then(|v| v.as_array()) else {
                return Vec::new();
            };
            let mut quotes = Vec::with_capacity(data.len());
            for entry in data {
                let Some(symbol) = entry.get("instId").and_then(|v| v.as_str()) else {
                    continue;
                };
                let bid = entry["bidPx"].as_str().and_then(|v| v.parse().ok());
                let ask = entry["askPx"].as_str().and_then(|v| v.parse().ok());
                let bid_size = entry["bidSz"]
                    .as_str()
                    .and_then(|v| v.parse().ok())
                    .unwrap_or(Decimal::ONE);
                let ask_size = entry["askSz"]
                    .as_str()
                    .and_then(|v| v.parse().ok())
                    .unwrap_or(Decimal::ONE);
                if let (Some(bid_price), Some(ask_price)) = (bid, ask) {
                    quotes.push(ParsedQuote {
                        symbol: symbol.to_string(),
                        bid_price,
                        ask_price,
                        bid_size,
                        ask_size,
                    });
                }
            }
            quotes
        });

        start_combined_json_quotes(
            self.ws_public_url().to_string(),
            vec![subscribe_msg],
            // OKX expects a verbatim "ping" text frame; closes idle conns at
            // 30s, so drive a 20s ping (mirrors the single-symbol path).
            WsKeepAlive::Text("ping".to_string()),
            Duration::from_secs(20),
            parse,
            signal_sender,
            ExchangeType::OKX,
        );
        Ok(true)
    }

    async fn stop_kline_websocket(&self, _bot_id: Uuid) -> ExchangeResult<()> {
        Ok(())
    }
}
