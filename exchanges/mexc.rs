use crate::exchanges::http_client::{
    build_low_latency_client, fmt_decimal_wire, parse_level_pairs,
};
use crate::exchanges::traits::*;
use crate::exchanges::websocket_manager::*;
use async_trait::async_trait;
use futures_util::{SinkExt, StreamExt};
use reqwest::Client;
use rust_decimal::Decimal;
use serde_json::{Value, json};
use std::collections::HashMap;
use std::str::FromStr;
use std::time::Duration;
use tokio::sync::broadcast;
use tokio_tungstenite::tungstenite::Message;
use tracing::warn;
use uuid::Uuid;

/// Minimal protobuf wire-format decoder for MEXC's V3 push messages.
///
/// MEXC's spot V3 WS pushes binary frames encoded as the protobuf message
/// `PushDataV3ApiWrapper` (see https://github.com/mexcdevelop/websocket-proto).
/// We only need three message types - wrapper + bookTicker + spotKline -
/// each with a handful of string/int64 fields. Hand-rolling that decode
/// avoids pulling in `prost` + `prost-build` + a build.rs step just for
/// three message types.
mod pb {
    /// Decoded payload of `PushDataV3ApiWrapper`. Only the fields we care
    /// about - the wrapper's `oneof body` is materialised as either a
    /// bookTicker or a kline depending on the channel string.
    pub struct PushData {
        pub channel: String,
        pub symbol: Option<String>,
        pub send_time: Option<i64>,
        pub book_ticker: Option<BookTicker>,
        pub kline: Option<SpotKline>,
    }

    pub struct BookTicker {
        pub bid_price: String,
        pub bid_qty: String,
        pub ask_price: String,
        pub ask_qty: String,
    }

    pub struct SpotKline {
        pub interval: String,
        pub window_start: i64,
        pub open: String,
        pub close: String,
        pub high: String,
        pub low: String,
        pub volume: String,
        pub window_end: i64,
    }

    fn read_varint(buf: &[u8], cursor: &mut usize) -> Option<u64> {
        let mut value: u64 = 0;
        let mut shift = 0;
        while *cursor < buf.len() {
            let byte = buf[*cursor];
            *cursor += 1;
            value |= ((byte & 0x7f) as u64) << shift;
            if byte & 0x80 == 0 {
                return Some(value);
            }
            shift += 7;
            if shift >= 64 {
                return None;
            }
        }
        None
    }

    fn read_length_delimited<'a>(buf: &'a [u8], cursor: &mut usize) -> Option<&'a [u8]> {
        let len = read_varint(buf, cursor)? as usize;
        let end = cursor.checked_add(len)?;
        if end > buf.len() {
            return None;
        }
        let slice = &buf[*cursor..end];
        *cursor = end;
        Some(slice)
    }

    /// Skip past a single field whose tag has already been consumed.
    /// Wire types 1 and 5 (fixed64/fixed32) don't appear in the messages
    /// we decode, but handling them defensively keeps an unexpected schema
    /// extension from desynchronising the cursor.
    fn skip_field(buf: &[u8], cursor: &mut usize, wire_type: u32) -> Option<()> {
        match wire_type {
            0 => {
                read_varint(buf, cursor)?;
            }
            1 => {
                if *cursor + 8 > buf.len() {
                    return None;
                }
                *cursor += 8;
            }
            2 => {
                let len = read_varint(buf, cursor)? as usize;
                let end = cursor.checked_add(len)?;
                if end > buf.len() {
                    return None;
                }
                *cursor = end;
            }
            5 => {
                if *cursor + 4 > buf.len() {
                    return None;
                }
                *cursor += 4;
            }
            _ => return None,
        }
        Some(())
    }

    fn decode_book_ticker(buf: &[u8]) -> Option<BookTicker> {
        let mut out = BookTicker {
            bid_price: String::new(),
            bid_qty: String::new(),
            ask_price: String::new(),
            ask_qty: String::new(),
        };
        let mut cursor = 0;
        while cursor < buf.len() {
            let tag = read_varint(buf, &mut cursor)?;
            let field = (tag >> 3) as u32;
            let wire = (tag & 0x7) as u32;
            if wire == 2 {
                let bytes = read_length_delimited(buf, &mut cursor)?;
                let value = std::str::from_utf8(bytes).ok()?.to_string();
                match field {
                    1 => out.bid_price = value,
                    2 => out.bid_qty = value,
                    3 => out.ask_price = value,
                    4 => out.ask_qty = value,
                    _ => {}
                }
            } else {
                skip_field(buf, &mut cursor, wire)?;
            }
        }
        Some(out)
    }

    fn decode_kline(buf: &[u8]) -> Option<SpotKline> {
        let mut out = SpotKline {
            interval: String::new(),
            window_start: 0,
            open: String::new(),
            close: String::new(),
            high: String::new(),
            low: String::new(),
            volume: String::new(),
            window_end: 0,
        };
        let mut cursor = 0;
        while cursor < buf.len() {
            let tag = read_varint(buf, &mut cursor)?;
            let field = (tag >> 3) as u32;
            let wire = (tag & 0x7) as u32;
            match (field, wire) {
                (1, 2) => {
                    out.interval = std::str::from_utf8(read_length_delimited(buf, &mut cursor)?)
                        .ok()?
                        .to_string()
                }
                (2, 0) => out.window_start = read_varint(buf, &mut cursor)? as i64,
                (3, 2) => {
                    out.open = std::str::from_utf8(read_length_delimited(buf, &mut cursor)?)
                        .ok()?
                        .to_string()
                }
                (4, 2) => {
                    out.close = std::str::from_utf8(read_length_delimited(buf, &mut cursor)?)
                        .ok()?
                        .to_string()
                }
                (5, 2) => {
                    out.high = std::str::from_utf8(read_length_delimited(buf, &mut cursor)?)
                        .ok()?
                        .to_string()
                }
                (6, 2) => {
                    out.low = std::str::from_utf8(read_length_delimited(buf, &mut cursor)?)
                        .ok()?
                        .to_string()
                }
                (7, 2) => {
                    out.volume = std::str::from_utf8(read_length_delimited(buf, &mut cursor)?)
                        .ok()?
                        .to_string()
                }
                (9, 0) => out.window_end = read_varint(buf, &mut cursor)? as i64,
                _ => skip_field(buf, &mut cursor, wire)?,
            }
        }
        Some(out)
    }

    /// Decode a top-level `PushDataV3ApiWrapper`. Field numbers come from the
    /// generated .pb.go in mexcdevelop/websocket-proto.
    pub fn decode_push(buf: &[u8]) -> Option<PushData> {
        let mut out = PushData {
            channel: String::new(),
            symbol: None,
            send_time: None,
            book_ticker: None,
            kline: None,
        };
        let mut cursor = 0;
        while cursor < buf.len() {
            let tag = read_varint(buf, &mut cursor)?;
            let field = (tag >> 3) as u32;
            let wire = (tag & 0x7) as u32;
            match (field, wire) {
                (1, 2) => {
                    out.channel = std::str::from_utf8(read_length_delimited(buf, &mut cursor)?)
                        .ok()?
                        .to_string();
                }
                (3, 2) => {
                    out.symbol = Some(
                        std::str::from_utf8(read_length_delimited(buf, &mut cursor)?)
                            .ok()?
                            .to_string(),
                    );
                }
                (6, 0) => out.send_time = Some(read_varint(buf, &mut cursor)? as i64),
                // PushDataV3ApiWrapper oneof body. Non-aggregated and aggregated
                // bookTicker share the same wire format - both decode through
                // `decode_book_ticker`.
                (305, 2) | (311, 2) | (315, 2) => {
                    out.book_ticker = decode_book_ticker(read_length_delimited(buf, &mut cursor)?);
                }
                (308, 2) => {
                    out.kline = decode_kline(read_length_delimited(buf, &mut cursor)?);
                }
                _ => skip_field(buf, &mut cursor, wire)?,
            }
        }
        Some(out)
    }
}

/// MEXC's WS channel uses different interval tokens than REST. REST takes
/// `60m` for 1-hour, the WS topic suffix uses `Min60`.
fn mexc_ws_interval(timeframe: &str) -> &'static str {
    match timeframe {
        "1m" => "Min1",
        "5m" => "Min5",
        "15m" => "Min15",
        "30m" => "Min30",
        "1h" => "Min60",
        "4h" => "Hour4",
        "1d" => "Day1",
        "1w" => "Week1",
        "1M" => "Month1",
        _ => "Min1",
    }
}

/// Surface a rejected WS subscription instead of silently dropping it.
///
/// MEXC answers `SUBSCRIPTION` with a JSON text frame carrying a `code`: 0 for
/// accepted, non-zero for rejected. Every one of these loops used to match
/// `Message::Text(_) => {}` and throw the frame away, so a rejected
/// subscription was indistinguishable from an accepted one - the socket
/// connected, produced no data, and got closed by the server, and the loop
/// reconnected forever with nothing in the logs but a stream of successful
/// "WebSocket connected" lines. Logging the rejection is what makes that
/// failure mode diagnosable.
///
/// Rate-limited by the caller's own reconnect pacing; acks are one per
/// connection, not per message.
fn log_mexc_subscription_ack(text: &str) {
    let Ok(value) = serde_json::from_str::<Value>(text) else {
        return;
    };
    // PONG frames and data-less keepalives carry no `code`; ignore them.
    let Some(code) = value.get("code").and_then(|c| c.as_i64()) else {
        return;
    };
    if code != 0 {
        warn!(
            code,
            response = %text,
            "MEXC rejected a WebSocket subscription; this socket will receive no data"
        );
    }
}

fn mexc_check_error(response: &Value) -> ExchangeResult<()> {
    if let Some(code) = response.get("code").and_then(Value::as_i64) {
        if code != 200 {
            let msg = response.get("msg").and_then(Value::as_str).unwrap_or("");
            return Err(format!("MEXC error {code}: {msg}").into());
        }
    }
    Ok(())
}

fn mexc_decimal(value: &Value, key: &str) -> Decimal {
    value
        .get(key)
        .and_then(Value::as_str)
        .and_then(|raw| Decimal::from_str(raw).ok())
        .unwrap_or(Decimal::ZERO)
}

fn mexc_order_status(text: &str) -> OrderStatus {
    // Unknown statuses default to New (keep polling) rather than Rejected.
    // PARTIALLY_CANCELED used to surface as rejected, prompting the executor to
    // retry an order that may already have a real position attached.
    match text {
        "NEW" => OrderStatus::New,
        "PARTIALLY_FILLED" => OrderStatus::PartiallyFilled,
        "FILLED" => OrderStatus::Filled,
        "CANCELED" => OrderStatus::Canceled,
        "REJECTED" => OrderStatus::Rejected,
        other => {
            tracing::warn!(target: "mexc", status = other, "unknown MEXC order status; treating as New");
            OrderStatus::New
        }
    }
}

pub struct MexcExchange {
    client: Client,
    api_key: String,
    secret_key: String,
    base_url: String,
}

impl MexcExchange {
    pub fn new(api_key: String, secret_key: String) -> Self {
        Self {
            client: build_low_latency_client(),
            api_key,
            secret_key,
            base_url: "https://api.mexc.com".to_string(),
        }
    }

    /// MEXC's REST kline expects "60m" instead of "1h" - they share most
    /// labels with Binance otherwise. Pass through the rest unchanged.
    fn map_interval(timeframe: &str) -> &'static str {
        match timeframe {
            "1m" => "1m",
            "5m" => "5m",
            "15m" => "15m",
            "30m" => "30m",
            "1h" => "60m",
            "4h" => "4h",
            "1d" => "1d",
            "1w" => "1W",
            _ => "1m",
        }
    }

    fn interval_millis(timeframe: &str) -> i64 {
        match timeframe {
            "1m" => 60_000,
            "5m" => 300_000,
            "15m" => 900_000,
            "30m" => 1_800_000,
            "1h" => 3_600_000,
            "4h" => 14_400_000,
            "1d" => 86_400_000,
            "1w" => 604_800_000,
            _ => 60_000,
        }
    }

    fn generate_signature(&self, query: &str) -> String {
        use hmac::{Hmac, Mac};
        use sha2::Sha256;
        type HmacSha256 = Hmac<Sha256>;
        let mut mac = HmacSha256::new_from_slice(self.secret_key.as_bytes()).unwrap();
        mac.update(query.as_bytes());
        hex::encode(mac.finalize().into_bytes())
    }

    async fn signed_request(
        &self,
        method: reqwest::Method,
        endpoint: &str,
        mut params: HashMap<String, String>,
    ) -> ExchangeResult<Value> {
        params.insert(
            "timestamp".to_string(),
            chrono::Utc::now().timestamp_millis().to_string(),
        );
        let query = params
            .iter()
            .map(|(k, v)| format!("{k}={v}"))
            .collect::<Vec<_>>()
            .join("&");
        let signature = self.generate_signature(&query);
        let url = format!(
            "{}/{}?{}&signature={}",
            self.base_url, endpoint, query, signature
        );
        let response = self
            .client
            .request(method, url)
            .header("X-MEXC-APIKEY", &self.api_key)
            .send()
            .await?;
        Ok(response.json().await?)
    }
}

#[async_trait]
impl Exchange for MexcExchange {
    fn get_type(&self) -> ExchangeType {
        ExchangeType::MEXC
    }

    async fn get_symbols(&self) -> ExchangeResult<Vec<String>> {
        let url = format!("{}/api/v3/exchangeInfo", self.base_url);
        let response: Value = self.client.get(url).send().await?.json().await?;
        Ok(response["symbols"]
            .as_array()
            .unwrap_or(&vec![])
            .iter()
            .filter_map(|item| item["symbol"].as_str().map(str::to_string))
            .collect())
    }

    async fn get_symbol_filters(
        &self,
        symbol: &str,
    ) -> ExchangeResult<crate::venue_filters::SymbolFilters> {
        // MEXC's ?symbol= filtering works, so the response is tightly scoped. Unlike
        // Binance it leaves filters empty for most pairs and exposes the constraints as
        // top-level fields: baseSizePrecision, quoteAmountPrecision, quoteAssetPrecision.
        let url = format!("{}/api/v3/exchangeInfo?symbol={}", self.base_url, symbol);
        let response: Value = self.client.get(url).send().await?.json().await?;
        let entry = response["symbols"]
            .as_array()
            .and_then(|arr| arr.first())
            .ok_or_else(|| format!("mexc exchangeInfo: no entry for {symbol}"))?;

        let parse_decimal_field = |key: &str| -> Option<Decimal> {
            entry
                .get(key)
                .and_then(Value::as_str)
                .and_then(|s| s.parse().ok())
        };

        let quantity_scale = parse_decimal_field("baseSizePrecision")
            .and_then(crate::venue_filters::step_to_scale)
            .ok_or("mexc exchangeInfo: missing/invalid baseSizePrecision")?;
        let price_scale = entry
            .get("quoteAssetPrecision")
            .and_then(Value::as_u64)
            .map(|n| n as u32)
            .ok_or("mexc exchangeInfo: missing quoteAssetPrecision")?;
        // quoteAmountPrecision doubles as MEXC's min-notional floor (USDCUSDT returns
        // "1"). A missing/zero value means no floor reported, so it must not override
        // another venue's stricter cap.
        let min_notional =
            parse_decimal_field("quoteAmountPrecision").filter(|d| *d > Decimal::ZERO);

        Ok(crate::venue_filters::SymbolFilters {
            quantity_scale,
            price_scale,
            min_notional,
            min_qty: None,
        })
    }

    async fn get_market_data(&self, symbol: &str) -> ExchangeResult<MarketData> {
        let url = format!(
            "{}/api/v3/ticker/bookTicker?symbol={}",
            self.base_url, symbol
        );
        let response: Value = self.client.get(url).send().await?.json().await?;
        Ok(MarketData {
            symbol: symbol.to_string(),
            price: response["bidPrice"].as_str().unwrap_or("0").parse()?,
            bid_price: response["bidPrice"].as_str().unwrap_or("0").parse()?,
            ask_price: response["askPrice"].as_str().unwrap_or("0").parse()?,
            volume: response["bidQty"].as_str().unwrap_or("0").parse()?,
            timestamp: chrono::Utc::now(),
        })
    }

    fn supports_order_book(&self) -> bool {
        true
    }

    async fn get_order_book(&self, symbol: &str, depth: u32) -> ExchangeResult<OrderBookData> {
        // MEXC mirrors Binance's spot REST surface, depth included: same path,
        // same `limit`, same [price, qty] string pairs. MEXC caps `limit` at
        // 5000 and rounds to its own buckets, so the operator's depth passes
        // through untouched.
        //
        // This venue is the reason the endpoint matters. It is the only one in
        // the stablecoin preset with a 0 bps maker fee, which makes it the only
        // one whose grid round trip (maker in, taker out) fits inside the few
        // bps a pegged pair actually travels. Without depth the grid could not
        // price its walls here and so declined every signal, on the one venue
        // where the arithmetic clears.
        let url = format!(
            "{}/api/v3/depth?symbol={}&limit={}",
            self.base_url, symbol, depth
        );
        let response: Value = self.client.get(&url).send().await?.json().await?;
        let bids = parse_level_pairs(&response["bids"]);
        let asks = parse_level_pairs(&response["asks"]);
        if bids.is_empty() && asks.is_empty() {
            return Err(format!("mexc depth {symbol}: empty/invalid book ({response})").into());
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
        // MEXC follows Binance Spot: post-only is a separate order type (LIMIT_MAKER),
        // not a TIF value. The previous version hardcoded timeInForce: IOC and silently
        // overrode the executor's chosen TIF.
        let is_post_only = matches!(order.order_type, OrderType::Limit)
            && matches!(order.time_in_force, Some(TimeInForce::PostOnly));
        let mexc_type = if is_post_only {
            "LIMIT_MAKER"
        } else {
            match order.order_type {
                OrderType::Market => "MARKET",
                _ => "LIMIT",
            }
        };
        params.insert("type".to_string(), mexc_type.to_string());
        if matches!(order.order_type, OrderType::Limit) && !is_post_only {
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
            .signed_request(reqwest::Method::POST, "api/v3/order", params)
            .await?;
        mexc_check_error(&response)?;
        // Validate the order id before returning success. Previously the
        // raw `.to_string()` on a missing field produced the literal string
        // "null", which then leaked through the executor as a junk id.
        let order_id = response
            .get("orderId")
            .and_then(|value| {
                value
                    .as_str()
                    .map(str::to_string)
                    .or_else(|| value.as_i64().map(|n| n.to_string()))
            })
            .unwrap_or_default();
        if order_id.is_empty() {
            return Err(format!("MEXC place_order: missing orderId ({response})").into());
        }
        // MEXC's POST /api/v3/order returns the filled state synchronously
        // for IOC; using `executedQty` here is what gives the adapter an
        // accurate fill amount instead of a silent zero.
        Ok(OrderResponse {
            id: order_id,
            symbol: order.symbol,
            side: order.side,
            quantity: order.quantity,
            filled_quantity: mexc_decimal(&response, "executedQty"),
            price: mexc_decimal(&response, "price").max(order.price.unwrap_or(Decimal::ZERO)),
            status: mexc_order_status(response["status"].as_str().unwrap_or("NEW")),
            created_at: chrono::Utc::now(),
        })
    }

    async fn cancel_order(&self, symbol: &str, order_id: &str) -> ExchangeResult<()> {
        let mut params = HashMap::new();
        params.insert("symbol".to_string(), symbol.to_string());
        params.insert("orderId".to_string(), order_id.to_string());
        let response = self
            .signed_request(reqwest::Method::DELETE, "api/v3/order", params)
            .await?;
        mexc_check_error(&response)?;
        Ok(())
    }
    async fn get_order(&self, symbol: &str, order_id: &str) -> ExchangeResult<OrderResponse> {
        let mut params = HashMap::new();
        params.insert("symbol".to_string(), symbol.to_string());
        params.insert("orderId".to_string(), order_id.to_string());
        let response = self
            .signed_request(reqwest::Method::GET, "api/v3/order", params)
            .await?;
        mexc_check_error(&response)?;
        // Same orderId guard as place_order: .to_string() on a Value yields "null" for a
        // missing field and wraps numbers in quotes.
        let id = response
            .get("orderId")
            .and_then(|value| {
                value
                    .as_str()
                    .map(str::to_string)
                    .or_else(|| value.as_i64().map(|n| n.to_string()))
            })
            .unwrap_or_else(|| order_id.to_string());
        Ok(OrderResponse {
            id,
            symbol: symbol.to_string(),
            side: match response["side"].as_str() {
                Some("SELL") => OrderSide::Sell,
                _ => OrderSide::Buy,
            },
            quantity: mexc_decimal(&response, "origQty"),
            filled_quantity: mexc_decimal(&response, "executedQty"),
            price: mexc_decimal(&response, "price"),
            status: mexc_order_status(response["status"].as_str().unwrap_or("")),
            created_at: chrono::Utc::now(),
        })
    }
    async fn get_balances(&self) -> ExchangeResult<Vec<AccountBalance>> {
        let response = self
            .signed_request(reqwest::Method::GET, "api/v3/account", HashMap::new())
            .await?;
        mexc_check_error(&response)?;
        let mut out = Vec::new();
        if let Some(balances) = response["balances"].as_array() {
            for balance in balances {
                let asset = balance["asset"].as_str().unwrap_or("").to_string();
                if asset.is_empty() {
                    continue;
                }
                out.push(AccountBalance {
                    asset,
                    free: mexc_decimal(balance, "free"),
                    locked: mexc_decimal(balance, "locked"),
                });
            }
        }
        Ok(out)
    }
    async fn get_positions(&self) -> ExchangeResult<Vec<Position>> {
        Ok(vec![])
    }
    async fn set_leverage(&self, _symbol: &str, _leverage: u32) -> ExchangeResult<()> {
        Err("MEXC leverage not supported for spot".into())
    }
    async fn get_klines(
        &self,
        symbol: &str,
        interval: &str,
        limit: Option<u32>,
    ) -> ExchangeResult<Vec<Kline>> {
        let mapped = Self::map_interval(interval);
        let limit = limit.unwrap_or(500).clamp(1, 1000);
        let url = format!(
            "{}/api/v3/klines?symbol={}&interval={}&limit={}",
            self.base_url, symbol, mapped, limit
        );
        let response: Value = self.client.get(url).send().await?.json().await?;
        // MEXC returns either an error object (`code` != 200) or the candle array directly.
        if response.is_object() {
            mexc_check_error(&response)?;
        }
        let rows = response.as_array().ok_or("MEXC klines: expected array")?;
        let interval_ms = Self::interval_millis(interval);

        // Row layout: [open_time, open, high, low, close, volume, close_time, quote_volume].
        Ok(rows
            .iter()
            .filter_map(|row| row.as_array())
            .filter_map(|row| {
                let open_time = row.get(0)?.as_i64()?;
                let open = row.get(1)?.as_str()?.parse().ok()?;
                let high = row.get(2)?.as_str()?.parse().ok()?;
                let low = row.get(3)?.as_str()?.parse().ok()?;
                let close = row.get(4)?.as_str()?.parse().ok()?;
                let volume = row.get(5)?.as_str()?.parse().ok()?;
                let close_time = row
                    .get(6)
                    .and_then(|v| v.as_i64())
                    .unwrap_or(open_time + interval_ms);
                Some(Kline {
                    open_time,
                    close_time,
                    open,
                    high,
                    low,
                    close,
                    volume,
                })
            })
            .collect())
    }

    /// MEXC spot V3 WebSocket - push frames are protobuf-encoded
    /// `PushDataV3ApiWrapper` messages on the binary path. Subscribe is
    /// plain JSON. Channel format: `spot@public.kline.v3.api.pb@<SYMBOL>@<INTERVAL>`.
    /// Heartbeat is `{"method":"PING"}` every 25 s - MEXC drops sockets
    /// after 30 s of silence and after 60 s of no data even on a live sub.
    async fn start_kline_websocket(
        &self,
        symbol: &str,
        timeframe: &str,
        bot_id: Uuid,
        signal_sender: broadcast::Sender<WebSocketSignal>,
    ) -> ExchangeResult<()> {
        let symbol = symbol.to_string();
        let timeframe = timeframe.to_string();
        let ws_interval = mexc_ws_interval(&timeframe);
        let interval_ms = Self::interval_millis(&timeframe);
        let channel = format!("spot@public.kline.v3.api.pb@{}@{}", symbol, ws_interval);
        let ws_url = "wss://wbs-api.mexc.com/ws".to_string();

        tokio::spawn(async move {
            let mut pacer = ReconnectPacer::new();
            loop {
                if signal_sender.receiver_count() == 0 {
                    return;
                }
                match connect_with_retry(&ws_url).await {
                    Ok((ws_stream, _)) => {
                        let connected_at = tokio::time::Instant::now();
                        println!("Connected to MEXC WebSocket: {}", channel);
                        let (mut write, mut read) = ws_stream.split();

                        let sub = json!({"method": "SUBSCRIPTION", "params": [channel.clone()]});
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
                                    let ping = json!({"method": "PING"});
                                    if write.send(Message::Text(ping.to_string().into())).await.is_err() {
                                        break;
                                    }
                                }
                                msg = read.next() => {
                                    match msg {
                                        Some(Ok(Message::Binary(bytes))) => {
                                            let Some(push) = pb::decode_push(&bytes) else { continue };
                                            let Some(k) = push.kline else { continue };
                                            // MEXC's proto doesn't declare a unit on windowStart. REST /klines returns ms
                                            // but community WS implementations report seconds, so auto-scale. 10^11 splits
                                            // sec from ms cleanly through year 5138.
                                            let to_ms = |t: i64| if t > 0 && t < 100_000_000_000 { t * 1000 } else { t };
                                            let open_time = to_ms(k.window_start);
                                            let close_time = if k.window_end > 0 {
                                                to_ms(k.window_end)
                                            } else {
                                                open_time + interval_ms
                                            };
                                            let parse_dec = |s: &str| Decimal::from_str(s).ok();
                                            let (Some(open), Some(high), Some(low), Some(close), Some(volume)) = (
                                                parse_dec(&k.open),
                                                parse_dec(&k.high),
                                                parse_dec(&k.low),
                                                parse_dec(&k.close),
                                                parse_dec(&k.volume),
                                            ) else {
                                                continue;
                                            };
                                            let signal = WebSocketSignal {
                                                bot_id,
                                                symbol: symbol.clone(),
                                                timeframe: timeframe.clone(),
                                                kline: Kline {
                                                    open_time,
                                                    close_time,
                                                    open,
                                                    high,
                                                    low,
                                                    close,
                                                    volume,
                                                },
                                                exchange_type: ExchangeType::MEXC,
                                            };
                                            if signal_sender.send(signal).is_err() {
                                                return;
                                            }
                                        }
                                        Some(Ok(Message::Text(text))) => {
                                            // Subscribe acks and pongs arrive as JSON text
                                            // frames. A *rejected* subscription arrives the
                                            // same way, so this can't be discarded wholesale.
                                            log_mexc_subscription_ack(&text);
                                        }
                                        Some(Ok(Message::Ping(payload))) => {
                                            let _ = write.send(Message::Pong(payload)).await;
                                        }
                                        Some(Ok(Message::Close(_))) | Some(Err(_)) | None => break,
                                        _ => {}
                                    }
                                }
                            }
                        }
                        println!("🔄 Reconnecting MEXC kline WebSocket...");
                        pacer.session_ended(connected_at).await;
                    }
                    Err(_) => pacer.connect_failed().await,
                }
            }
        });

        Ok(())
    }

    /// Combined form of `start_quote_websocket`: subscribe to many symbols'
    /// bookTicker channels over as few connections as possible (MEXC caps a
    /// connection at ~30 subscriptions, so we chunk). The protobuf push carries
    /// `symbol`, so each frame routes to the right pair. Replaces the
    /// one-socket-per-symbol fan-out.
    async fn start_quote_websocket_batch(
        &self,
        symbols: &[String],
        signal_sender: broadcast::Sender<QuoteSignal>,
    ) -> ExchangeResult<bool> {
        if symbols.is_empty() {
            return Ok(false);
        }
        // Stay safely under MEXC's ~30-subscriptions-per-connection cap.
        const MEXC_SUBS_PER_CONN: usize = 25;
        for chunk in symbols.chunks(MEXC_SUBS_PER_CONN) {
            let channels: Vec<String> = chunk
                .iter()
                .map(|s| format!("spot@public.bookTicker.v3.api.pb@{s}"))
                .collect();
            let signal_sender = signal_sender.clone();
            let ws_url = "wss://wbs-api.mexc.com/ws".to_string();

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

                            let sub = json!({"method": "SUBSCRIPTION", "params": channels.clone()});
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
                                        let ping = json!({"method": "PING"});
                                        if write.send(Message::Text(ping.to_string().into())).await.is_err() {
                                            break;
                                        }
                                    }
                                    msg = read.next() => {
                                        match msg {
                                            Some(Ok(Message::Binary(bytes))) => {
                                                let Some(push) = pb::decode_push(&bytes) else { continue };
                                                // Route by the symbol in the push, not a captured one.
                                                let Some(symbol) = push.symbol.clone() else { continue };
                                                let Some(bt) = push.book_ticker else { continue };
                                                let parse_dec = |s: &str| Decimal::from_str(s).ok();
                                                let (Some(bid_price), Some(ask_price)) =
                                                    (parse_dec(&bt.bid_price), parse_dec(&bt.ask_price))
                                                else {
                                                    continue;
                                                };
                                                let bid_size = parse_dec(&bt.bid_qty).unwrap_or(Decimal::ONE);
                                                let ask_size = parse_dec(&bt.ask_qty).unwrap_or(Decimal::ONE);
                                                let signal = QuoteSignal {
                                                    symbol,
                                                    bid_price,
                                                    ask_price,
                                                    bid_size,
                                                    ask_size,
                                                    timestamp: chrono::Utc::now(),
                                                    exchange_type: ExchangeType::MEXC,
                                                };
                                                if signal_sender.send(signal).is_err() {
                                                    return;
                                                }
                                            }
                                            Some(Ok(Message::Text(text))) => {
                                                log_mexc_subscription_ack(&text);
                                            }
                                            Some(Ok(Message::Ping(payload))) => {
                                                let _ = write.send(Message::Pong(payload)).await;
                                            }
                                            Some(Ok(Message::Close(_))) | Some(Err(_)) | None => break,
                                            _ => {}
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
        }
        Ok(true)
    }

    /// Subscribe to `spot@public.bookTicker.v3.api.pb` for instant best-bid/ask
    /// pushes. Same protobuf decoder, different oneof body field.
    async fn start_quote_websocket(
        &self,
        symbol: &str,
        signal_sender: broadcast::Sender<QuoteSignal>,
    ) -> ExchangeResult<()> {
        let symbol = symbol.to_string();
        let channel = format!("spot@public.bookTicker.v3.api.pb@{}", symbol);
        let ws_url = "wss://wbs-api.mexc.com/ws".to_string();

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

                        let sub = json!({"method": "SUBSCRIPTION", "params": [channel.clone()]});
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
                                    let ping = json!({"method": "PING"});
                                    if write.send(Message::Text(ping.to_string().into())).await.is_err() {
                                        break;
                                    }
                                }
                                msg = read.next() => {
                                    match msg {
                                        Some(Ok(Message::Binary(bytes))) => {
                                            let Some(push) = pb::decode_push(&bytes) else { continue };
                                            let Some(bt) = push.book_ticker else { continue };
                                            let parse_dec = |s: &str| Decimal::from_str(s).ok();
                                            let (Some(bid_price), Some(ask_price)) =
                                                (parse_dec(&bt.bid_price), parse_dec(&bt.ask_price))
                                            else {
                                                continue;
                                            };
                                            let bid_size = parse_dec(&bt.bid_qty).unwrap_or(Decimal::ONE);
                                            let ask_size = parse_dec(&bt.ask_qty).unwrap_or(Decimal::ONE);
                                            let signal = QuoteSignal {
                                                symbol: symbol.clone(),
                                                bid_price,
                                                ask_price,
                                                bid_size,
                                                ask_size,
                                                timestamp: chrono::Utc::now(),
                                                exchange_type: ExchangeType::MEXC,
                                            };
                                            if signal_sender.send(signal).is_err() {
                                                return;
                                            }
                                        }
                                        Some(Ok(Message::Text(text))) => {
                                            log_mexc_subscription_ack(&text);
                                        }
                                        Some(Ok(Message::Ping(payload))) => {
                                            let _ = write.send(Message::Pong(payload)).await;
                                        }
                                        Some(Ok(Message::Close(_))) | Some(Err(_)) | None => break,
                                        _ => {}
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
