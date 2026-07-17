use crate::exchanges::http_client::{
    build_low_latency_client, fmt_decimal_wire, parse_book_ticker_array,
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
use std::collections::HashMap;
use tokio::sync::broadcast;
use tokio_tungstenite::tungstenite::Message;
use uuid::Uuid;

/// Zero-copy view over the futures bookTicker payload. Mirrors the Spot
/// adapter's private `BookTickerMsg`; the field names (`b`/`a`/`B`/`A`) are
/// identical between Binance Spot and USDⓈ-M Futures. Defined locally because
/// the Spot struct is private to that module.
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

/// Map Binance Futures' order status into the trait enum. Same string
/// values as Spot. The exchange_adapter polling loop treats
/// `OrderStatus::New` as "still pending"; anything else as definitive.
fn parse_binance_futures_order_status(value: &str) -> OrderStatus {
    match value {
        "FILLED" => OrderStatus::Filled,
        "PARTIALLY_FILLED" => OrderStatus::PartiallyFilled,
        "CANCELED" | "PENDING_CANCEL" => OrderStatus::Canceled,
        "REJECTED" => OrderStatus::Rejected,
        "EXPIRED" | "EXPIRED_IN_MATCH" => OrderStatus::Expired,
        _ => OrderStatus::New,
    }
}

pub struct BinanceFuturesExchange {
    client: Client,
    api_key: String,
    secret_key: String,
    base_url: String,
}

impl BinanceFuturesExchange {
    pub fn new(api_key: String, secret_key: String) -> Self {
        Self {
            client: build_low_latency_client(),
            api_key,
            secret_key,
            // Adopt the latency optimizer's fastest measured mirror when CEX
            // endpoint auto-adoption is enabled; otherwise the canonical host.
            base_url: crate::latency::resolve_cex_base_url(
                "binance_futures",
                "https://fapi.binance.com",
            ),
        }
    }

    pub fn new_testnet(api_key: String, secret_key: String) -> Self {
        Self {
            client: build_low_latency_client(),
            api_key,
            secret_key,
            base_url: "https://testnet.binancefuture.com".to_string(),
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

    /// Per-method signed request. Different futures endpoints take different
    /// HTTP verbs (`balance` is GET, `order` POST, `leverage` POST, etc.);
    /// using the wrong verb returns 405 with an HTML body which surfaces as
    /// "error decoding response body" further up.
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
        let url = format!(
            "{}/fapi/v1/{}?{}&signature={}",
            self.base_url, endpoint, query_string, signature
        );
        let response = self
            .client
            .request(method, &url)
            .header("X-MBX-APIKEY", &self.api_key)
            .send()
            .await?;

        let status = response.status();
        let body = response.text().await?;
        let json: Value = serde_json::from_str(&body).map_err(|_| {
            format!(
                "binance-futures {endpoint}: unexpected non-JSON response (status {status}): {}",
                body.chars().take(200).collect::<String>()
            )
        })?;

        if !status.is_success() {
            let msg = json
                .get("msg")
                .and_then(Value::as_str)
                .unwrap_or("unknown error");
            let code = json.get("code").and_then(Value::as_i64).unwrap_or(0);
            return Err(format!("Binance Futures error {code}: {msg} (HTTP {status})").into());
        }
        Ok(json)
    }
}

#[async_trait]
impl Exchange for BinanceFuturesExchange {
    fn get_type(&self) -> ExchangeType {
        ExchangeType::BinanceFutures
    }

    async fn get_symbols(&self) -> ExchangeResult<Vec<String>> {
        let url = format!("{}/fapi/v1/exchangeInfo", self.base_url);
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
        // Futures `exchangeInfo` doesn't accept a `?symbol=` query like
        // spot does, so we fetch the full list and pick out our entry.
        // Called once per (venue, symbol) at startup, so the extra bytes
        // aren't a concern.
        let url = format!("{}/fapi/v1/exchangeInfo", self.base_url);
        let response: Value = self.client.get(&url).send().await?.json().await?;
        let entry = response["symbols"]
            .as_array()
            .ok_or("binance futures exchangeInfo: missing `symbols` array")?
            .iter()
            .find(|s| s["symbol"].as_str() == Some(symbol))
            .ok_or_else(|| format!("binance futures exchangeInfo: no entry for {symbol}"))?;
        crate::exchanges::http_client::parse_binance_filters(entry)
    }

    async fn get_market_data(&self, symbol: &str) -> ExchangeResult<MarketData> {
        let url = format!(
            "{}/fapi/v1/ticker/bookTicker?symbol={}",
            self.base_url, symbol
        );
        let response: Value = self.client.get(&url).send().await?.json().await?;

        // Same shape as Binance Spot: bookTicker returns no `price` field. Use
        // bid/ask midpoint and surface a real error on missing keys instead of
        // panicking the polling task.
        let bid_price: Decimal = response
            .get("bidPrice")
            .and_then(Value::as_str)
            .ok_or_else(|| {
                format!("binance futures bookTicker {symbol}: missing bidPrice ({response})")
            })?
            .parse()?;
        let ask_price: Decimal = response
            .get("askPrice")
            .and_then(Value::as_str)
            .ok_or_else(|| {
                format!("binance futures bookTicker {symbol}: missing askPrice ({response})")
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
        // No `symbol` param → USDⓈ-M futures bookTicker returns the entire
        // book array in one request. This is the root-cause fix for the
        // `-1003` IP ban: a wide universe × per-symbol polling blew the
        // request-weight budget; one batched call per tick stays well inside it.
        let url = format!("{}/fapi/v1/ticker/bookTicker", self.base_url);
        let response: Value = self.client.get(&url).send().await?.json().await?;
        Ok(parse_book_ticker_array(&response))
    }

    async fn get_funding_rate(&self, symbol: &str) -> ExchangeResult<FundingInfo> {
        // `premiumIndex` is public (unsigned) and returns markPrice,
        // indexPrice, lastFundingRate, and nextFundingTime in one call.
        let url = format!("{}/fapi/v1/premiumIndex?symbol={}", self.base_url, symbol);
        let response: Value = self.client.get(&url).send().await?.json().await?;

        let parse_decimal = |key: &str| -> ExchangeResult<Decimal> {
            let raw = response
                .get(key)
                .and_then(Value::as_str)
                .ok_or_else(|| {
                    format!("binance futures premiumIndex {symbol}: missing {key} ({response})")
                })?;
            raw.parse::<Decimal>()
                .map_err(|e| format!("binance futures premiumIndex {symbol}: bad {key} '{raw}': {e}").into())
        };

        let mark_price = parse_decimal("markPrice")?;
        // indexPrice is absent for some delivery contracts; fall back to mark.
        let index_price = parse_decimal("indexPrice").unwrap_or(mark_price);
        let rate = parse_decimal("lastFundingRate")?;
        let next_funding_time_ms = response
            .get("nextFundingTime")
            .and_then(Value::as_i64)
            .unwrap_or(0);

        Ok(FundingInfo {
            symbol: symbol.to_string(),
            rate,
            // Binance USDⓈ-M settles every 8h for the vast majority of
            // symbols. A handful use 4h; refining per-symbol would require a
            // separate `/fapi/v1/fundingInfo` call — deferred until the carry
            // scorer needs that precision (tracked for stage 3).
            interval_hours: 8,
            mark_price,
            index_price,
            next_funding_time_ms,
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
        // Binance Futures expresses post-only via `timeInForce: GTX` rather
        // than a separate order type, unlike Binance Spot (`LIMIT_MAKER`).
        // Resolve (order_type, time_in_force) here so callers don't have to
        // know that wire detail.
        params.insert(
            "type".to_string(),
            match order.order_type {
                OrderType::Market => "MARKET".to_string(),
                OrderType::Limit => "LIMIT".to_string(),
                OrderType::StopLoss => "STOP_MARKET".to_string(),
                OrderType::TakeProfit => "TAKE_PROFIT_MARKET".to_string(),
                _ => "MARKET".to_string(),
            },
        );
        if matches!(order.order_type, OrderType::Limit) {
            let tif = match order.time_in_force.clone().unwrap_or(TimeInForce::GTC) {
                TimeInForce::GTC => "GTC",
                TimeInForce::IOC => "IOC",
                TimeInForce::FOK => "FOK",
                TimeInForce::PostOnly => "GTX",
            };
            params.insert("timeInForce".to_string(), tif.to_string());
        }
        params.insert(
            "quantity".to_string(),
            fmt_decimal_wire(order.quantity),
        );

        if let Some(price) = order.price {
            params.insert(
                "price".to_string(),
                fmt_decimal_wire(price),
            );
        }

        if let Some(stop_price) = order.stop_price {
            params.insert(
                "stopPrice".to_string(),
                fmt_decimal_wire(stop_price),
            );
        }

        let response = self
            .signed_request(reqwest::Method::POST, "order", &mut params)
            .await?;

        // `signed_request` only checks HTTP status, not the JSON body. A 200
        // response with an error payload (rare but possible) still has an
        // empty/missing orderId — surface it as an Err instead of letting
        // an empty id propagate to the executor.
        let order_id = response
            .get("orderId")
            .and_then(|value| value.as_i64().map(|n| n.to_string()).or_else(|| value.as_str().map(str::to_string)))
            .unwrap_or_default();
        if order_id.is_empty() {
            let msg = response
                .get("msg")
                .and_then(Value::as_str)
                .unwrap_or("missing orderId");
            return Err(format!("Binance Futures place_order: {msg}").into());
        }

        Ok(OrderResponse {
            id: order_id,
            symbol: order.symbol,
            side: order.side,
            quantity: order.quantity,
            filled_quantity: response["executedQty"].as_str().unwrap_or("0").parse()?,
            price: response["avgPrice"].as_str().unwrap_or("0").parse()?,
            // Binance Futures returns the real `status` synchronously. Hardcoding
            // `New` here previously caused the executor to keep polling fully
            // filled orders and to misclassify rejected ones as still-pending.
            status: parse_binance_futures_order_status(response["status"].as_str().unwrap_or("")),
            created_at: chrono::Utc::now(),
        })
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
                        "binance futures get_order {order_id}: unexpected side {other:?}"
                    )
                    .into());
                }
            },
            quantity: response["origQty"].as_str().unwrap_or("0").parse()?,
            filled_quantity: response["executedQty"].as_str().unwrap_or("0").parse()?,
            price: response["avgPrice"].as_str().unwrap_or("0").parse()?,
            // See parse_binance_futures_order_status — needed for the
            // exchange_adapter polling loop to distinguish pending vs final.
            status: parse_binance_futures_order_status(response["status"].as_str().unwrap_or("")),
            created_at: chrono::Utc::now(),
        })
    }

    async fn get_balances(&self) -> ExchangeResult<Vec<AccountBalance>> {
        let mut params = HashMap::new();
        let response = self
            .signed_request(reqwest::Method::GET, "balance", &mut params)
            .await?;

        let balances = response
            .as_array()
            .ok_or_else(|| format!("binance futures balance: not an array ({response})"))?
            .iter()
            .filter_map(|balance| {
                let asset = balance["asset"].as_str()?.to_string();
                let available: Decimal = balance["availableBalance"]
                    .as_str()
                    .and_then(|v| v.parse().ok())
                    .unwrap_or(Decimal::ZERO);
                let total: Decimal = balance["balance"]
                    .as_str()
                    .and_then(|v| v.parse().ok())
                    .unwrap_or(Decimal::ZERO);
                Some(AccountBalance {
                    asset,
                    free: available,
                    locked: total - available,
                })
            })
            .collect();

        Ok(balances)
    }

    async fn get_positions(&self) -> ExchangeResult<Vec<Position>> {
        let mut params = HashMap::new();
        let response = self
            .signed_request(reqwest::Method::GET, "positionRisk", &mut params)
            .await?;

        let positions = response
            .as_array()
            .ok_or_else(|| format!("binance futures positionRisk: not an array ({response})"))?
            .iter()
            .filter(|pos| {
                pos["positionAmt"]
                    .as_str()
                    .and_then(|v| v.parse::<f64>().ok())
                    .unwrap_or(0.0)
                    != 0.0
            })
            .filter_map(|pos| {
                let symbol = pos["symbol"].as_str()?.to_string();
                let position_amt: Decimal = pos["positionAmt"]
                    .as_str()
                    .and_then(|v| v.parse().ok())
                    .unwrap_or(Decimal::ZERO);
                let entry_price: Decimal = pos["entryPrice"]
                    .as_str()
                    .and_then(|v| v.parse().ok())
                    .unwrap_or(Decimal::ZERO);
                let mark_price: Decimal = pos["markPrice"]
                    .as_str()
                    .and_then(|v| v.parse().ok())
                    .unwrap_or(Decimal::ZERO);
                let unrealized_pnl: Decimal = pos["unRealizedProfit"]
                    .as_str()
                    .and_then(|v| v.parse().ok())
                    .unwrap_or(Decimal::ZERO);
                let leverage = pos["leverage"]
                    .as_str()
                    .and_then(|v| v.parse().ok())
                    .unwrap_or(1u32);

                Some(Position {
                    symbol,
                    side: if position_amt > Decimal::ZERO {
                        OrderSide::Buy
                    } else {
                        OrderSide::Sell
                    },
                    size: position_amt.abs(),
                    entry_price,
                    mark_price,
                    unrealized_pnl,
                    leverage: Some(leverage),
                })
            })
            .collect();

        Ok(positions)
    }

    async fn set_leverage(&self, symbol: &str, leverage: u32) -> ExchangeResult<()> {
        let mut params = HashMap::new();
        params.insert("symbol".to_string(), symbol.to_string());
        params.insert("leverage".to_string(), leverage.to_string());

        self.signed_request(reqwest::Method::POST, "leverage", &mut params)
            .await?;
        Ok(())
    }

    async fn get_klines(
        &self,
        symbol: &str,
        interval: &str,
        limit: Option<u32>,
    ) -> ExchangeResult<Vec<Kline>> {
        let limit = limit.unwrap_or(500);
        let url = format!(
            "{}/fapi/v1/klines?symbol={}&interval={}&limit={}",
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
        let ws_url = format!("wss://fstream.binance.com/ws/{}", stream_name);

        println!(
            "🔗 Starting Binance Futures WebSocket for {} on {} (bot: {})",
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
                        println!("✅ Connected to Binance Futures WebSocket: {}", stream_name);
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
                                                    exchange_type: ExchangeType::BinanceFutures,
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

                        println!("🔄 Reconnecting Binance Futures WebSocket...");
                    }
                    Err(e) => {
                        println!("❌ Failed to connect to Binance Futures WebSocket: {}", e);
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
        let ws_url = format!("wss://fstream.binance.com/ws/{}", stream_name);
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
                                                        exchange_type: ExchangeType::BinanceFutures,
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
            "wss://fstream.binance.com",
            exchange_symbols,
            ExchangeType::BinanceFutures,
            signal_sender,
        );
        Ok(true)
    }

    async fn stop_kline_websocket(
        &self,
        bot_id: Uuid,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        println!("Stopping Binance Futures WebSocket for bot {}", bot_id);
        Ok(())
    }
}
