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
use std::time::Duration;
use tokio::sync::broadcast;
use tokio_tungstenite::tungstenite::Message;
use uuid::Uuid;

const BYBIT_RECV_WINDOW: &str = "5000";

pub struct BybitExchange {
    client: Client,
    api_key: String,
    secret_key: String,
    base_url: String,
}

impl BybitExchange {
    pub fn new(api_key: String, secret_key: String) -> Self {
        Self {
            client: build_low_latency_client(),
            api_key,
            secret_key,
            // Adopt the latency optimizer's fastest measured mirror when CEX
            // endpoint auto-adoption is enabled; otherwise the canonical host.
            base_url: crate::latency::resolve_cex_base_url("bybit", "https://api.bybit.com"),
        }
    }

    /// Bybit's REST and WS endpoints accept the same interval string for
    /// minute/hour candles ("1", "3", "60") and a different one ("D")
    /// for daily — this normalises ours into theirs.
    fn map_interval(timeframe: &str) -> &'static str {
        match timeframe {
            "1m" => "1",
            "3m" => "3",
            "5m" => "5",
            "15m" => "15",
            "30m" => "30",
            "1h" => "60",
            "2h" => "120",
            "4h" => "240",
            "6h" => "360",
            "12h" => "720",
            "1d" => "D",
            "1w" => "W",
            _ => "1",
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

    fn sign(&self, payload: &str) -> String {
        use hmac::{Hmac, Mac};
        use sha2::Sha256;
        type HmacSha256 = Hmac<Sha256>;
        let mut mac = HmacSha256::new_from_slice(self.secret_key.as_bytes()).unwrap();
        mac.update(payload.as_bytes());
        hex::encode(mac.finalize().into_bytes())
    }

    /// Sends a Bybit V5 authenticated GET. Bybit signs `timestamp + api_key
    /// + recv_window + queryString` (queryString may be empty).
    async fn signed_get(&self, path: &str, query: &str) -> ExchangeResult<Value> {
        let timestamp = chrono::Utc::now().timestamp_millis().to_string();
        let signature = self.sign(&format!(
            "{timestamp}{}{}{query}",
            self.api_key, BYBIT_RECV_WINDOW
        ));
        let url = if query.is_empty() {
            format!("{}{}", self.base_url, path)
        } else {
            format!("{}{}?{}", self.base_url, path, query)
        };
        let response: Value = self
            .client
            .get(url)
            .header("X-BAPI-API-KEY", &self.api_key)
            .header("X-BAPI-TIMESTAMP", &timestamp)
            .header("X-BAPI-RECV-WINDOW", BYBIT_RECV_WINDOW)
            .header("X-BAPI-SIGN", signature)
            .send()
            .await?
            .json()
            .await?;
        bybit_check_ret_code(&response)?;
        Ok(response)
    }

    /// Sends a Bybit V5 authenticated POST. Body is JSON; signature is over
    /// `timestamp + api_key + recv_window + body`.
    async fn signed_post(&self, path: &str, body: &Value) -> ExchangeResult<Value> {
        let timestamp = chrono::Utc::now().timestamp_millis().to_string();
        let body_str = body.to_string();
        let signature = self.sign(&format!(
            "{timestamp}{}{}{body_str}",
            self.api_key, BYBIT_RECV_WINDOW
        ));
        let url = format!("{}{}", self.base_url, path);
        let response: Value = self
            .client
            .post(url)
            .header("X-BAPI-API-KEY", &self.api_key)
            .header("X-BAPI-TIMESTAMP", &timestamp)
            .header("X-BAPI-RECV-WINDOW", BYBIT_RECV_WINDOW)
            .header("X-BAPI-SIGN", signature)
            .header("Content-Type", "application/json")
            .body(body_str)
            .send()
            .await?
            .json()
            .await?;
        bybit_check_ret_code(&response)?;
        Ok(response)
    }
}

fn bybit_check_ret_code(response: &Value) -> ExchangeResult<()> {
    match response["retCode"].as_i64() {
        Some(0) => Ok(()),
        Some(code) => Err(format!(
            "Bybit error {code}: {}",
            response["retMsg"].as_str().unwrap_or("")
        )
        .into()),
        None => Err("Bybit response missing retCode".into()),
    }
}

fn bybit_decimal(value: &Value, key: &str) -> Decimal {
    value
        .get(key)
        .and_then(Value::as_str)
        .and_then(|raw| Decimal::from_str(raw).ok())
        .unwrap_or(Decimal::ZERO)
}

fn bybit_order_status(text: &str) -> OrderStatus {
    // Bybit unifies a handful of statuses; map the common ones explicitly
    // and treat anything terminal-with-zero-fill as Rejected so the adapter
    // surfaces the failure cleanly instead of silently zero-filling.
    match text {
        "New" | "Created" | "PendingNew" => OrderStatus::New,
        "PartiallyFilled" => OrderStatus::PartiallyFilled,
        "Filled" => OrderStatus::Filled,
        "Cancelled" | "PartiallyFilledCanceled" => OrderStatus::Canceled,
        "Rejected" => OrderStatus::Rejected,
        _ => OrderStatus::Rejected,
    }
}

#[async_trait]
impl Exchange for BybitExchange {
    fn get_type(&self) -> ExchangeType {
        ExchangeType::Bybit
    }

    async fn get_symbols(&self) -> ExchangeResult<Vec<String>> {
        let url = format!("{}/v5/market/instruments-info?category=spot", self.base_url);
        let response: Value = self.client.get(url).send().await?.json().await?;
        Ok(response["result"]["list"]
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
        use crate::venue_filters::{SymbolFilters, step_to_scale};

        // Scope the query to one symbol so we get a single-entry `list`
        // instead of scanning Bybit's full spot universe. `symbol` is
        // already in Bybit's wire form ("BTCUSDT") — the same value
        // get_symbols/get_market_data pass straight through.
        let url = format!(
            "{}/v5/market/instruments-info?category=spot&symbol={}",
            self.base_url, symbol
        );
        let response: Value = self.client.get(url).send().await?.json().await?;
        bybit_check_ret_code(&response)?;
        let entry = response["result"]["list"]
            .as_array()
            .and_then(|list| list.first())
            .ok_or_else(|| format!("Bybit instruments-info: no entry for {symbol}"))?;

        // tickSize and basePrecision are step/increment strings, so route
        // them through step_to_scale; minOrderQty/minOrderAmt are plain
        // amounts parsed directly to Decimal.
        let price_scale = entry["priceFilter"]["tickSize"]
            .as_str()
            .and_then(|s| s.parse::<Decimal>().ok())
            .and_then(step_to_scale)
            .ok_or("Bybit instruments-info: missing/invalid priceFilter.tickSize")?;
        let lot = &entry["lotSizeFilter"];
        let quantity_scale = lot["basePrecision"]
            .as_str()
            .and_then(|s| s.parse::<Decimal>().ok())
            .and_then(step_to_scale)
            .ok_or("Bybit instruments-info: missing/invalid lotSizeFilter.basePrecision")?;
        let min_qty = lot["minOrderQty"].as_str().and_then(|s| s.parse().ok());
        let min_notional = lot["minOrderAmt"].as_str().and_then(|s| s.parse().ok());

        Ok(SymbolFilters {
            quantity_scale,
            price_scale,
            min_notional,
            min_qty,
        })
    }

    async fn get_market_data(&self, symbol: &str) -> ExchangeResult<MarketData> {
        let url = format!(
            "{}/v5/market/tickers?category=spot&symbol={}",
            self.base_url, symbol
        );
        let response: Value = self.client.get(url).send().await?.json().await?;
        let ticker = &response["result"]["list"][0];
        Ok(MarketData {
            symbol: symbol.to_string(),
            price: ticker["lastPrice"].as_str().unwrap_or("0").parse()?,
            bid_price: ticker["bid1Price"].as_str().unwrap_or("0").parse()?,
            ask_price: ticker["ask1Price"].as_str().unwrap_or("0").parse()?,
            volume: ticker["volume24h"].as_str().unwrap_or("0").parse()?,
            timestamp: chrono::Utc::now(),
        })
    }

    async fn get_order_book(&self, symbol: &str, depth: u32) -> ExchangeResult<OrderBookData> {
        let url = format!(
            "{}/v5/market/orderbook?category=spot&symbol={}&limit={}",
            self.base_url, symbol, depth
        );
        let response: Value = self.client.get(url).send().await?.json().await?;
        // Bybit nests the book under result; `b` = bids, `a` = asks, each a
        // [price, size] pair array.
        let book = &response["result"];
        let bids = parse_level_pairs(&book["b"]);
        let asks = parse_level_pairs(&book["a"]);
        if bids.is_empty() && asks.is_empty() {
            return Err(
                format!("bybit orderbook {symbol}: empty/invalid book ({response})").into(),
            );
        }
        Ok(OrderBookData {
            symbol: symbol.to_string(),
            bids,
            asks,
        })
    }

    async fn place_order(&self, order: OrderRequest) -> ExchangeResult<OrderResponse> {
        let body = json!({
            "category": "spot",
            "symbol": order.symbol,
            "side": match order.side { OrderSide::Buy => "Buy", OrderSide::Sell => "Sell" },
            "orderType": match order.order_type { OrderType::Market => "Market", _ => "Limit" },
            "timeInForce": match order.time_in_force.unwrap_or(TimeInForce::IOC) { TimeInForce::GTC => "GTC", TimeInForce::IOC => "IOC", TimeInForce::FOK => "FOK", TimeInForce::PostOnly => "PostOnly" },
            "qty": fmt_decimal_wire(order.quantity),
            "price": order.price.map(fmt_decimal_wire),
        });
        let response = self.signed_post("/v5/order/create", &body).await?;
        let order_id = response["result"]["orderId"]
            .as_str()
            .unwrap_or_default()
            .to_string();
        if order_id.is_empty() {
            return Err("Bybit place_order: missing orderId".into());
        }
        // Bybit V5's create response doesn't carry fill state. The adapter
        // round-trips through get_order to confirm fills before acking.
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
        let body = json!({
            "category": "spot",
            "symbol": symbol,
            "orderId": order_id,
        });
        self.signed_post("/v5/order/cancel", &body).await?;
        Ok(())
    }

    async fn get_order(&self, symbol: &str, order_id: &str) -> ExchangeResult<OrderResponse> {
        let query = format!("category=spot&symbol={symbol}&orderId={order_id}");
        let response = self.signed_get("/v5/order/realtime", &query).await?;
        let item = response["result"]["list"]
            .as_array()
            .and_then(|list| list.first())
            .ok_or("Bybit get_order: order not found")?;
        Ok(OrderResponse {
            id: item["orderId"].as_str().unwrap_or(order_id).to_string(),
            symbol: symbol.to_string(),
            side: match item["side"].as_str() {
                Some("Sell") => OrderSide::Sell,
                _ => OrderSide::Buy,
            },
            quantity: bybit_decimal(item, "qty"),
            filled_quantity: bybit_decimal(item, "cumExecQty"),
            price: bybit_decimal(item, "avgPrice").max(bybit_decimal(item, "price")),
            status: bybit_order_status(item["orderStatus"].as_str().unwrap_or("")),
            created_at: chrono::Utc::now(),
        })
    }

    async fn get_balances(&self) -> ExchangeResult<Vec<AccountBalance>> {
        let response = self
            .signed_get("/v5/account/wallet-balance", "accountType=UNIFIED")
            .await?;
        let mut out = Vec::new();
        if let Some(accounts) = response["result"]["list"].as_array() {
            for account in accounts {
                if let Some(coins) = account["coin"].as_array() {
                    for coin in coins {
                        let asset = coin["coin"].as_str().unwrap_or("").to_string();
                        if asset.is_empty() {
                            continue;
                        }
                        out.push(AccountBalance {
                            asset,
                            // walletBalance includes locked; availableToWithdraw
                            // (or free) is the actually free amount.
                            free: bybit_decimal(coin, "free")
                                .max(bybit_decimal(coin, "availableToWithdraw")),
                            locked: bybit_decimal(coin, "locked"),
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
        Err("Bybit leverage not supported for spot".into())
    }

    async fn get_klines(
        &self,
        symbol: &str,
        interval: &str,
        limit: Option<u32>,
    ) -> ExchangeResult<Vec<Kline>> {
        let mapped = Self::map_interval(interval);
        let limit = limit.unwrap_or(200).clamp(1, 1000);
        let url = format!(
            "{}/v5/market/kline?category=spot&symbol={}&interval={}&limit={}",
            self.base_url, symbol, mapped, limit
        );
        let response: Value = self.client.get(url).send().await?.json().await?;
        bybit_check_ret_code(&response)?;
        let list = response["result"]["list"]
            .as_array()
            .ok_or("Bybit klines: missing list")?;
        let interval_ms = Self::interval_millis(interval);

        // Bybit's V5 kline rows: [start, open, high, low, close, volume, turnover].
        // The list is returned newest-first; flip so callers get chronological order.
        let mut klines: Vec<Kline> = list
            .iter()
            .filter_map(|row| row.as_array())
            .filter_map(|row| {
                let start = row.get(0)?.as_str()?.parse::<i64>().ok()?;
                let open = row.get(1)?.as_str()?.parse().ok()?;
                let high = row.get(2)?.as_str()?.parse().ok()?;
                let low = row.get(3)?.as_str()?.parse().ok()?;
                let close = row.get(4)?.as_str()?.parse().ok()?;
                let volume = row.get(5)?.as_str()?.parse().ok()?;
                Some(Kline {
                    open_time: start,
                    close_time: start + interval_ms,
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
        let ws_url = "wss://stream.bybit.com/v5/public/spot";
        let mapped = Self::map_interval(timeframe).to_string();
        let topic = format!("kline.{}.{}", mapped, symbol);
        let symbol = symbol.to_string();
        let timeframe = timeframe.to_string();
        let interval_ms = Self::interval_millis(&timeframe);

        tokio::spawn(async move {
            loop {
                // Exit if the parent dropped its receiver — keeps orphaned
                // retry loops from hammering the API forever after the
                // adapter's watchdog fell back to REST polling.
                if signal_sender.receiver_count() == 0 {
                    return;
                }
                match connect_with_retry(ws_url).await {
                    Ok((stream, _)) => {
                        println!("✅ Connected to Bybit WebSocket: {}", topic);
                        let (mut write, mut read) = stream.split();
                        let payload = json!({"op":"subscribe","args":[topic]});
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
                                    let ping = json!({"op": "ping"});
                                    if write.send(Message::Text(ping.to_string().into())).await.is_err() {
                                        break;
                                    }
                                }
                                message = read.next() => {
                                    match message {
                                        Some(Ok(Message::Text(text))) => {
                                            if let Ok(json_msg) = serde_json::from_str::<Value>(&text) {
                                                let Some(rows) = json_msg.get("data").and_then(|v| v.as_array()) else {
                                                    continue;
                                                };
                                                for row in rows {
                                                    let Some(start) = row["start"].as_i64() else { continue; };
                                                    let open = row["open"].as_str().and_then(|v| v.parse().ok());
                                                    let high = row["high"].as_str().and_then(|v| v.parse().ok());
                                                    let low = row["low"].as_str().and_then(|v| v.parse().ok());
                                                    let close = row["close"].as_str().and_then(|v| v.parse().ok());
                                                    let volume = row["volume"].as_str().and_then(|v| v.parse().ok());
                                                    if let (Some(open), Some(high), Some(low), Some(close), Some(volume)) =
                                                        (open, high, low, close, volume)
                                                    {
                                                        let kline = Kline {
                                                            open_time: start,
                                                            close_time: row["end"].as_i64().unwrap_or(start + interval_ms),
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
                                                            exchange_type: ExchangeType::Bybit,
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
                        println!("🔄 Reconnecting Bybit WebSocket...");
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
        let ws_url = "wss://stream.bybit.com/v5/public/spot";
        let topic = format!("tickers.{}", symbol);
        let symbol = symbol.to_string();

        tokio::spawn(async move {
            loop {
                if signal_sender.receiver_count() == 0 {
                    return;
                }
                match tokio_tungstenite::connect_async(ws_url).await {
                    Ok((stream, _)) => {
                        let (mut write, mut read) = stream.split();
                        let payload = json!({"op":"subscribe","args":[topic]});
                        if write
                            .send(Message::Text(payload.to_string().into()))
                            .await
                            .is_err()
                        {
                            continue;
                        }

                        while let Some(message) = read.next().await {
                            match message {
                                Ok(Message::Text(text)) => {
                                    if let Ok(json_msg) = serde_json::from_str::<Value>(&text) {
                                        let Some(data) = json_msg.get("data") else {
                                            continue;
                                        };
                                        let bid =
                                            data["bid1Price"].as_str().and_then(|v| v.parse().ok());
                                        let ask =
                                            data["ask1Price"].as_str().and_then(|v| v.parse().ok());
                                        let bid_size = data["bid1Size"]
                                            .as_str()
                                            .and_then(|v| v.parse().ok())
                                            .unwrap_or(Decimal::ONE);
                                        let ask_size = data["ask1Size"]
                                            .as_str()
                                            .and_then(|v| v.parse().ok())
                                            .unwrap_or(Decimal::ONE);
                                        if let (Some(bid_price), Some(ask_price)) = (bid, ask) {
                                            // `send` returns Err iff there
                                            // are no live receivers — i.e.
                                            // the parent dropped quote_rx
                                            // and this task should exit.
                                            // Without this check the WS
                                            // stays open forever and every
                                            // parent restart leaks the old
                                            // socket until the FD table is
                                            // exhausted.
                                            if signal_sender
                                                .send(QuoteSignal {
                                                    symbol: symbol.clone(),
                                                    bid_price,
                                                    ask_price,
                                                    bid_size,
                                                    ask_size,
                                                    timestamp: chrono::Utc::now(),
                                                    exchange_type: ExchangeType::Bybit,
                                                })
                                                .is_err()
                                            {
                                                return;
                                            }
                                        }
                                    }
                                }
                                Ok(Message::Close(_)) | Err(_) => break,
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

    /// Collapse the whole symbol universe onto ONE combined socket instead of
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

        // One subscribe message carrying the whole universe: the `tickers.<SYM>`
        // topic per symbol in a single args array.
        let args: Vec<String> = exchange_symbols
            .iter()
            .map(|sym| format!("tickers.{}", sym))
            .collect();
        let subscribe_msg = json!({"op": "subscribe", "args": args}).to_string();

        // Bybit pushes {"topic":"tickers.<SYM>","type":"snapshot"|"delta","data":{...}}
        // with `symbol` and bid1Price/ask1Price/bid1Size/ask1Size inside `data`.
        // The frame symbol equals the venue-native symbol, so no translation.
        // NOTE: spot `delta` frames omit unchanged fields — if any of the four
        // price/size fields is missing we skip emitting (return empty) rather
        // than defaulting to 0, to avoid publishing a bogus zero quote.
        let parse = std::sync::Arc::new(|text: &str| -> Vec<ParsedQuote> {
            let Ok(json_msg) = serde_json::from_str::<Value>(text) else {
                return Vec::new();
            };
            // Ignore subscribe acks ({"op":"subscribe",...}/pong) and any frame
            // without a `data` object (no ticker payload).
            let Some(data) = json_msg.get("data") else {
                return Vec::new();
            };
            let Some(symbol) = data["symbol"].as_str() else {
                return Vec::new();
            };
            let bid_price = data["bid1Price"].as_str().and_then(|v| v.parse().ok());
            let ask_price = data["ask1Price"].as_str().and_then(|v| v.parse().ok());
            let bid_size = data["bid1Size"].as_str().and_then(|v| v.parse().ok());
            let ask_size = data["ask1Size"].as_str().and_then(|v| v.parse().ok());
            match (bid_price, ask_price, bid_size, ask_size) {
                (Some(bid_price), Some(ask_price), Some(bid_size), Some(ask_size)) => {
                    vec![ParsedQuote {
                        symbol: symbol.to_string(),
                        bid_price,
                        ask_price,
                        bid_size,
                        ask_size,
                    }]
                }
                _ => Vec::new(),
            }
        });

        start_combined_json_quotes(
            "wss://stream.bybit.com/v5/public/spot".to_string(),
            vec![subscribe_msg],
            WsKeepAlive::Text(r#"{"op":"ping"}"#.to_string()),
            Duration::from_secs(20),
            parse,
            signal_sender,
            ExchangeType::Bybit,
        );

        Ok(true)
    }

    async fn stop_kline_websocket(&self, _bot_id: Uuid) -> ExchangeResult<()> {
        Ok(())
    }
}
