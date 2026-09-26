use crate::exchanges::http_client::{
    build_low_latency_client, fmt_decimal_wire, parse_level_pairs,
};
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

/// Convert the canonical exchange symbol (`BTC/USDT`, the form Kraken WS v2
/// expects) into the altname Kraken's REST endpoints want (`XBTUSDT`).
/// Kraken still uses XBT for Bitcoin in REST queries while WS v2 accepts
/// the standard ticker.
fn kraken_rest_pair(symbol: &str) -> String {
    let cleaned = symbol.replace('/', "");
    if let Some(rest) = cleaned.strip_prefix("BTC") {
        format!("XBT{rest}")
    } else {
        cleaned
    }
}

/// Map Kraken's order status string into the trait enum. `closed` means
/// fully filled (Kraken doesn't distinguish partial fills via status -
/// `vol_exec` does that). `pending`/`open` stay as `New` so the polling
/// loop keeps waiting; `canceled`/`expired`/`rejected` are definitive.
fn parse_kraken_order_status(value: &str) -> OrderStatus {
    match value {
        "closed" => OrderStatus::Filled,
        "canceled" => OrderStatus::Canceled,
        "expired" => OrderStatus::Expired,
        "rejected" => OrderStatus::Rejected,
        // "pending" | "open" | unknown all stay as New so the
        // exchange_adapter polling loop keeps trying.
        _ => OrderStatus::New,
    }
}

pub struct KrakenExchange {
    client: Client,
    api_key: String,
    secret_key: String,
    base_url: String,
}

/// Kraken's REST envelope is `{ "error": [...], "result": {...} }`. A
/// non-empty `error` array means the call failed even when the HTTP status
/// was 200 - surface it as an Err instead of panicking on `result.as_object()`.
fn kraken_check_error(response: &Value) -> ExchangeResult<()> {
    if let Some(errors) = response.get("error").and_then(Value::as_array) {
        if !errors.is_empty() {
            let joined = errors
                .iter()
                .filter_map(|e| e.as_str())
                .collect::<Vec<_>>()
                .join(", ");
            return Err(format!("Kraken error: {joined}").into());
        }
    }
    Ok(())
}

impl KrakenExchange {
    pub fn new(api_key: String, secret_key: String) -> Self {
        Self {
            client: build_low_latency_client(),
            api_key,
            secret_key,
            base_url: "https://api.kraken.com".to_string(),
        }
    }

    fn generate_signature(&self, urlpath: &str, data: &str, nonce: &str) -> String {
        use base64::{Engine as _, engine::general_purpose};
        use hmac::{Hmac, Mac};
        use sha2::{Digest, Sha256, Sha512};

        let postdata = format!("nonce={}&{}", nonce, data);
        let encoded = format!("{}{}", nonce, postdata);
        let hash = Sha256::digest(encoded.as_bytes());

        let hmac_data = [urlpath.as_bytes(), &hash].concat();
        let secret = general_purpose::STANDARD.decode(&self.secret_key).unwrap();

        type HmacSha512 = Hmac<Sha512>;
        let mut mac = HmacSha512::new_from_slice(&secret).unwrap();
        mac.update(&hmac_data);
        general_purpose::STANDARD.encode(mac.finalize().into_bytes())
    }
}

#[async_trait]
impl Exchange for KrakenExchange {
    fn get_type(&self) -> ExchangeType {
        ExchangeType::Kraken
    }

    /// Kraken's listing, in the `BTC/USDT` form the rest of the bot uses.
    ///
    /// `result` is keyed by Kraken's internal pair name (`XXBTZUSD`,
    /// `SOLUSD`), which matches nothing the caller configures. Each entry also
    /// carries `wsname` - `XBT/USDT`, `SOL/USDT` - which is the WS v2 form and
    /// exactly what venue configs bind. Returning the keys instead meant the
    /// startup listing matched none of the configured pairs, so the "not even
    /// its own BTC/ETH symbol" guard concluded symbol-format mismatch and kept
    /// all 120 pairs; every one then failed per-pair with `EQuery:Unknown asset
    /// pair`. Kraken lists far fewer USDT alt markets than the big venues, so
    /// the pruning this enables is the point, not a loss.
    async fn get_symbols(&self) -> ExchangeResult<Vec<String>> {
        let url = format!("{}/0/public/AssetPairs", self.base_url);
        let response: Value = self.client.get(&url).send().await?.json().await?;
        kraken_check_error(&response)?;

        let symbols = response["result"]
            .as_object()
            .map(|map| {
                map.iter()
                    .filter_map(|(key, entry)| {
                        let name = entry
                            .get("wsname")
                            .and_then(Value::as_str)
                            .map(str::to_string)
                            .unwrap_or_else(|| key.clone());
                        // Kraken still spells Bitcoin XBT; callers say BTC.
                        Some(match name.strip_prefix("XBT/") {
                            Some(quote) => format!("BTC/{quote}"),
                            None => name,
                        })
                    })
                    .collect()
            })
            .unwrap_or_default();

        Ok(symbols)
    }

    async fn get_market_data(&self, symbol: &str) -> ExchangeResult<MarketData> {
        let rest_pair = kraken_rest_pair(symbol);
        let url = format!("{}/0/public/Ticker?pair={}", self.base_url, rest_pair);
        let response: Value = self.client.get(&url).send().await?.json().await?;

        // Kraken keys `result` by altname (e.g. `XXBTZUSD` for XBT/USD), not
        // necessarily by the requested pair. `Ticker` always returns exactly
        // one entry, so take the first value to avoid misses on prefix drift.
        let data = response
            .get("result")
            .and_then(Value::as_object)
            .and_then(|map| map.values().next())
            .ok_or_else(|| {
                format!("kraken ticker missing entry for {symbol} (rest_pair={rest_pair})")
            })?;

        let pick = |path: &str, idx: usize| -> ExchangeResult<Decimal> {
            let raw = data
                .get(path)
                .and_then(|node| node.get(idx))
                .and_then(Value::as_str)
                .ok_or_else(|| format!("kraken ticker missing field {path}[{idx}] for {symbol}"))?;
            Ok(raw.parse()?)
        };

        Ok(MarketData {
            symbol: symbol.to_string(),
            price: pick("c", 0)?,
            bid_price: pick("b", 0)?,
            ask_price: pick("a", 0)?,
            volume: pick("v", 1)?,
            timestamp: chrono::Utc::now(),
        })
    }

    fn supports_order_book(&self) -> bool {
        true
    }

    async fn get_order_book(&self, symbol: &str, depth: u32) -> ExchangeResult<OrderBookData> {
        let rest_pair = kraken_rest_pair(symbol);
        let url = format!(
            "{}/0/public/Depth?pair={}&count={}",
            self.base_url, rest_pair, depth
        );
        let response: Value = self.client.get(&url).send().await?.json().await?;
        kraken_check_error(&response)?;
        // Kraken keys result by altname, which can drift from the requested pair, so
        // take the single returned entry. parse_level_pairs ignores the trailing timestamp.
        let book = response
            .get("result")
            .and_then(Value::as_object)
            .and_then(|map| map.values().next())
            .ok_or_else(|| {
                format!("kraken Depth: no entry for {symbol} (rest_pair={rest_pair})")
            })?;
        let bids = parse_level_pairs(&book["bids"]);
        let asks = parse_level_pairs(&book["asks"]);
        if bids.is_empty() && asks.is_empty() {
            return Err(format!("kraken Depth {symbol}: empty/invalid book").into());
        }
        Ok(OrderBookData {
            symbol: symbol.to_string(),
            bids,
            asks,
        })
    }

    async fn get_symbol_filters(
        &self,
        symbol: &str,
    ) -> ExchangeResult<crate::venue_filters::SymbolFilters> {
        let rest_pair = kraken_rest_pair(symbol);
        let url = format!("{}/0/public/AssetPairs?pair={}", self.base_url, rest_pair);
        let response: Value = self.client.get(&url).send().await?.json().await?;
        kraken_check_error(&response)?;

        // Kraken keys result by altname (e.g. XBTUSDT), which can drift from the
        // requested pair, so take the single entry rather than indexing by rest_pair.
        let pair = response
            .get("result")
            .and_then(Value::as_object)
            .and_then(|map| map.values().next())
            .ok_or_else(|| {
                format!("kraken AssetPairs: no entry for {symbol} (rest_pair={rest_pair})")
            })?;

        // Kraken reports decimal-place counts directly as integers, so they
        // map straight onto our scales without `step_to_scale`.
        let price_scale = pair
            .get("pair_decimals")
            .and_then(Value::as_u64)
            .ok_or_else(|| format!("kraken AssetPairs: missing pair_decimals for {symbol}"))?
            as u32;
        let quantity_scale = pair
            .get("lot_decimals")
            .and_then(Value::as_u64)
            .ok_or_else(|| format!("kraken AssetPairs: missing lot_decimals for {symbol}"))?
            as u32;

        // `ordermin` (base qty) and `costmin` (quote notional) are strings and
        // optional across pairs - parse softly into `None` on absence.
        let min_qty = pair
            .get("ordermin")
            .and_then(Value::as_str)
            .and_then(|s| s.parse::<Decimal>().ok());
        let min_notional = pair
            .get("costmin")
            .and_then(Value::as_str)
            .and_then(|s| s.parse::<Decimal>().ok());

        Ok(crate::venue_filters::SymbolFilters {
            quantity_scale,
            price_scale,
            min_notional,
            min_qty,
        })
    }

    async fn place_order(&self, order: OrderRequest) -> ExchangeResult<OrderResponse> {
        let nonce = chrono::Utc::now()
            .timestamp_nanos_opt()
            .unwrap_or(0)
            .to_string();
        let urlpath = "/0/private/AddOrder";

        let mut params = HashMap::new();
        let rest_pair = kraken_rest_pair(&order.symbol);
        params.insert("pair", rest_pair.as_str());
        params.insert(
            "type",
            match order.side {
                OrderSide::Buy => "buy",
                OrderSide::Sell => "sell",
            },
        );
        params.insert(
            "ordertype",
            match order.order_type {
                OrderType::Market => "market",
                OrderType::Limit => "limit",
                _ => "market",
            },
        );
        let volume_str = fmt_decimal_wire(order.quantity);
        params.insert("volume", &volume_str);

        let price_str = order.price.map(fmt_decimal_wire);
        if let Some(ref price) = price_str {
            params.insert("price", price);
        }

        let data = params
            .iter()
            .map(|(k, v)| format!("{}={}", k, v))
            .collect::<Vec<_>>()
            .join("&");

        let signature = self.generate_signature(urlpath, &data, &nonce);

        let mut form_params = params.clone();
        form_params.insert("nonce", &nonce);

        let url = format!("{}{}", self.base_url, urlpath);
        let response = self
            .client
            .post(&url)
            .header("API-Key", &self.api_key)
            .header("API-Sign", signature)
            .form(&form_params)
            .send()
            .await?;

        let json: Value = response.json().await?;
        kraken_check_error(&json)?;

        let txid = json["result"]["txid"][0]
            .as_str()
            .ok_or("Kraken place_order: missing txid")?;

        Ok(OrderResponse {
            id: txid.to_string(),
            symbol: order.symbol,
            side: order.side,
            quantity: order.quantity,
            filled_quantity: Decimal::ZERO,
            price: order.price.unwrap_or(Decimal::ZERO),
            status: OrderStatus::New,
            created_at: chrono::Utc::now(),
        })
    }

    async fn cancel_order(&self, _symbol: &str, order_id: &str) -> ExchangeResult<()> {
        let nonce = chrono::Utc::now()
            .timestamp_nanos_opt()
            .unwrap_or(0)
            .to_string();
        let urlpath = "/0/private/CancelOrder";
        let data = format!("txid={}", order_id);
        let signature = self.generate_signature(urlpath, &data, &nonce);

        let mut params = HashMap::new();
        params.insert("nonce", nonce.as_str());
        params.insert("txid", order_id);

        let url = format!("{}{}", self.base_url, urlpath);
        let response: Value = self
            .client
            .post(&url)
            .header("API-Key", &self.api_key)
            .header("API-Sign", signature)
            .form(&params)
            .send()
            .await?
            .json()
            .await?;
        kraken_check_error(&response)?;

        Ok(())
    }

    async fn get_order(&self, _symbol: &str, order_id: &str) -> ExchangeResult<OrderResponse> {
        let nonce = chrono::Utc::now()
            .timestamp_nanos_opt()
            .unwrap_or(0)
            .to_string();
        let urlpath = "/0/private/QueryOrders";
        let data = format!("txid={}", order_id);
        let signature = self.generate_signature(urlpath, &data, &nonce);

        let mut params = HashMap::new();
        params.insert("nonce", nonce.as_str());
        params.insert("txid", order_id);

        let url = format!("{}{}", self.base_url, urlpath);
        let response = self
            .client
            .post(&url)
            .header("API-Key", &self.api_key)
            .header("API-Sign", signature)
            .form(&params)
            .send()
            .await?;

        let json: Value = response.json().await?;
        kraken_check_error(&json)?;
        let order_data = &json["result"][order_id];
        if order_data.is_null() {
            return Err(format!("Kraken get_order: order {order_id} not found").into());
        }

        Ok(OrderResponse {
            id: order_id.to_string(),
            symbol: order_data["descr"]["pair"]
                .as_str()
                .unwrap_or_default()
                .to_string(),
            side: if order_data["descr"]["type"].as_str() == Some("buy") {
                OrderSide::Buy
            } else {
                OrderSide::Sell
            },
            quantity: order_data["vol"]
                .as_str()
                .and_then(|s| s.parse().ok())
                .unwrap_or(Decimal::ZERO),
            filled_quantity: order_data["vol_exec"]
                .as_str()
                .and_then(|s| s.parse().ok())
                .unwrap_or(Decimal::ZERO),
            price: order_data["price"]
                .as_str()
                .and_then(|s| s.parse().ok())
                .unwrap_or(Decimal::ZERO),
            // See parse_kraken_order_status. exchange_adapter's polling loop
            // needs the actual venue status, not a hardcoded `New`.
            status: parse_kraken_order_status(order_data["status"].as_str().unwrap_or("")),
            created_at: chrono::Utc::now(),
        })
    }

    async fn get_balances(&self) -> ExchangeResult<Vec<AccountBalance>> {
        let nonce = chrono::Utc::now()
            .timestamp_nanos_opt()
            .unwrap_or(0)
            .to_string();
        let urlpath = "/0/private/Balance";
        let data = "";
        let signature = self.generate_signature(urlpath, data, &nonce);

        let mut params = HashMap::new();
        params.insert("nonce", nonce.as_str());

        let url = format!("{}{}", self.base_url, urlpath);
        let response = self
            .client
            .post(&url)
            .header("API-Key", &self.api_key)
            .header("API-Sign", signature)
            .form(&params)
            .send()
            .await?;

        let json: Value = response.json().await?;
        kraken_check_error(&json)?;

        // `result` is an object on success but absent / `[]` on some errors;
        // default to empty so an authenticated-but-empty wallet doesn't panic.
        let balances = json["result"]
            .as_object()
            .map(|map| {
                map.iter()
                    .map(|(asset, balance)| AccountBalance {
                        asset: asset.clone(),
                        free: balance
                            .as_str()
                            .and_then(|s| s.parse().ok())
                            .unwrap_or(Decimal::ZERO),
                        locked: Decimal::ZERO,
                    })
                    .collect()
            })
            .unwrap_or_default();

        Ok(balances)
    }

    async fn get_positions(&self) -> ExchangeResult<Vec<Position>> {
        // Kraken spot doesn't have positions like futures
        Ok(vec![])
    }

    async fn set_leverage(&self, _symbol: &str, _leverage: u32) -> ExchangeResult<()> {
        Err("Leverage not supported in Kraken spot trading".into())
    }

    async fn get_klines(
        &self,
        symbol: &str,
        interval: &str,
        limit: Option<u32>,
    ) -> ExchangeResult<Vec<Kline>> {
        let interval_value = match interval {
            "1m" => "1",
            "5m" => "5",
            "15m" => "15",
            "30m" => "30",
            "1h" => "60",
            "4h" => "240",
            "1d" => "1440",
            _ => "60",
        };

        let url = format!(
            "{}/0/public/OHLC?pair={}&interval={}",
            self.base_url, symbol, interval_value
        );

        let response: Value = self.client.get(&url).send().await?.json().await?;
        kraken_check_error(&response)?;

        // Kraken keys the OHLC payload under the resolved pair, not necessarily
        // the requested one - fall back to the first array entry under
        // `result` so we don't panic on prefix drift (XBTUSD vs XXBTZUSD).
        let data = response["result"][symbol]
            .as_array()
            .or_else(|| {
                response["result"]
                    .as_object()
                    .and_then(|map| map.values().find_map(|v| v.as_array()))
            })
            .ok_or("Kraken klines: missing result")?;
        let klines = data
            .iter()
            .take(limit.unwrap_or(500) as usize)
            .filter_map(|kline| {
                let k = kline.as_array()?;
                let open_time_secs = k.get(0)?.as_i64()?;
                Some(Kline {
                    open_time: open_time_secs * 1000,
                    open: k.get(1)?.as_str()?.parse().ok()?,
                    high: k.get(2)?.as_str()?.parse().ok()?,
                    low: k.get(3)?.as_str()?.parse().ok()?,
                    close: k.get(4)?.as_str()?.parse().ok()?,
                    volume: k.get(6)?.as_str()?.parse().ok()?,
                    close_time: (open_time_secs + 60) * 1000,
                })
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
        let ws_url = "wss://ws.kraken.com/v2";

        println!(
            "🔗 Starting Kraken WebSocket v2 for {} on {} (bot: {})",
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
                        println!("Connected to Kraken WebSocket v2");
                        let (mut write, mut read) = ws_stream.split();

                        let subscribe_msg = json!({
                            "method": "subscribe",
                            "params": {
                                "channel": "ohlc",
                                "symbol": [symbol.clone()],
                                "interval": 1
                            }
                        });

                        if let Err(e) = write
                            .send(Message::Text(subscribe_msg.to_string().into()))
                            .await
                        {
                            println!("Failed to subscribe: {}", e);
                            pacer.session_ended(connected_at).await;
                            continue;
                        }

                        let mut ping_interval =
                            tokio::time::interval(tokio::time::Duration::from_secs(50));

                        loop {
                            tokio::select! {
                                msg = read.next() => {
                                    match msg {
                                        Some(Ok(Message::Text(text))) => {
                                            if let Ok(json) = serde_json::from_str::<serde_json::Value>(&text) {
                                                if let Ok(kline) = parse_kraken_ohlc(&json) {
                                                let signal = WebSocketSignal {
                                                    bot_id,
                                                    symbol: symbol.clone(),
                                                    timeframe: timeframe.clone(),
                                                    kline,
                                                    exchange_type: ExchangeType::Kraken,
                                                };

                                                if signal_sender.send(signal).is_err() {
                                                    println!("Signal sender closed for bot {}", bot_id);
                                                    return;
                                                }
                                                }
                                            }
                                        }
                                        Some(Ok(Message::Pong(_))) => {
                                            println!("📡 Kraken pong received");
                                        }
                                        Some(Ok(Message::Close(_))) => {
                                            println!("🔌 Kraken WebSocket closed by server");
                                            break;
                                        }
                                        Some(Err(e)) => {
                                            println!("Kraken WebSocket error: {}", e);
                                            break;
                                        }
                                        None => break,
                                        _ => {}
                                    }
                                }

                                _ = ping_interval.tick() => {
                                    if let Err(e) = send_ping(&mut write).await {
                                        println!("Failed to send ping: {}", e);
                                        break;
                                    }
                                }
                            }
                        }

                        println!("🔄 Reconnecting Kraken WebSocket...");
                        pacer.session_ended(connected_at).await;
                    }
                    Err(e) => {
                        println!("Failed to connect to Kraken WebSocket: {}", e);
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
        // Kraken v2 ticker entries carry `symbol`, so one connection
        // subscribed to the whole `symbol` array routes cleanly.
        fn parse(value: &Value) -> Option<ParsedQuote> {
            let entry = value.get("data")?.as_array()?.first()?;
            Some(ParsedQuote {
                symbol: entry.get("symbol")?.as_str()?.to_string(),
                bid_price: Decimal::from_f64(entry.get("bid")?.as_f64()?)?,
                ask_price: Decimal::from_f64(entry.get("ask")?.as_f64()?)?,
                bid_size: entry
                    .get("bid_qty")
                    .and_then(|v| v.as_f64())
                    .and_then(Decimal::from_f64)
                    .unwrap_or(Decimal::ONE),
                ask_size: entry
                    .get("ask_qty")
                    .and_then(|v| v.as_f64())
                    .and_then(Decimal::from_f64)
                    .unwrap_or(Decimal::ONE),
            })
        }
        let subscribe = vec![json!({
            "method": "subscribe",
            "params": { "channel": "ticker", "symbol": symbols }
        })];
        start_combined_json_quotes(
            "wss://ws.kraken.com/v2".to_string(),
            subscribe,
            WsKeepAlive::Frame {
                interval: std::time::Duration::from_secs(20),
            },
            ExchangeType::Kraken,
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
        let ws_url = "wss://ws.kraken.com/v2";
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
                            "method": "subscribe",
                            "params": {
                                "channel": "ticker",
                                "symbol": [symbol.clone()]
                            }
                        });

                        if write
                            .send(Message::Text(subscribe_msg.to_string().into()))
                            .await
                            .is_err()
                        {
                            pacer.session_ended(connected_at).await;
                            continue;
                        }

                        while let Some(message) = read.next().await {
                            match message {
                                Ok(Message::Text(text)) => {
                                    if let Ok(json_msg) = serde_json::from_str::<Value>(&text) {
                                        let Some(data) =
                                            json_msg.get("data").and_then(|value| value.as_array())
                                        else {
                                            pacer.session_ended(connected_at).await;
                                            continue;
                                        };
                                        let Some(entry) = data.first() else {
                                            pacer.session_ended(connected_at).await;
                                            continue;
                                        };

                                        let bid_price = entry
                                            .get("bid")
                                            .and_then(|value| value.as_f64())
                                            .and_then(Decimal::from_f64);
                                        let ask_price = entry
                                            .get("ask")
                                            .and_then(|value| value.as_f64())
                                            .and_then(Decimal::from_f64);
                                        let bid_size = entry
                                            .get("bid_qty")
                                            .and_then(|value| value.as_f64())
                                            .and_then(Decimal::from_f64)
                                            .unwrap_or(Decimal::ONE);
                                        let ask_size = entry
                                            .get("ask_qty")
                                            .and_then(|value| value.as_f64())
                                            .and_then(Decimal::from_f64)
                                            .unwrap_or(Decimal::ONE);

                                        if let (Some(bid_price), Some(ask_price)) =
                                            (bid_price, ask_price)
                                        {
                                            let signal = QuoteSignal {
                                                symbol: symbol.clone(),
                                                bid_price,
                                                ask_price,
                                                bid_size,
                                                ask_size,
                                                timestamp: chrono::Utc::now(),
                                                exchange_type: ExchangeType::Kraken,
                                            };

                                            if signal_sender.send(signal).is_err() {
                                                return;
                                            }
                                        }
                                    }
                                }
                                Ok(Message::Close(_)) | Err(_) => break,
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
        println!("Stopping Kraken WebSocket for bot {}", bot_id);
        Ok(())
    }
}
