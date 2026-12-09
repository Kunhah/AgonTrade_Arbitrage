//! Solana Perps: perpetual futures on Pacifica, an order-book exchange on
//! Solana. Shown as "Solana Perps"; `pacifica` is the id used in data and
//! config. The funding screener reads this venue through
//! `market_universe`; this adapter is what places orders on it.
//!
//! Every write is a JSON body signed with Ed25519 and POSTed to the REST API.
//! Credentials are the same pair the trading bot stores:
//!
//! - `api_key`    = the user's Solana wallet address (the account traded)
//! - `secret_key` = the bound agent's secret key (signs orders)
//!
//! The agent key is not the wallet's key. The venue's API also accepts an
//! agent signature on a withdrawal request, which pays USDC back to the
//! account's own wallet and nowhere else; this adapter never calls it.
//!
//! Rate limit: 100 credits per minute without an API config key (a read costs
//! 1, a funding-history read about 10). Quotes are polled per symbol, so keep
//! a profile to a few symbols or set `PACIFICA_API_CONFIG_KEY`.
//!
//! API reference: docs.pacifica.fi/api-documentation (read 2026-12-08).

use crate::exchanges::http_client::{build_low_latency_client, build_patient_client};
use crate::exchanges::traits::*;
use async_trait::async_trait;
use ed25519_dalek::{Signer, SigningKey};
use reqwest::Client;
use rust_decimal::{Decimal, RoundingStrategy};
use serde_json::{Map, Value, json};
use std::collections::HashMap;
use std::str::FromStr;
use std::sync::{Mutex, OnceLock};
use std::time::{Duration, Instant};
use tokio::sync::broadcast;
use uuid::Uuid;

const MAINNET_API: &str = "https://api.pacifica.fi/api/v1";
const TESTNET_API: &str = "https://test-api.pacifica.fi/api/v1";
/// The name shown to people. Errors reach the operator, so they use this.
const NAME: &str = "Solana Perps";
/// How far through the book a market order may fill, in percent.
const MARKET_SLIPPAGE_PERCENT: &str = "2";
/// How long a signed request stays valid, in milliseconds (the venue's default).
const EXPIRY_WINDOW_MS: u64 = 30_000;
const MARKETS_TTL: Duration = Duration::from_secs(300);
/// Optional API config key (`PF-API-KEY`), which raises the request quota.
const CONFIG_KEY_ENV: &str = "PACIFICA_API_CONFIG_KEY";

#[derive(Debug, Clone)]
struct Market {
    symbol: String,
    tick_size: Decimal,
    lot_size: Decimal,
    max_leverage: u32,
    min_order_usd: Decimal,
}

/// Process-global market list keyed by API host, shared by every instance.
fn markets_cache() -> &'static Mutex<HashMap<&'static str, (Instant, Vec<Market>)>> {
    static CACHE: OnceLock<Mutex<HashMap<&'static str, (Instant, Vec<Market>)>>> = OnceLock::new();
    CACHE.get_or_init(|| Mutex::new(HashMap::new()))
}

/// Map a pair (`BTCUSDT`, `BTC/USDC`, `1000PEPE-USDT`) to the venue's market
/// name (`BTC`, `kPEPE`). Every perp is USDC-margined and named by its base;
/// 1000x memecoins carry a `k` prefix. A name with no separator and no
/// stablecoin suffix (`EURUSD`, `SP500`) is already a market name.
pub fn market_for_symbol(symbol: &str) -> String {
    let raw = symbol.trim();
    let base = match raw.split_once(['/', '-', '_']) {
        Some((base, quote)) if !base.is_empty() && !quote.is_empty() => base,
        _ => {
            let upper = raw.to_ascii_uppercase();
            match ["USDT", "USDC"].iter().find(|q| upper.len() > q.len() && upper.ends_with(**q)) {
                Some(q) => &raw[..raw.len() - q.len()],
                None => raw,
            }
        }
    };
    match base.strip_prefix("1000") {
        Some(rest) if !rest.is_empty() => format!("k{rest}"),
        _ => base.to_string(),
    }
}

/// Plain decimal, no trailing zeros, no exponent.
fn to_wire(value: Decimal) -> String {
    let s = value.normalize().to_string();
    if s == "-0" { "0".to_string() } else { s }
}

/// Round to a whole multiple of `step`: the venue rejects anything else.
fn round_to_step(value: Decimal, step: Decimal, strategy: RoundingStrategy) -> Decimal {
    if step <= Decimal::ZERO {
        return value;
    }
    ((value / step).round_dp_with_strategy(0, strategy) * step).normalize()
}

/// The exact text that gets signed: keys sorted at every level, no spaces,
/// non-ASCII escaped. It must match the venue's own serialisation byte for
/// byte, or the signature does not verify.
fn canonical_json(value: &Value, out: &mut String) {
    match value {
        Value::Object(map) => {
            let mut keys: Vec<&String> = map.keys().collect();
            keys.sort();
            out.push('{');
            for (i, key) in keys.into_iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                write_json_string(key, out);
                out.push(':');
                canonical_json(&map[key], out);
            }
            out.push('}');
        }
        Value::Array(items) => {
            out.push('[');
            for (i, item) in items.iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                canonical_json(item, out);
            }
            out.push(']');
        }
        Value::String(s) => write_json_string(s, out),
        other => out.push_str(&other.to_string()),
    }
}

fn write_json_string(s: &str, out: &mut String) {
    out.push('"');
    for c in s.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if c.is_ascii() && !c.is_ascii_control() => out.push(c),
            c => {
                let mut units = [0u16; 2];
                for unit in c.encode_utf16(&mut units) {
                    out.push_str(&format!("\\u{unit:04x}"));
                }
            }
        }
    }
    out.push('"');
}

/// The message to sign for one operation: the header fields with the payload
/// under `data`.
fn signing_message(op_type: &str, timestamp: u64, expiry_window: u64, payload: &Value) -> String {
    let message = json!({
        "timestamp": timestamp,
        "expiry_window": expiry_window,
        "type": op_type,
        "data": payload,
    });
    let mut out = String::new();
    canonical_json(&message, &mut out);
    out
}

fn address_of(key: &SigningKey) -> String {
    bs58::encode(key.verifying_key().to_bytes()).into_string()
}

/// The request body: the payload's own fields next to the account, the agent
/// wallet and the signature (the `data` wrapper is only for signing).
fn signed_body(account: &str, agent: &SigningKey, op_type: &str, timestamp: u64, payload: &Value) -> Value {
    let message = signing_message(op_type, timestamp, EXPIRY_WINDOW_MS, payload);
    let signature = agent.sign(message.as_bytes());
    let mut body = Map::new();
    body.insert("account".into(), json!(account));
    body.insert("agent_wallet".into(), json!(address_of(agent)));
    body.insert("signature".into(), json!(bs58::encode(signature.to_bytes()).into_string()));
    body.insert("timestamp".into(), json!(timestamp));
    body.insert("expiry_window".into(), json!(EXPIRY_WINDOW_MS));
    if let Value::Object(fields) = payload {
        for (key, value) in fields {
            body.insert(key.clone(), value.clone());
        }
    }
    Value::Object(body)
}

/// Read an agent secret in either Solana format: the base58 64-byte string or
/// the JSON array of 64 bytes (secret half, then public half).
fn parse_agent_key(raw: &str) -> ExchangeResult<SigningKey> {
    let trimmed = raw.trim();
    let bytes: Vec<u8> = if trimmed.starts_with('[') {
        serde_json::from_str(trimmed).map_err(|_| format!("invalid {NAME} agent key"))?
    } else {
        bs58::decode(trimmed).into_vec().map_err(|_| format!("invalid {NAME} agent key"))?
    };
    let pair: [u8; 64] = bytes.try_into().map_err(|_| format!("invalid {NAME} agent key"))?;
    SigningKey::from_keypair_bytes(&pair).map_err(|_| format!("invalid {NAME} agent key").into())
}

/// Names for the venue's business-rule codes (HTTP 422) an operator can act on.
fn business_error(code: i64) -> Option<&'static str> {
    Some(match code {
        1 => "this wallet has no account on the venue yet: deposit first",
        4 | 16 => "price is not a multiple of the tick size",
        5 => "insufficient balance",
        6 => "order not found",
        7 => "order is below the minimum size",
        8 => "order is above the maximum size",
        11 => "leverage not allowed for this market",
        23 => "there is no position to reduce",
        25 => "no reasonable price in the book",
        28 => "order would be liquidated immediately",
        30 => "price is too far from the mark price",
        38 => "trading is disabled for this market",
        41 => "the market's open-interest limit is reached",
        _ => return None,
    })
}

fn dec(v: &Value) -> Decimal {
    match v {
        Value::String(s) => Decimal::from_str(s).unwrap_or_default(),
        Value::Number(n) => Decimal::from_str(&n.to_string()).unwrap_or_default(),
        _ => Decimal::ZERO,
    }
}

fn side_of(v: &Value) -> OrderSide {
    if v == "bid" { OrderSide::Buy } else { OrderSide::Sell }
}

fn status_of(status: &str, filled: Decimal) -> OrderStatus {
    match status {
        "open" if filled > Decimal::ZERO => OrderStatus::PartiallyFilled,
        "open" => OrderStatus::New,
        "partially_filled" => OrderStatus::PartiallyFilled,
        "filled" => OrderStatus::Filled,
        "rejected" => OrderStatus::Rejected,
        _ => OrderStatus::Canceled,
    }
}

/// One order from its event list (`orders/history_by_id`). The newest event
/// carries the status and the running filled amount; the fill price is the
/// average over the fill events, weighted by how much each one added.
fn order_from_events(symbol: &str, events: &[Value]) -> Option<OrderResponse> {
    let mut events: Vec<&Value> = events.iter().collect();
    events.sort_by_key(|e| e["history_id"].as_i64().unwrap_or(0));
    let last = *events.last()?;
    let first = events[0];
    let filled = dec(&last["filled_amount"]);
    let (mut cost, mut counted, mut prev, mut last_fill_px) =
        (Decimal::ZERO, Decimal::ZERO, Decimal::ZERO, None);
    for e in &events {
        if !e["event_type"].as_str().unwrap_or("").starts_with("fulfill") {
            continue;
        }
        let px = dec(&e["price"]);
        let running = dec(&e["filled_amount"]);
        let added = running - prev;
        if added > Decimal::ZERO && px > Decimal::ZERO {
            cost += added * px;
            counted += added;
        }
        prev = prev.max(running);
        last_fill_px = Some(px);
    }
    let price = if counted > Decimal::ZERO {
        // An average over several fills; keep it to a storable precision.
        (cost / counted).round_dp(8)
    } else {
        last_fill_px.unwrap_or_else(|| dec(&first["price"]))
    };
    let created = events.iter().filter_map(|e| e["created_at"].as_i64()).min().unwrap_or(0);
    Some(OrderResponse {
        id: last["order_id"].as_i64().map(|o| o.to_string()).unwrap_or_default(),
        symbol: symbol.to_string(),
        side: side_of(&last["side"]),
        quantity: dec(&last["initial_amount"]),
        filled_quantity: filled,
        price,
        status: status_of(last["order_status"].as_str().unwrap_or(""), filled),
        created_at: chrono::DateTime::from_timestamp_millis(created).unwrap_or_else(chrono::Utc::now),
    })
}

fn parse_markets(info: &Value) -> Vec<Market> {
    info["data"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|m| m["instrument_type"].as_str().unwrap_or("perpetual") == "perpetual")
        .filter_map(|m| {
            Some(Market {
                symbol: m["symbol"].as_str()?.to_string(),
                tick_size: dec(&m["tick_size"]),
                lot_size: dec(&m["lot_size"]),
                max_leverage: m["max_leverage"].as_u64().unwrap_or(1) as u32,
                min_order_usd: dec(&m["min_order_size"]),
            })
        })
        .filter(|m| m.tick_size > Decimal::ZERO && m.lot_size > Decimal::ZERO)
        .collect()
}

/// `(price, size)` levels of one side of a `book` response, best first.
fn parse_book_side(book: &Value, side: usize, depth: usize) -> Vec<(Decimal, Decimal)> {
    book["data"]["l"][side]
        .as_array()
        .into_iter()
        .flatten()
        .map(|level| (dec(&level["p"]), dec(&level["a"])))
        .filter(|(px, size)| *px > Decimal::ZERO && *size > Decimal::ZERO)
        .take(depth)
        .collect()
}

fn kline_from_candle(c: &Value) -> Option<Kline> {
    Some(Kline {
        open_time: c["t"].as_i64()?,
        open: Decimal::from_str(c["o"].as_str()?).ok()?,
        high: Decimal::from_str(c["h"].as_str()?).ok()?,
        low: Decimal::from_str(c["l"].as_str()?).ok()?,
        close: Decimal::from_str(c["c"].as_str()?).ok()?,
        volume: Decimal::from_str(c["v"].as_str()?).ok()?,
        close_time: c["T"].as_i64()?,
    })
}

fn interval_ms(interval: &str) -> Option<i64> {
    let (num, unit) = interval.split_at(interval.len().checked_sub(1)?);
    let n: i64 = num.parse().ok()?;
    let unit_ms = match unit {
        "m" => 60_000,
        "h" => 3_600_000,
        "d" => 86_400_000,
        "w" => 604_800_000,
        _ => return None,
    };
    Some(n * unit_ms)
}

pub struct PacificaExchange {
    client: Client,
    /// The account being traded: the user's wallet address.
    account: String,
    /// Agent key that signs orders. `None` for public-data-only instances.
    agent: Option<SigningKey>,
    is_mainnet: bool,
}

impl PacificaExchange {
    /// `account_address` is the user's wallet; `agent_secret_key` the bound
    /// agent's secret. Either may be empty for public market-data use.
    pub fn new(account_address: String, agent_secret_key: String, is_testnet: bool) -> ExchangeResult<Self> {
        let account = account_address.trim().to_string();
        let agent = match agent_secret_key.trim() {
            "" | "dummy" => None,
            key => Some(parse_agent_key(key)?),
        };
        if let Some(agent) = &agent {
            // A key whose address IS the account is the user's own wallet key.
            // Refuse it: only agent keys are held.
            if address_of(agent) == account {
                return Err(format!("Refusing a wallet key for {NAME}: bind an agent wallet instead").into());
            }
        }
        // The test network's server is slower to connect to than the fast
        // client's 500 ms budget allows (measured 2026-12-08), so it gets the
        // patient client. Nothing latency-sensitive runs on the test network.
        let client = if is_testnet { build_patient_client() } else { build_low_latency_client() };
        Ok(Self { client, account, agent, is_mainnet: !is_testnet })
    }

    fn api(&self) -> &'static str {
        if self.is_mainnet { MAINNET_API } else { TESTNET_API }
    }

    fn with_config_key(&self, request: reqwest::RequestBuilder) -> reqwest::RequestBuilder {
        match std::env::var(CONFIG_KEY_ENV) {
            Ok(key) if !key.trim().is_empty() => request.header("PF-API-KEY", key.trim()),
            _ => request,
        }
    }

    /// Turn a response into its JSON, or into an error a person can read.
    async fn read(&self, what: &str, resp: reqwest::Response) -> ExchangeResult<Value> {
        let status = resp.status();
        let text = resp.text().await?;
        let body: Value = serde_json::from_str(&text).unwrap_or(Value::Null);
        if status.is_success() && body["success"] != json!(false) {
            return Ok(body);
        }
        let reason = match (status.as_u16(), body["code"].as_i64().and_then(business_error)) {
            (422, Some(name)) => name.to_string(),
            (429, _) => "too many requests, try again in a minute".to_string(),
            _ => body["error"]
                .as_str()
                .map(str::to_string)
                .unwrap_or_else(|| text.chars().take(200).collect()),
        };
        Err(format!("{NAME} {what} failed ({status}): {reason}").into())
    }

    async fn get(&self, path: &str) -> ExchangeResult<Value> {
        let request = self.with_config_key(self.client.get(format!("{}{path}", self.api())));
        self.read(path.split('?').next().unwrap_or(path), request.send().await?).await
    }

    /// Sign one operation with the agent key and POST it.
    async fn post_signed(&self, path: &str, op_type: &str, payload: Value) -> ExchangeResult<Value> {
        let agent = self
            .agent
            .as_ref()
            .ok_or_else(|| format!("{NAME} agent key not configured for this account"))?;
        let timestamp = chrono::Utc::now().timestamp_millis() as u64;
        let body = signed_body(&self.account, agent, op_type, timestamp, &payload);
        let request = self.with_config_key(self.client.post(format!("{}{path}", self.api()))).json(&body);
        self.read(op_type, request.send().await?).await
    }

    async fn markets(&self) -> ExchangeResult<Vec<Market>> {
        let host = self.api();
        if let Some((at, markets)) = markets_cache().lock().unwrap_or_else(|e| e.into_inner()).get(host)
            && at.elapsed() < MARKETS_TTL
        {
            return Ok(markets.clone());
        }
        let markets = parse_markets(&self.get("/info").await?);
        if markets.is_empty() {
            return Err(format!("{NAME} returned no markets").into());
        }
        markets_cache()
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(host, (Instant::now(), markets.clone()));
        Ok(markets)
    }

    async fn market(&self, symbol: &str) -> ExchangeResult<Market> {
        let name = market_for_symbol(symbol);
        self.markets()
            .await?
            .into_iter()
            .find(|m| m.symbol.eq_ignore_ascii_case(&name))
            .ok_or_else(|| format!("{name} is not listed on {NAME}").into())
    }

    async fn price_row(&self, market: &str) -> ExchangeResult<Value> {
        let prices = self.get("/info/prices").await?;
        prices["data"]
            .as_array()
            .into_iter()
            .flatten()
            .find(|p| p["symbol"] == market)
            .cloned()
            .ok_or_else(|| format!("no {NAME} price for {market}").into())
    }

    async fn has_position(&self, market: &str) -> bool {
        match self.get(&format!("/positions?account={}", self.account)).await {
            Ok(v) => v["data"]
                .as_array()
                .into_iter()
                .flatten()
                .any(|p| p["symbol"] == market && dec(&p["amount"]) > Decimal::ZERO),
            Err(_) => false,
        }
    }
}

#[async_trait]
impl Exchange for PacificaExchange {
    fn get_type(&self) -> ExchangeType {
        ExchangeType::Pacifica
    }

    async fn get_symbols(&self) -> ExchangeResult<Vec<String>> {
        let mut names: Vec<String> = self.markets().await?.into_iter().map(|m| m.symbol).collect();
        names.sort();
        Ok(names)
    }

    async fn get_symbol_filters(&self, symbol: &str) -> ExchangeResult<crate::venue_filters::SymbolFilters> {
        use crate::venue_filters::{SymbolFilters, step_to_scale};
        let market = self.market(symbol).await?;
        Ok(SymbolFilters {
            quantity_scale: step_to_scale(market.lot_size)
                .ok_or_else(|| format!("{NAME}: bad lot size for {}", market.symbol))?,
            price_scale: step_to_scale(market.tick_size)
                .ok_or_else(|| format!("{NAME}: bad tick size for {}", market.symbol))?,
            min_notional: Some(market.min_order_usd),
            min_qty: Some(market.lot_size),
        })
    }

    async fn get_market_data(&self, symbol: &str) -> ExchangeResult<MarketData> {
        let book = self.get_order_book(symbol, 1).await?;
        match (book.bids.first(), book.asks.first()) {
            (Some((bid, _)), Some((ask, _))) if ask >= bid => Ok(MarketData {
                symbol: symbol.to_string(),
                price: (*bid + *ask) / Decimal::TWO,
                bid_price: *bid,
                ask_price: *ask,
                volume: Decimal::ZERO,
                timestamp: chrono::Utc::now(),
            }),
            _ => Err(format!("empty {NAME} book for {symbol}").into()),
        }
    }

    async fn get_order_book(&self, symbol: &str, depth: u32) -> ExchangeResult<OrderBookData> {
        let market = self.market(symbol).await?;
        let book = self.get(&format!("/book?symbol={}", market.symbol)).await?;
        let depth = depth.max(1) as usize;
        Ok(OrderBookData {
            symbol: symbol.to_string(),
            bids: parse_book_side(&book, 0, depth),
            asks: parse_book_side(&book, 1, depth),
        })
    }

    fn supports_order_book(&self) -> bool {
        true
    }

    async fn place_order(&self, order: OrderRequest) -> ExchangeResult<OrderResponse> {
        let market = self.market(&order.symbol).await?;
        let is_buy = matches!(order.side, OrderSide::Buy);
        let amount = round_to_step(order.quantity, market.lot_size, RoundingStrategy::ToZero);
        if amount <= Decimal::ZERO {
            return Err(format!(
                "order size {} rounds to zero at {}'s lot size {}",
                order.quantity, market.symbol, market.lot_size
            )
            .into());
        }
        let tick = |px: Decimal| round_to_step(px, market.tick_size, RoundingStrategy::MidpointNearestEven);
        let side = if is_buy { "bid" } else { "ask" };

        // Leverage first. The venue refuses to lower it while a position is
        // open; that must not block the order that closes the position, so a
        // refusal is only an error when the market is flat.
        if let Some(lev) = order.leverage {
            let lev = lev.clamp(1, market.max_leverage.max(1));
            let payload = json!({ "symbol": market.symbol, "leverage": lev });
            if let Err(error) = self.post_signed("/account/leverage", "update_leverage", payload).await
                && !self.has_position(&market.symbol).await
            {
                return Err(error);
            }
        }

        let (path, op_type, payload, resting) = match order.order_type {
            OrderType::Market => (
                "/orders/create_market",
                "create_market_order",
                json!({
                    "symbol": market.symbol,
                    "amount": to_wire(amount),
                    "side": side,
                    "slippage_percent": MARKET_SLIPPAGE_PERCENT,
                    "reduce_only": false,
                }),
                false,
            ),
            OrderType::Limit => {
                let px = tick(order.price.ok_or("limit order requires a price")?);
                // The venue has no fill-or-kill; immediate-or-cancel is the
                // closest. ALO is its post-only.
                let tif = match order.time_in_force {
                    Some(TimeInForce::IOC) | Some(TimeInForce::FOK) => "IOC",
                    Some(TimeInForce::PostOnly) => "ALO",
                    _ => "GTC",
                };
                (
                    "/orders/create",
                    "create_order",
                    json!({
                        "symbol": market.symbol,
                        "price": to_wire(px),
                        "amount": to_wire(amount),
                        "side": side,
                        "tif": tif,
                        "reduce_only": false,
                    }),
                    tif != "IOC",
                )
            }
            _ => {
                let trigger = tick(order.stop_price.ok_or("stop order requires a stop_price")?);
                let mut stop = json!({ "stop_price": to_wire(trigger), "amount": to_wire(amount) });
                if matches!(order.order_type, OrderType::StopLossLimit | OrderType::TakeProfitLimit) {
                    let px = tick(order.price.ok_or("stop-limit order requires a price")?);
                    stop["limit_price"] = json!(to_wire(px));
                }
                (
                    "/orders/stop/create",
                    "create_stop_order",
                    json!({ "symbol": market.symbol, "side": side, "reduce_only": true, "stop_order": stop }),
                    true,
                )
            }
        };

        let ack = self.post_signed(path, op_type, payload).await?;
        let order_id = ack["data"]["order_id"]
            .as_i64()
            .or_else(|| ack["order_id"].as_i64())
            .ok_or_else(|| format!("{NAME} accepted the order but returned no order id: {ack}"))?
            .to_string();

        // Market and immediate orders pass a ~200 ms speed bump before they
        // match, so read the result back until it is final. A resting order is
        // reported as placed straight away.
        let mut result = None;
        let attempts = if resting { 1 } else { 8 };
        for _ in 0..attempts {
            if !resting {
                tokio::time::sleep(Duration::from_millis(250)).await;
            }
            if let Ok(found) = self.get_order(&order.symbol, &order_id).await {
                let done = resting || !matches!(found.status, OrderStatus::New);
                result = Some(found);
                if done {
                    break;
                }
            }
        }
        Ok(result.unwrap_or(OrderResponse {
            id: order_id,
            symbol: order.symbol.clone(),
            side: order.side,
            quantity: amount,
            filled_quantity: Decimal::ZERO,
            price: order.price.unwrap_or_default(),
            status: OrderStatus::New,
            created_at: chrono::Utc::now(),
        }))
    }

    async fn cancel_order(&self, symbol: &str, order_id: &str) -> ExchangeResult<()> {
        let market = self.market(symbol).await?;
        let id: i64 = order_id.parse().map_err(|_| format!("bad {NAME} order id {order_id}"))?;
        let payload = json!({ "symbol": market.symbol, "order_id": id });
        if self.post_signed("/orders/cancel", "cancel_order", payload.clone()).await.is_ok() {
            return Ok(());
        }
        // A stop order that has not triggered lives in a separate book.
        self.post_signed("/orders/stop/cancel", "cancel_stop_order", payload).await.map(|_| ())
    }

    async fn get_order(&self, symbol: &str, order_id: &str) -> ExchangeResult<OrderResponse> {
        let id: i64 = order_id.parse().map_err(|_| format!("bad {NAME} order id {order_id}"))?;
        let v = self.get(&format!("/orders/history_by_id?order_id={id}")).await?;
        let events = v["data"].as_array().cloned().unwrap_or_default();
        order_from_events(symbol, &events).ok_or_else(|| format!("{NAME} has no order {order_id}").into())
    }

    async fn get_balances(&self) -> ExchangeResult<Vec<AccountBalance>> {
        let v = self.get(&format!("/account?account={}", self.account)).await?;
        let equity = dec(&v["data"]["account_equity"]);
        let free = dec(&v["data"]["available_to_spend"]);
        Ok(vec![AccountBalance {
            asset: "USDC".to_string(),
            free,
            locked: (equity - free).max(Decimal::ZERO),
        }])
    }

    async fn get_positions(&self) -> ExchangeResult<Vec<Position>> {
        let v = self.get(&format!("/positions?account={}", self.account)).await?;
        let prices = self.get("/info/prices").await.unwrap_or(Value::Null);
        let mut out = Vec::new();
        for p in v["data"].as_array().into_iter().flatten() {
            let size = dec(&p["amount"]);
            if size <= Decimal::ZERO {
                continue;
            }
            let market = p["symbol"].as_str().unwrap_or_default();
            let side = side_of(&p["side"]);
            let entry = dec(&p["entry_price"]);
            let mark = prices["data"]
                .as_array()
                .into_iter()
                .flatten()
                .find(|row| row["symbol"] == market)
                .map(|row| dec(&row["mark"]))
                .filter(|m| *m > Decimal::ZERO)
                .unwrap_or(entry);
            let direction = if matches!(side, OrderSide::Buy) { Decimal::ONE } else { -Decimal::ONE };
            out.push(Position {
                symbol: market.to_string(),
                side,
                size,
                entry_price: entry,
                mark_price: mark,
                unrealized_pnl: (mark - entry) * size * direction,
                leverage: None,
            });
        }
        Ok(out)
    }

    async fn get_funding_rate(&self, symbol: &str) -> ExchangeResult<FundingInfo> {
        let market = self.market(symbol).await?;
        let row = self.price_row(&market.symbol).await?;
        let now = chrono::Utc::now().timestamp_millis();
        Ok(FundingInfo {
            symbol: symbol.to_string(),
            rate: dec(&row["funding"]),
            // Funding settles every hour, on the hour.
            interval_hours: 1,
            mark_price: dec(&row["mark"]),
            index_price: dec(&row["oracle"]),
            next_funding_time_ms: now - now.rem_euclid(3_600_000) + 3_600_000,
        })
    }

    async fn set_leverage(&self, symbol: &str, leverage: u32) -> ExchangeResult<()> {
        let market = self.market(symbol).await?;
        let lev = leverage.clamp(1, market.max_leverage.max(1));
        self.post_signed("/account/leverage", "update_leverage", json!({ "symbol": market.symbol, "leverage": lev }))
            .await?;
        Ok(())
    }

    async fn get_klines(&self, symbol: &str, interval: &str, limit: Option<u32>) -> ExchangeResult<Vec<Kline>> {
        let market = market_for_symbol(symbol);
        let step = interval_ms(interval).ok_or_else(|| format!("unsupported interval {interval}"))?;
        // At most 4000 candles per request, and the range may not span more
        // than `limit` candles, so start on a candle boundary.
        let count = limit.unwrap_or(500).min(4000) as i64;
        let now = chrono::Utc::now().timestamp_millis();
        let start = now - now.rem_euclid(step) - step * (count - 1);
        let v = self
            .get(&format!("/kline?symbol={market}&interval={interval}&start_time={start}&limit={count}"))
            .await?;
        Ok(v["data"].as_array().into_iter().flatten().filter_map(kline_from_candle).collect())
    }

    async fn start_kline_websocket(
        &self,
        _symbol: &str,
        _timeframe: &str,
        _bot_id: Uuid,
        _signal_sender: broadcast::Sender<WebSocketSignal>,
    ) -> ExchangeResult<()> {
        Err(format!("{NAME}: candle stream not used by the arbitrage engine").into())
    }

    async fn stop_kline_websocket(&self, _bot_id: Uuid) -> ExchangeResult<()> {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ed25519_dalek::Verifier;
    use rust_decimal_macros::dec;

    fn key(seed: u8) -> SigningKey {
        SigningKey::from_bytes(&[seed; 32])
    }

    fn secret_base58(key: &SigningKey) -> String {
        bs58::encode(key.to_keypair_bytes()).into_string()
    }

    #[test]
    fn maps_symbols_to_market_names() {
        assert_eq!(market_for_symbol("BTCUSDT"), "BTC");
        assert_eq!(market_for_symbol("SOL/USDT"), "SOL");
        assert_eq!(market_for_symbol("1000PEPE-USDT"), "kPEPE");
        assert_eq!(market_for_symbol("EURUSD"), "EURUSD");
        assert_eq!(market_for_symbol("SP500"), "SP500");
    }

    /// The worked example from the venue's signing guide, character for character.
    #[test]
    fn signing_message_matches_the_documented_example() {
        let payload = json!({
            "symbol": "BTC",
            "price": "100000",
            "amount": "0.1",
            "side": "bid",
            "tif": "GTC",
            "reduce_only": false,
            "client_order_id": "12345678-1234-1234-1234-123456789abc",
        });
        assert_eq!(
            signing_message("create_order", 1748970123456, 5000, &payload),
            r#"{"data":{"amount":"0.1","client_order_id":"12345678-1234-1234-1234-123456789abc","price":"100000","reduce_only":false,"side":"bid","symbol":"BTC","tif":"GTC"},"expiry_window":5000,"timestamp":1748970123456,"type":"create_order"}"#
        );
    }

    #[test]
    fn signed_body_verifies_against_the_agent_key_and_has_no_data_wrapper() {
        let agent = key(7);
        let payload = json!({ "symbol": "SOL", "leverage": 3 });
        let body = signed_body("WalletAddress", &agent, "update_leverage", 1_700_000_000_000, &payload);
        assert_eq!(body["account"], "WalletAddress");
        assert_eq!(body["agent_wallet"], address_of(&agent));
        assert_eq!((body["symbol"].clone(), body["leverage"].clone()), (json!("SOL"), json!(3)));
        assert!(body.get("data").is_none() && body.get("type").is_none());
        let message = signing_message("update_leverage", 1_700_000_000_000, EXPIRY_WINDOW_MS, &payload);
        let raw: [u8; 64] = bs58::decode(body["signature"].as_str().unwrap()).into_vec().unwrap().try_into().unwrap();
        let signature = ed25519_dalek::Signature::from_bytes(&raw);
        assert!(agent.verifying_key().verify(message.as_bytes(), &signature).is_ok());
        let other = signing_message("update_leverage", 1_700_000_000_000, EXPIRY_WINDOW_MS, &json!({ "symbol": "SOL", "leverage": 4 }));
        assert!(agent.verifying_key().verify(other.as_bytes(), &signature).is_err());
    }

    #[test]
    fn refuses_the_wallet_key_and_accepts_an_agent_key() {
        let (wallet, agent) = (key(1), key(2));
        let refused = PacificaExchange::new(address_of(&wallet), secret_base58(&wallet), false);
        assert!(refused.is_err_and(|e| e.to_string().contains("agent wallet")));
        assert!(PacificaExchange::new(address_of(&wallet), secret_base58(&agent), false).is_ok());
        let array = serde_json::to_string(&agent.to_keypair_bytes().to_vec()).unwrap();
        assert!(PacificaExchange::new(address_of(&wallet), array, false).is_ok());
        assert!(PacificaExchange::new(address_of(&wallet), "not-a-key".into(), false).is_err());
        assert!(PacificaExchange::new(String::new(), String::new(), false).is_ok());
    }

    #[test]
    fn rounds_amounts_down_and_prices_to_the_tick() {
        assert_eq!(round_to_step(dec!(0.123456), dec!(0.00001), RoundingStrategy::ToZero), dec!(0.12345));
        assert_eq!(round_to_step(dec!(0.000004), dec!(0.00001), RoundingStrategy::ToZero), dec!(0));
        assert_eq!(round_to_step(dec!(100000.5), dec!(1), RoundingStrategy::MidpointNearestEven), dec!(100000));
        assert_eq!(to_wire(dec!(0.10)), "0.1");
    }

    #[test]
    fn reads_perpetual_markets_and_book_levels() {
        let info = json!({ "data": [
            { "symbol": "SOL", "tick_size": "0.01", "lot_size": "0.01", "max_leverage": 20, "min_order_size": "10", "instrument_type": "perpetual" },
            { "symbol": "SOL-USDC", "tick_size": "0.01", "lot_size": "0.001", "max_leverage": 1, "min_order_size": "10", "instrument_type": "spot" },
        ]});
        let markets = parse_markets(&info);
        assert_eq!(markets.len(), 1);
        assert_eq!((markets[0].symbol.as_str(), markets[0].max_leverage), ("SOL", 20));
        let book = json!({ "data": { "s": "SOL", "l": [
            [{ "p": "59.87", "a": "455.94", "n": 9 }, { "p": "59.86", "a": "496.35", "n": 5 }],
            [{ "p": "59.88", "a": "260.6", "n": 6 }, { "p": "59.89", "a": "456.94", "n": 8 }],
        ]}});
        assert_eq!(parse_book_side(&book, 0, 5), vec![(dec!(59.87), dec!(455.94)), (dec!(59.86), dec!(496.35))]);
        assert_eq!(parse_book_side(&book, 1, 1), vec![(dec!(59.88), dec!(260.6))]);
    }

    #[test]
    fn an_order_filled_in_two_parts_reports_the_average_price() {
        let events = vec![
            json!({ "history_id": 3, "order_id": 77, "side": "bid", "price": "102", "initial_amount": "3", "filled_amount": "3", "event_type": "fulfill_market", "order_status": "filled", "created_at": 1700000000300i64 }),
            json!({ "history_id": 1, "order_id": 77, "side": "bid", "price": "100", "initial_amount": "3", "filled_amount": "0", "event_type": "make", "order_status": "open", "created_at": 1700000000000i64 }),
            json!({ "history_id": 2, "order_id": 77, "side": "bid", "price": "101", "initial_amount": "3", "filled_amount": "1", "event_type": "fulfill_market", "order_status": "partially_filled", "created_at": 1700000000200i64 }),
        ];
        let order = order_from_events("SOL", &events).unwrap();
        assert!(order.id == "77" && matches!(order.side, OrderSide::Buy));
        assert_eq!((order.quantity, order.filled_quantity), (dec!(3), dec!(3)));
        assert_eq!(order.price.round_dp(4), dec!(101.6667));
        assert!(matches!(order.status, OrderStatus::Filled));
        assert!(order_from_events("SOL", &[]).is_none());
    }

    /// Order round trip on the venue's TEST network only (hard-coded, so this
    /// can never reach the main network), using the order shape the carry
    /// manager sends: limit, immediate-or-cancel. Needs a funded test account
    /// and a bound agent key from the environment:
    ///   PACIFICA_TEST_ACCOUNT, PACIFICA_TEST_AGENT_KEY
    /// `cargo test --lib pacifica_exchange_testnet -- --ignored --nocapture`
    #[tokio::test]
    #[ignore]
    async fn pacifica_exchange_testnet_order_round_trip() {
        let (Ok(account), Ok(agent)) = (std::env::var("PACIFICA_TEST_ACCOUNT"), std::env::var("PACIFICA_TEST_AGENT_KEY")) else {
            panic!("set PACIFICA_TEST_ACCOUNT and PACIFICA_TEST_AGENT_KEY");
        };
        let venue = PacificaExchange::new(account, agent, true).unwrap();
        let symbol = "SOL/USDT";
        let ioc = |side: OrderSide, quantity: Decimal, price: Decimal| OrderRequest {
            symbol: symbol.to_string(),
            side,
            order_type: OrderType::Limit,
            quantity,
            price: Some(price),
            stop_price: None,
            time_in_force: Some(TimeInForce::IOC),
            leverage: Some(2),
            contract_type: ContractType::LinearPerpetual,
            margin_mode: None,
            collateral: None,
        };
        let sol_size = |positions: Vec<Position>| {
            positions.into_iter().find(|p| p.symbol.contains("SOL")).map(|p| (p.side, p.size))
        };

        println!("balances before: {:?}", venue.get_balances().await.unwrap());
        let book = venue.get_order_book(symbol, 5).await.unwrap();
        let (bid, ask) = (book.bids[0].0, book.asks[0].0);
        println!("book: {bid} / {ask}");
        let quantity = (dec!(25) / ask).round_dp(2) + dec!(0.01);

        // 1. An IOC far under the market fills nothing and is not left resting.
        let missed = venue.place_order(ioc(OrderSide::Buy, quantity, (bid * dec!(0.95)).round_dp(2))).await.unwrap();
        println!("IOC under the market: {missed:?}");
        assert_eq!(missed.filled_quantity, Decimal::ZERO);
        assert!(matches!(missed.status, OrderStatus::Canceled | OrderStatus::Expired), "{missed:?}");

        // 2. The carry's perpetual leg is a short: IOC sell through the bid.
        let short = venue.place_order(ioc(OrderSide::Sell, quantity, (bid * dec!(0.995)).round_dp(2))).await.unwrap();
        println!("IOC short: {short:?}");
        assert!(matches!(short.status, OrderStatus::Filled), "{short:?}");
        assert_eq!(short.filled_quantity, quantity);
        let found = venue.get_order(symbol, &short.id).await.unwrap();
        assert_eq!(found.filled_quantity, quantity, "{found:?}");
        let (side, size) = sol_size(venue.get_positions().await.unwrap()).expect("a SOL position after the short");
        assert!(matches!(side, OrderSide::Sell) && size == quantity, "{side:?} {size}");
        let funding = venue.get_funding_rate(symbol).await.unwrap();
        println!("short {size} SOL; funding {} per hour", funding.rate);

        // 3. Buy it back the same way.
        let cover = venue.place_order(ioc(OrderSide::Buy, quantity, (ask * dec!(1.005)).round_dp(2))).await.unwrap();
        println!("IOC cover: {cover:?}");
        assert!(matches!(cover.status, OrderStatus::Filled), "{cover:?}");
        assert!(sol_size(venue.get_positions().await.unwrap()).is_none(), "position still open");
        println!("balances after: {:?}", venue.get_balances().await.unwrap());
    }

    /// Live read-only check against the public API: no key, no orders.
    /// `cargo test --lib pacifica_exchange_live -- --ignored --nocapture`
    #[tokio::test]
    #[ignore]
    async fn pacifica_exchange_live_reads() {
        let venue = PacificaExchange::new(String::new(), String::new(), false).unwrap();
        let book = venue.get_order_book("SOL/USDT", 5).await.unwrap();
        assert!(book.bids.len() == 5 && book.asks.len() == 5 && book.asks[0].0 >= book.bids[0].0);
        let filters = venue.get_symbol_filters("BTC/USDT").await.unwrap();
        assert_eq!((filters.quantity_scale, filters.price_scale), (5, 0));
        let funding = venue.get_funding_rate("SOL/USDT").await.unwrap();
        assert!(funding.interval_hours == 1 && funding.mark_price > Decimal::ZERO);
        assert!(funding.next_funding_time_ms > chrono::Utc::now().timestamp_millis());
        let klines = venue.get_klines("BTCUSDT", "1h", Some(24)).await.unwrap();
        assert!(klines.len() >= 20);
        println!("SOL {} / {}, funding {} per hour, {} candles", book.bids[0].0, book.asks[0].0, funding.rate, klines.len());
        let refused = venue.set_leverage("SOL/USDT", 2).await.unwrap_err().to_string();
        assert!(refused.contains("agent key not configured"), "{refused}");
    }
}
