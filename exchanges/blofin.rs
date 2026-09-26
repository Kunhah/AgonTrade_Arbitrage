//! BloFin — USDT-margined perpetual swaps (`instType: SWAP`, `BTC-USDT` form).
//!
//! Transport resembles OKX, but the details that differ each break the venue
//! silently if copied from `okx.rs`:
//!
//! 1. **Everything is sized in CONTRACTS.** `BTC-USDT` is 0.001 BTC per
//!    contract, so an order book level of `["64968.4", "7192"]` is 7.192 BTC of
//!    depth, not 7192. The arb engine compares this venue against spot venues
//!    quoted in base units, so an unconverted book would overstate depth by
//!    1000x and size positions accordingly. This adapter converts at its edge:
//!    base → contracts on submit; contracts → base on every read (book, quote
//!    sizes, positions, klines).
//! 2. **The signature base64-encodes the HEX STRING** of the HMAC rather than
//!    the raw digest, and mixes a per-request nonce into the prehash.
//! 3. **The prehash puts the path FIRST** (`path+method+timestamp+nonce+body`),
//!    where OKX puts the timestamp first.
//!
//! BloFin is perps-only, so [`ExchangeType::BloFin`] is registered as a
//! derivative — which keeps its legs out of instant cross-venue spot pairing,
//! where the basis would otherwise read as free edge.

use crate::exchanges::http_client::build_low_latency_client;
use crate::exchanges::traits::*;
use crate::exchanges::websocket_manager::{ReconnectPacer, connect_with_retry};
use async_trait::async_trait;
use futures_util::{SinkExt, StreamExt};
use reqwest::Client;
use rust_decimal::{Decimal, RoundingStrategy};
use serde_json::{Value, json};
use std::str::FromStr;
use std::time::Duration;
use tokio::sync::broadcast;
use tokio_tungstenite::tungstenite::Message;
use uuid::Uuid;

const LIVE_REST: &str = "https://openapi.blofin.com";
const DEMO_REST: &str = "https://demo-trading-openapi.blofin.com";
const LIVE_WS: &str = "wss://openapi.blofin.com";
const DEMO_WS: &str = "wss://demo-trading-openapi.blofin.com";

/// BloFin settles funding every 8 hours, the standard perp cadence.
const FUNDING_INTERVAL_HOURS: u32 = 8;

/// Per-instrument contract metadata: the conversion table between the engine's
/// base units and BloFin's contracts.
#[derive(Debug, Clone)]
struct Instrument {
    /// Base-asset units per contract (`contractValue`): 0.001 BTC for BTC-USDT.
    contract_value: Decimal,
    /// Order-size increment, in CONTRACTS.
    lot_size: Decimal,
    /// Minimum order size, in CONTRACTS.
    min_size: Decimal,
    /// Price increment, in quote terms (base-unit agnostic).
    tick_size: Decimal,
    /// False for inverse (coin-margined) contracts, which this adapter refuses.
    is_linear: bool,
}

static INSTRUMENT_CACHE: std::sync::OnceLock<
    std::sync::RwLock<std::collections::HashMap<String, (Instrument, std::time::Instant)>>,
> = std::sync::OnceLock::new();

const INSTRUMENT_CACHE_TTL: Duration = Duration::from_secs(3600);

fn instrument_cache()
-> &'static std::sync::RwLock<std::collections::HashMap<String, (Instrument, std::time::Instant)>> {
    INSTRUMENT_CACHE.get_or_init(|| std::sync::RwLock::new(std::collections::HashMap::new()))
}

pub struct BloFinExchange {
    client: Client,
    api_key: String,
    secret_key: String,
    passphrase: String,
    base_url: String,
    ws_host: String,
    /// Demo and live publish different instrument universes; namespace the
    /// cache so one never leaks into the other.
    env_tag: &'static str,
}

impl BloFinExchange {
    pub fn new(api_key: String, secret_key: String, passphrase: String) -> Self {
        Self {
            client: build_low_latency_client(),
            api_key,
            secret_key,
            passphrase,
            base_url: crate::latency::resolve_cex_base_url("blofin", LIVE_REST),
            ws_host: LIVE_WS.to_string(),
            env_tag: "live",
        }
    }

    /// BloFin demo trading lives on a separate host (unlike OKX, which flags
    /// demo with a header on the production host).
    pub fn new_demo(api_key: String, secret_key: String, passphrase: String) -> Self {
        Self {
            client: build_low_latency_client(),
            api_key,
            secret_key,
            passphrase,
            base_url: DEMO_REST.to_string(),
            ws_host: DEMO_WS.to_string(),
            env_tag: "demo",
        }
    }

    /// `ACCESS-SIGN` = base64(ASCII-hex(HMAC-SHA256(path+method+timestamp+nonce+body))).
    ///
    /// The double encoding is deliberate on BloFin's side and is the easiest
    /// thing to get wrong: base64-ing the raw 32-byte digest (what OKX and
    /// Bitget do) yields a well-formed but always-rejected signature.
    fn sign(&self, path: &str, method: &str, timestamp: &str, nonce: &str, body: &str) -> String {
        use base64::{Engine as _, engine::general_purpose};
        use hmac::{Hmac, Mac};
        use sha2::Sha256;
        type HmacSha256 = Hmac<Sha256>;

        let prehash = format!("{path}{method}{timestamp}{nonce}{body}");
        let mut mac = HmacSha256::new_from_slice(self.secret_key.as_bytes())
            .expect("HMAC accepts keys of any length");
        mac.update(prehash.as_bytes());
        let hex_digest = hex::encode(mac.finalize().into_bytes());
        general_purpose::STANDARD.encode(hex_digest.as_bytes())
    }

    fn auth_headers(
        &self,
        request: reqwest::RequestBuilder,
        path: &str,
        method: &str,
        body: &str,
    ) -> reqwest::RequestBuilder {
        let timestamp = chrono::Utc::now().timestamp_millis().to_string();
        let nonce = Uuid::new_v4().to_string();
        let signature = self.sign(path, method, &timestamp, &nonce, body);
        request
            .header("ACCESS-KEY", &self.api_key)
            .header("ACCESS-SIGN", signature)
            .header("ACCESS-TIMESTAMP", timestamp)
            .header("ACCESS-NONCE", nonce)
            .header("ACCESS-PASSPHRASE", &self.passphrase)
    }

    async fn signed_get(&self, path: &str) -> ExchangeResult<Value> {
        let request = self.client.get(format!("{}{}", self.base_url, path));
        let request = self.auth_headers(request, path, "GET", "");
        let response: Value = request.send().await?.json().await?;
        blofin_check_code(&response)?;
        Ok(response)
    }

    async fn signed_post(&self, path: &str, body: &Value) -> ExchangeResult<Value> {
        // The signed body and the transmitted body must be byte-identical, so
        // serialize once and reuse the string for both.
        let body_str = body.to_string();
        let request = self
            .client
            .post(format!("{}{}", self.base_url, path))
            .header("Content-Type", "application/json")
            .body(body_str.clone());
        let request = self.auth_headers(request, path, "POST", &body_str);
        let response: Value = request.send().await?.json().await?;
        blofin_check_code(&response)?;
        Ok(response)
    }

    /// Fetch (and cache) contract metadata for every live instrument.
    ///
    /// `/market/instruments` returns all ~510 instruments in one small payload,
    /// and this sits on the order path, so warm the whole venue in one pass
    /// rather than paying a fetch per new symbol.
    async fn instrument(&self, inst_id: &str) -> ExchangeResult<Instrument> {
        let key = format!("{}:{inst_id}", self.env_tag);
        if let Some(cached) = self.cached_instrument(&key) {
            return Ok(cached);
        }

        // ~510 instruments in one response; cached for an hour, so a patient
        // client costs nothing on the hot path but stops a slow first fetch
        // from failing the 2 s low-latency deadline.
        let url = format!("{}/api/v1/market/instruments", self.base_url);
        let response: Value = crate::exchanges::http_client::build_patient_client()
            .get(url)
            .send()
            .await?
            .json()
            .await?;
        blofin_check_code(&response)?;
        let rows = response["data"]
            .as_array()
            .ok_or("BloFin instruments: missing data")?;

        let mut requested = None;
        for row in rows {
            let Some(id) = row.get("instId").and_then(Value::as_str) else {
                continue;
            };
            let Some(parsed) = parse_instrument(row) else {
                continue;
            };
            if id == inst_id {
                requested = Some(parsed.clone());
            }
            if let Ok(mut guard) = instrument_cache().write() {
                guard.insert(
                    format!("{}:{id}", self.env_tag),
                    (parsed, std::time::Instant::now()),
                );
            }
        }

        requested.ok_or_else(|| format!("BloFin: unknown instrument '{inst_id}'").into())
    }

    fn cached_instrument(&self, key: &str) -> Option<Instrument> {
        let guard = instrument_cache().read().ok()?;
        let (instrument, stored_at) = guard.get(key)?;
        (stored_at.elapsed() < INSTRUMENT_CACHE_TTL).then(|| instrument.clone())
    }

    /// Resolve an instrument and refuse the inverse (coin-margined) ones, whose
    /// `contractValue` is denominated in USD rather than the base asset. Sizing
    /// them with the linear formula would be silently and badly wrong.
    async fn linear_instrument(&self, inst_id: &str) -> ExchangeResult<Instrument> {
        let instrument = self.instrument(inst_id).await?;
        if !instrument.is_linear {
            return Err(format!(
                "BloFin: '{inst_id}' is an inverse (coin-margined) contract, which this \
                 integration does not support. Use the USDT-margined pair instead."
            )
            .into());
        }
        Ok(instrument)
    }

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
            "8h" => "8H",
            "12h" => "12H",
            "1d" => "1D",
            "3d" => "3D",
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
            "8h" => 28_800_000,
            "12h" => 43_200_000,
            "1d" => 86_400_000,
            "3d" => 259_200_000,
            "1w" => 604_800_000,
            _ => 60_000,
        }
    }
}

/// BloFin reports failures at two layers, like OKX: a transport-level `code`
/// and a per-item `data[i].code`. A rejected order can arrive as top-level
/// `code: "0"` with an inner non-zero code, so both must be checked or a
/// rejection reads as a success.
fn blofin_check_code(response: &Value) -> ExchangeResult<()> {
    let Some(code) = response.get("code").and_then(Value::as_str) else {
        return Err("BloFin response missing code".into());
    };
    if code != "0" {
        let msg = response.get("msg").and_then(Value::as_str).unwrap_or("");
        return Err(format!("BloFin error {code}: {msg}").trim().into());
    }

    // `data` is an object on some endpoints and an array on others; the
    // per-item code only exists on the array form.
    if let Some(item) = response
        .get("data")
        .and_then(Value::as_array)
        .and_then(|d| d.first())
    {
        if let Some(item_code) = item.get("code").and_then(Value::as_str) {
            if !item_code.is_empty() && item_code != "0" {
                let msg = item.get("msg").and_then(Value::as_str).unwrap_or("");
                return Err(format!("BloFin item rejected (code={item_code}): {msg}")
                    .trim()
                    .into());
            }
        }
    }
    Ok(())
}

fn parse_instrument(row: &Value) -> Option<Instrument> {
    // Only live instruments are tradable; a delisted one would parse fine and
    // then reject every order.
    if row.get("state").and_then(Value::as_str) != Some("live") {
        return None;
    }
    let contract_value = blofin_decimal(row, "contractValue");
    if contract_value <= Decimal::ZERO {
        return None;
    }
    Some(Instrument {
        contract_value,
        lot_size: blofin_decimal(row, "lotSize"),
        min_size: blofin_decimal(row, "minSize"),
        tick_size: blofin_decimal(row, "tickSize"),
        is_linear: row.get("contractType").and_then(Value::as_str) == Some("linear"),
    })
}

fn blofin_decimal(value: &Value, key: &str) -> Decimal {
    value
        .get(key)
        .and_then(Value::as_str)
        .and_then(|raw| Decimal::from_str(raw).ok())
        .unwrap_or(Decimal::ZERO)
}

fn blofin_order_status(text: &str) -> OrderStatus {
    match text {
        "live" | "pending" => OrderStatus::New,
        "partially_filled" => OrderStatus::PartiallyFilled,
        "filled" => OrderStatus::Filled,
        "canceled" | "cancelled" => OrderStatus::Canceled,
        _ => OrderStatus::Rejected,
    }
}

/// Convert an engine base-unit quantity into BloFin contracts, snapped DOWN to
/// the venue's lot size. Rounding down mirrors the venue-filter convention:
/// rounding up could overshoot the available balance.
fn base_to_contracts(quantity: Decimal, instrument: &Instrument) -> ExchangeResult<Decimal> {
    if instrument.contract_value <= Decimal::ZERO {
        return Err("BloFin: instrument has no contract value".into());
    }
    let raw = quantity / instrument.contract_value;

    let mut contracts = raw;
    if instrument.lot_size > Decimal::ZERO {
        let lots = (raw / instrument.lot_size).round_dp_with_strategy(0, RoundingStrategy::ToZero);
        contracts = (lots * instrument.lot_size)
            .round_dp_with_strategy(instrument.lot_size.scale(), RoundingStrategy::ToZero);
    }

    if contracts <= Decimal::ZERO {
        return Err(format!(
            "BloFin: quantity {quantity} is smaller than one lot ({} base units)",
            instrument.lot_size * instrument.contract_value
        )
        .into());
    }
    if instrument.min_size > Decimal::ZERO && contracts < instrument.min_size {
        return Err(format!(
            "BloFin: quantity {quantity} is below the venue minimum of {} base units",
            instrument.min_size * instrument.contract_value
        )
        .into());
    }
    Ok(contracts)
}

/// Convert a BloFin contract count back into engine base units.
fn contracts_to_base(contracts: Decimal, instrument: &Instrument) -> Decimal {
    contracts * instrument.contract_value
}

/// Parse a `[[px, sz], …]` book side, converting each level's size from
/// contracts to base units so depth is comparable with spot venues.
fn parse_book_side(value: &Value, instrument: &Instrument) -> Vec<(Decimal, Decimal)> {
    value
        .as_array()
        .map(|levels| {
            levels
                .iter()
                .filter_map(|level| {
                    let row = level.as_array()?;
                    let price = row.first()?.as_str()?.parse::<Decimal>().ok()?;
                    let size = row.get(1)?.as_str()?.parse::<Decimal>().ok()?;
                    Some((price, contracts_to_base(size, instrument)))
                })
                .collect()
        })
        .unwrap_or_default()
}

/// Parse one BloFin candle row, shared by REST and WebSocket (identical layout):
/// `[ts, open, high, low, close, volContracts, volBase, volQuote, confirm]`.
fn parse_candle(row: &[Value], interval_ms: i64) -> Option<Kline> {
    let cell = |i: usize| row.get(i)?.as_str()?.parse::<Decimal>().ok();
    let ts = row.first()?.as_str()?.parse::<i64>().ok()?;
    Some(Kline {
        open_time: ts,
        close_time: ts + interval_ms,
        open: cell(1)?,
        high: cell(2)?,
        low: cell(3)?,
        close: cell(4)?,
        // Index 5 is volume in CONTRACTS; index 6 is the same volume in base
        // units, which is what the rest of the engine expects.
        volume: cell(6)?,
    })
}

#[async_trait]
impl Exchange for BloFinExchange {
    fn get_type(&self) -> ExchangeType {
        ExchangeType::BloFin
    }

    async fn get_symbols(&self) -> ExchangeResult<Vec<String>> {
        let url = format!("{}/api/v1/market/instruments", self.base_url);
        let response: Value = crate::exchanges::http_client::build_patient_client()
            .get(url)
            .send()
            .await?
            .json()
            .await?;
        blofin_check_code(&response)?;
        Ok(response["data"]
            .as_array()
            .unwrap_or(&vec![])
            .iter()
            // Inverse contracts are excluded: the rest of this integration
            // assumes linear USDT-margined sizing.
            .filter(|row| row.get("contractType").and_then(Value::as_str) == Some("linear"))
            .filter(|row| row.get("state").and_then(Value::as_str) == Some("live"))
            .filter_map(|row| {
                row.get("instId")
                    .and_then(Value::as_str)
                    .map(str::to_string)
            })
            .collect())
    }

    /// Scales are reported in BASE units so the shared filter-merge logic keeps
    /// its base-unit contract; the contracts conversion happens in `place_order`.
    async fn get_symbol_filters(
        &self,
        symbol: &str,
    ) -> ExchangeResult<crate::venue_filters::SymbolFilters> {
        let instrument = self.linear_instrument(symbol).await?;

        // lotSize is in contracts; the engine's step is that lot expressed in
        // base units (0.1 contracts * 0.001 BTC = 0.0001 BTC → scale 4).
        let base_step = instrument.lot_size * instrument.contract_value;
        let quantity_scale = crate::venue_filters::step_to_scale(base_step)
            .ok_or("BloFin instruments: invalid lotSize/contractValue")?;
        let price_scale = crate::venue_filters::step_to_scale(instrument.tick_size)
            .ok_or("BloFin instruments: invalid tickSize")?;

        Ok(crate::venue_filters::SymbolFilters {
            quantity_scale,
            price_scale,
            // BloFin publishes no minimum notional; minSize is the only floor.
            min_notional: None,
            min_qty: Some(instrument.min_size * instrument.contract_value)
                .filter(|d| *d > Decimal::ZERO),
        })
    }

    async fn get_market_data(&self, symbol: &str) -> ExchangeResult<MarketData> {
        let url = format!("{}/api/v1/market/tickers?instId={symbol}", self.base_url);
        let response: Value = self.client.get(url).send().await?.json().await?;
        blofin_check_code(&response)?;
        let ticker = response
            .get("data")
            .and_then(Value::as_array)
            .and_then(|d| d.first())
            .ok_or_else(|| format!("BloFin ticker: no data for instId={symbol}"))?;

        // Field names are `bidPrice`/`askPrice`, not OKX's `bidPx`/`askPx`.
        let price = blofin_decimal(ticker, "last");
        if price <= Decimal::ZERO {
            return Err(format!("BloFin ticker: missing last price for {symbol}").into());
        }
        Ok(MarketData {
            symbol: symbol.to_string(),
            price,
            bid_price: blofin_decimal(ticker, "bidPrice"),
            ask_price: blofin_decimal(ticker, "askPrice"),
            // `vol24h` counts CONTRACTS; `volCurrency24h` is the same volume in
            // base units, which is what spot venues report here.
            volume: blofin_decimal(ticker, "volCurrency24h"),
            timestamp: chrono::Utc::now(),
        })
    }

    async fn get_order_book(&self, symbol: &str, depth: u32) -> ExchangeResult<OrderBookData> {
        let instrument = self.linear_instrument(symbol).await?;
        let url = format!(
            "{}/api/v1/market/books?instId={symbol}&size={depth}",
            self.base_url
        );
        let response: Value = self.client.get(url).send().await?.json().await?;
        blofin_check_code(&response)?;
        let book = response
            .get("data")
            .and_then(Value::as_array)
            .and_then(|d| d.first())
            .ok_or_else(|| format!("BloFin books {symbol}: missing data"))?;

        // Level sizes arrive in contracts and are converted to base units here;
        // the fill simulator walks this depth against spot venues, so an
        // unconverted book would overstate liquidity by 1/contractValue.
        let bids = parse_book_side(&book["bids"], &instrument);
        let asks = parse_book_side(&book["asks"], &instrument);
        if bids.is_empty() && asks.is_empty() {
            return Err(format!("BloFin books {symbol}: empty/invalid book").into());
        }
        Ok(OrderBookData {
            symbol: symbol.to_string(),
            bids,
            asks,
        })
    }

    async fn get_funding_rate(&self, symbol: &str) -> ExchangeResult<FundingInfo> {
        let url = format!(
            "{}/api/v1/market/funding-rate?instId={symbol}",
            self.base_url
        );
        let response: Value = self.client.get(url).send().await?.json().await?;
        blofin_check_code(&response)?;
        let row = response
            .get("data")
            .and_then(Value::as_array)
            .and_then(|d| d.first())
            .ok_or_else(|| format!("BloFin funding-rate: no data for {symbol}"))?;

        // `fundingRate` is already a fraction per interval (e.g. -0.0000564),
        // so no index normalization is needed (unlike Kraken Futures).
        let rate = blofin_decimal(row, "fundingRate");
        let next_funding_time_ms = row
            .get("fundingTime")
            .and_then(Value::as_str)
            .and_then(|s| s.parse::<i64>().ok())
            .unwrap_or_default();

        // Mark/index live on a separate endpoint.
        let mark_url = format!("{}/api/v1/market/mark-price?instId={symbol}", self.base_url);
        let mark_response: Value = self.client.get(mark_url).send().await?.json().await?;
        blofin_check_code(&mark_response)?;
        let mark_row = mark_response
            .get("data")
            .and_then(Value::as_array)
            .and_then(|d| d.first())
            .ok_or_else(|| format!("BloFin mark-price: no data for {symbol}"))?;
        let mark_price = blofin_decimal(mark_row, "markPrice");

        Ok(FundingInfo {
            symbol: symbol.to_string(),
            rate,
            interval_hours: FUNDING_INTERVAL_HOURS,
            mark_price,
            index_price: {
                let index = blofin_decimal(mark_row, "indexPrice");
                if index > Decimal::ZERO {
                    index
                } else {
                    mark_price
                }
            },
            next_funding_time_ms,
        })
    }

    async fn place_order(&self, order: OrderRequest) -> ExchangeResult<OrderResponse> {
        // `contract_type` is ignored: BloFin lists no spot market, so every
        // order is a perp.
        let instrument = self.linear_instrument(&order.symbol).await?;
        let contracts = base_to_contracts(order.quantity, &instrument)?;

        if !matches!(order.order_type, OrderType::Market | OrderType::Limit) {
            return Err("BloFin: only market and limit orders are wired for this venue".into());
        }

        // Time-in-force is folded into `orderType` on BloFin. This matters: the
        // executor relies on PostOnly to make the first leg as a maker, and on
        // IOC/FOK to avoid resting an order that was meant to cross.
        let order_type = match (&order.order_type, order.time_in_force.as_ref()) {
            (OrderType::Market, _) => "market",
            (OrderType::Limit, Some(TimeInForce::IOC)) => "ioc",
            (OrderType::Limit, Some(TimeInForce::FOK)) => "fok",
            (OrderType::Limit, Some(TimeInForce::PostOnly)) => "post_only",
            (OrderType::Limit, _) => "limit",
            _ => unreachable!("rejected above"),
        };

        let margin_mode = match order.margin_mode {
            Some(MarginMode::Isolated) => "isolated",
            _ => "cross",
        };

        let mut body = json!({
            "instId": order.symbol,
            "marginMode": margin_mode,
            // One-way (net) mode. Hedge mode would need an explicit long/short,
            // which an OrderRequest carries no intent to derive: a "sell" could
            // close a long or open a short. The venue rejects this field in
            // hedge mode, surfacing loudly rather than mis-routing a position.
            "positionSide": "net",
            "side": match order.side { OrderSide::Buy => "buy", OrderSide::Sell => "sell" },
            "orderType": order_type,
            "size": contracts.normalize().to_string(),
        });
        if matches!(order.order_type, OrderType::Limit) {
            let price = order.price.ok_or("BloFin: limit orders require a price")?;
            body["price"] = json!(price.normalize().to_string());
        }

        let response = self.signed_post("/api/v1/trade/order", &body).await?;
        let order_id = response["data"][0]["orderId"]
            .as_str()
            .unwrap_or_default()
            .to_string();
        if order_id.is_empty() {
            return Err("BloFin place_order ack had empty orderId".into());
        }

        Ok(OrderResponse {
            id: order_id,
            symbol: order.symbol,
            side: order.side,
            // Report the base-unit quantity actually sent, which may be less
            // than requested after snapping down to the lot size.
            quantity: contracts_to_base(contracts, &instrument),
            filled_quantity: Decimal::ZERO,
            price: order.price.unwrap_or(Decimal::ZERO),
            status: OrderStatus::New,
            created_at: chrono::Utc::now(),
        })
    }

    async fn cancel_order(&self, symbol: &str, order_id: &str) -> ExchangeResult<()> {
        let body = json!({ "instId": symbol, "orderId": order_id });
        self.signed_post("/api/v1/trade/cancel-order", &body)
            .await?;
        Ok(())
    }

    async fn get_order(&self, symbol: &str, order_id: &str) -> ExchangeResult<OrderResponse> {
        let path = format!("/api/v1/trade/order-detail?instId={symbol}&orderId={order_id}");
        let response = self.signed_get(&path).await?;
        // order-detail returns a bare object, not an array.
        let item = response
            .get("data")
            .filter(|d| !d.is_null())
            .ok_or("BloFin get_order: order not found")?;
        let instrument = self.instrument(symbol).await?;

        Ok(OrderResponse {
            id: item
                .get("orderId")
                .and_then(Value::as_str)
                .unwrap_or(order_id)
                .to_string(),
            symbol: symbol.to_string(),
            side: match item.get("side").and_then(Value::as_str) {
                Some("sell") => OrderSide::Sell,
                _ => OrderSide::Buy,
            },
            quantity: contracts_to_base(blofin_decimal(item, "size"), &instrument),
            filled_quantity: contracts_to_base(blofin_decimal(item, "filledSize"), &instrument),
            price: blofin_decimal(item, "averagePrice").max(blofin_decimal(item, "price")),
            status: blofin_order_status(item.get("state").and_then(Value::as_str).unwrap_or("")),
            created_at: chrono::Utc::now(),
        })
    }

    async fn get_balances(&self) -> ExchangeResult<Vec<AccountBalance>> {
        let response = self
            .signed_get("/api/v1/asset/balances?accountType=futures")
            .await?;
        let mut out = Vec::new();
        for row in response["data"].as_array().unwrap_or(&vec![]) {
            let asset = row
                .get("currency")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string();
            if asset.is_empty() {
                continue;
            }
            out.push(AccountBalance {
                asset,
                free: blofin_decimal(row, "available"),
                locked: blofin_decimal(row, "frozen"),
            });
        }
        Ok(out)
    }

    async fn get_positions(&self) -> ExchangeResult<Vec<Position>> {
        let response = self.signed_get("/api/v1/trade/positions").await?;
        let mut out = Vec::new();
        for row in response["data"].as_array().unwrap_or(&vec![]) {
            let Some(symbol) = row.get("instId").and_then(Value::as_str) else {
                continue;
            };
            // `positions` is a SIGNED contract count: negative means short.
            let signed_contracts = blofin_decimal(row, "positions");
            if signed_contracts.is_zero() {
                continue;
            }
            let Ok(instrument) = self.instrument(symbol).await else {
                continue;
            };

            out.push(Position {
                symbol: symbol.to_string(),
                side: if signed_contracts.is_sign_negative() {
                    OrderSide::Sell
                } else {
                    OrderSide::Buy
                },
                size: contracts_to_base(signed_contracts.abs(), &instrument),
                entry_price: blofin_decimal(row, "averagePrice"),
                mark_price: blofin_decimal(row, "markPrice"),
                unrealized_pnl: blofin_decimal(row, "unrealizedPnl"),
                leverage: row
                    .get("leverage")
                    .and_then(Value::as_str)
                    .and_then(|raw| raw.parse::<u32>().ok()),
            });
        }
        Ok(out)
    }

    async fn set_leverage(&self, symbol: &str, leverage: u32) -> ExchangeResult<()> {
        let body = json!({
            "instId": symbol,
            "leverage": leverage.to_string(),
            "marginMode": "cross",
        });
        self.signed_post("/api/v1/account/set-leverage", &body)
            .await?;
        Ok(())
    }

    async fn get_klines(
        &self,
        symbol: &str,
        interval: &str,
        limit: Option<u32>,
    ) -> ExchangeResult<Vec<Kline>> {
        let bar = Self::map_interval(interval);
        // BloFin serves up to 1440 rows per request.
        let limit = limit.unwrap_or(100).clamp(1, 1440);
        let url = format!(
            "{}/api/v1/market/candles?instId={symbol}&bar={bar}&limit={limit}",
            self.base_url
        );
        let response: Value = self.client.get(url).send().await?.json().await?;
        blofin_check_code(&response)?;
        let data = response["data"]
            .as_array()
            .ok_or("BloFin klines: missing data")?;
        let interval_ms = Self::interval_millis(interval);

        let mut klines: Vec<Kline> = data
            .iter()
            .filter_map(|row| row.as_array())
            .filter_map(|row| parse_candle(row, interval_ms))
            .collect();
        // BloFin returns newest-first; the engine wants chronological order.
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
        let ws_url = format!("{}/ws/public", self.ws_host);
        let channel = format!("candle{}", Self::map_interval(timeframe));
        let symbol = symbol.to_string();
        let timeframe = timeframe.to_string();
        let interval_ms = Self::interval_millis(&timeframe);

        tokio::spawn(async move {
            // Paced on dropped sessions, not only failed connects: a socket the
            // venue accepts and then closes would otherwise respin instantly.
            let mut pacer = ReconnectPacer::new();
            loop {
                if signal_sender.receiver_count() == 0 {
                    return;
                }
                match connect_with_retry(&ws_url).await {
                    Ok((stream, _)) => {
                        let connected_at = tokio::time::Instant::now();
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
                            pacer.session_ended(connected_at).await;
                            continue;
                        }

                        // BloFin drops the socket if nothing is seen for 30s.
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
                                            let Some(rows) = json_msg.get("data").and_then(|v| v.as_array()) else {
                                                continue;
                                            };
                                            for row in rows.iter().filter_map(|r| r.as_array()) {
                                                let Some(kline) = parse_candle(row, interval_ms) else {
                                                    continue;
                                                };
                                                if signal_sender.send(WebSocketSignal {
                                                    bot_id,
                                                    symbol: symbol.clone(),
                                                    timeframe: timeframe.clone(),
                                                    kline,
                                                    exchange_type: ExchangeType::BloFin,
                                                }).is_err() {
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
                        pacer.session_ended(connected_at).await;
                    }
                    Err(_) => pacer.connect_failed().await,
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
        // Quote sizes stream in contracts, so the conversion factor has to be
        // resolved before the socket opens — the stream itself carries no
        // contract metadata.
        let instrument = self.linear_instrument(symbol).await?;
        let ws_url = format!("{}/ws/public", self.ws_host);
        let symbol = symbol.to_string();

        tokio::spawn(async move {
            let mut pacer = ReconnectPacer::new();
            loop {
                if signal_sender.receiver_count() == 0 {
                    return;
                }
                match connect_with_retry(&ws_url).await {
                    Ok((stream, _)) => {
                        let connected_at = tokio::time::Instant::now();
                        let (mut write, mut read) = stream.split();
                        let payload = json!({
                            "op": "subscribe",
                            "args": [{"channel": "tickers", "instId": symbol}],
                        });
                        if write
                            .send(Message::Text(payload.to_string().into()))
                            .await
                            .is_err()
                        {
                            pacer.session_ended(connected_at).await;
                            continue;
                        }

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
                                            let bid_price = blofin_decimal(data, "bidPrice");
                                            let ask_price = blofin_decimal(data, "askPrice");
                                            if bid_price <= Decimal::ZERO || ask_price <= Decimal::ZERO {
                                                continue;
                                            }
                                            if signal_sender.send(QuoteSignal {
                                                symbol: symbol.clone(),
                                                bid_price,
                                                ask_price,
                                                // Converted to base units so the
                                                // aggregator can compare this depth
                                                // against spot venues directly.
                                                bid_size: contracts_to_base(
                                                    blofin_decimal(data, "bidSize"),
                                                    &instrument,
                                                ),
                                                ask_size: contracts_to_base(
                                                    blofin_decimal(data, "askSize"),
                                                    &instrument,
                                                ),
                                                timestamp: chrono::Utc::now(),
                                                exchange_type: ExchangeType::BloFin,
                                            }).is_err() {
                                                // No receivers left: stop rather
                                                // than stream into the void forever.
                                                return;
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

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    fn btc_usdt() -> Instrument {
        // Real BTC-USDT metadata from /api/v1/market/instruments.
        Instrument {
            contract_value: dec!(0.001),
            lot_size: dec!(0.1),
            min_size: dec!(0.1),
            tick_size: dec!(0.1),
            is_linear: true,
        }
    }

    #[test]
    fn signature_base64_encodes_the_hex_digest_not_the_raw_digest() {
        // BloFin: base64(ascii_hex(hmac_sha256(path+method+timestamp+nonce+body))).
        // Base64-ing the raw digest (the OKX style) decodes to 32 bytes; the hex
        // form decodes to a 64-char string.
        let exchange = BloFinExchange::new("key".into(), "secret".into(), "pass".into());
        let signature = exchange.sign(
            "/api/v1/asset/balances",
            "GET",
            "1597026383085",
            "nonce",
            "",
        );

        use base64::{Engine as _, engine::general_purpose};
        let decoded = general_purpose::STANDARD.decode(&signature).unwrap();
        assert_eq!(decoded.len(), 64, "must decode to a 64-char hex STRING");
        let hex_text = String::from_utf8(decoded).unwrap();
        assert!(
            hex_text
                .chars()
                .all(|c| c.is_ascii_hexdigit() && !c.is_ascii_uppercase())
        );

        use hmac::{Hmac, Mac};
        use sha2::Sha256;
        let mut mac = Hmac::<Sha256>::new_from_slice(b"secret").unwrap();
        mac.update(b"/api/v1/asset/balancesGET1597026383085nonce");
        assert_eq!(hex_text, hex::encode(mac.finalize().into_bytes()));
    }

    #[test]
    fn blofin_is_registered_as_a_derivative() {
        // Load-bearing: a perp leg mispriced as spot would let the aggregator
        // read basis as capturable edge and mint fake P&L.
        assert!(ExchangeType::BloFin.is_derivative());
    }

    #[test]
    fn base_quantity_converts_to_contracts() {
        assert_eq!(
            base_to_contracts(dec!(0.5), &btc_usdt()).unwrap(),
            dec!(500)
        );
    }

    #[test]
    fn contracts_round_down_to_lot_size() {
        // 0.000515 BTC = 0.515 contracts → snaps DOWN to the 0.1 lot.
        assert_eq!(
            base_to_contracts(dec!(0.000515), &btc_usdt()).unwrap(),
            dec!(0.5)
        );
    }

    #[test]
    fn quantity_below_one_lot_is_rejected_not_silently_zeroed() {
        let err = base_to_contracts(dec!(0.00001), &btc_usdt()).unwrap_err();
        assert!(err.to_string().contains("smaller than one lot"));
    }

    #[test]
    fn order_book_sizes_are_converted_from_contracts_to_base_units() {
        // Real level: 7192 contracts == 7.192 BTC. Left unconverted, the fill
        // simulator would see 1000x the real depth.
        let raw = json!([["64968.4", "7192"], ["64968.5", "182"]]);
        let levels = parse_book_side(&raw, &btc_usdt());
        assert_eq!(
            levels,
            vec![(dec!(64968.4), dec!(7.192)), (dec!(64968.5), dec!(0.182))]
        );
    }

    #[test]
    fn candle_volume_is_read_from_the_base_unit_column() {
        // Real row: 598 contracts == 0.5983 BTC.
        let row: Vec<Value> = serde_json::from_str(
            r#"["1784146020000","64926.2","64944.6","64926.2","64941.9","598","0.5983","38852.30922","1"]"#,
        )
        .unwrap();
        let kline = parse_candle(&row, 60_000).unwrap();
        assert_eq!(kline.volume, dec!(0.5983));
        assert_eq!(kline.close, dec!(64941.9));
    }

    #[test]
    fn inverse_contracts_are_flagged_not_traded() {
        // BTC-USD is inverse: contractValue "1" means 1 USD, not 1 BTC.
        let row = json!({
            "instId": "BTC-USD", "contractValue": "1", "lotSize": "1", "minSize": "1",
            "tickSize": "0.1", "contractType": "inverse", "state": "live",
        });
        assert!(!parse_instrument(&row).unwrap().is_linear);
    }

    #[test]
    fn delisted_instruments_are_skipped() {
        let row = json!({
            "instId": "DEAD-USDT", "contractValue": "0.001", "lotSize": "0.1", "minSize": "0.1",
            "tickSize": "0.1", "contractType": "linear", "state": "suspend",
        });
        assert!(parse_instrument(&row).is_none());
    }

    #[test]
    fn inner_rejection_code_is_an_error_despite_top_level_success() {
        let response = json!({
            "code": "0", "msg": "success",
            "data": [{ "orderId": "", "code": "4001", "msg": "Insufficient balance" }],
        });
        let err = blofin_check_code(&response).unwrap_err();
        assert!(err.to_string().contains("Insufficient balance"));
    }

    #[test]
    fn successful_response_passes_the_code_check() {
        let response = json!({
            "code": "0", "msg": "success",
            "data": [{ "orderId": "28150801", "code": "0", "msg": "" }],
        });
        assert!(blofin_check_code(&response).is_ok());
    }

    #[test]
    fn base_step_scale_matches_the_contract_grid() {
        // 0.1 contracts * 0.001 BTC = 0.0001 BTC → quantity_scale 4.
        let instrument = btc_usdt();
        let base_step = instrument.lot_size * instrument.contract_value;
        assert_eq!(base_step, dec!(0.0001));
        assert_eq!(crate::venue_filters::step_to_scale(base_step), Some(4));
    }
}
