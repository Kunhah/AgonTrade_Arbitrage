//! Bitfinex spot ("exchange" wallet), REST + WebSocket API v2.
//!
//! Symbol form is `t` + base + quote with Bitfinex's own currency codes:
//! **USDT is `UST` and USDC is `UDC`**, and a pair where either side is longer
//! than three letters takes a colon (`tAAVE:UST`). `BTCUSDT` does not exist
//! here; `tBTCUST` does. [`bitfinex_symbol`] owns that mapping and balances map
//! back to the canonical codes, so the rest of the engine never sees `UST`.
//!
//! Quirks that matter for correctness:
//! * Order amounts are **signed**: positive buys, negative sells.
//! * Price precision is **five significant digits**, not a fixed decimal count,
//!   so the price scale depends on the current price.
//! * The WebSocket names the pair only in the subscribe acknowledgement; every
//!   later update carries just a numeric channel id, so the stream is stateful.

use crate::exchanges::http_client::{build_low_latency_client, fmt_decimal_wire, json_decimal, json_or_status};
use crate::exchanges::signing::hmac_sha384_hex;
use crate::exchanges::traits::*;
use crate::exchanges::websocket_manager::{
    FrameCodec, ParsedQuote, QuoteStreamSession, QuoteStreamSpec, WsKeepAlive, start_quote_stream,
};
use async_trait::async_trait;
use reqwest::Client;
use rust_decimal::Decimal;
use rust_decimal::prelude::ToPrimitive;
use serde_json::{Value, json};
use std::collections::HashMap;
use std::sync::atomic::{AtomicI64, Ordering};
use std::time::Duration;
use tokio::sync::{OnceCell, broadcast};
use uuid::Uuid;

const BITFINEX_PUBLIC: &str = "https://api-pub.bitfinex.com";
const BITFINEX_AUTH: &str = "https://api.bitfinex.com";
const BITFINEX_WS: &str = "wss://api-pub.bitfinex.com/ws/2";
/// Bitfinex caps public channels per connection; stay under it.
const CHANNELS_PER_CONNECTION: usize = 25;
/// Post-only flag for `EXCHANGE LIMIT` orders.
const FLAG_POST_ONLY: u32 = 4096;

fn to_bitfinex_currency(code: &str) -> String {
    match code.to_uppercase().as_str() {
        "USDT" => "UST".to_string(),
        "USDC" => "UDC".to_string(),
        other => other.to_string(),
    }
}

fn from_bitfinex_currency(code: &str) -> String {
    match code.to_uppercase().as_str() {
        "UST" => "USDT".to_string(),
        "UDC" => "USDC".to_string(),
        other => other.to_string(),
    }
}

/// Canonical `BASE`/`QUOTE` to the Bitfinex trading symbol.
pub fn bitfinex_symbol(base: &str, quote: &str) -> String {
    let (base, quote) = (to_bitfinex_currency(base), to_bitfinex_currency(quote));
    if base.len() > 3 || quote.len() > 3 {
        format!("t{base}:{quote}")
    } else {
        format!("t{base}{quote}")
    }
}

/// Decimal places that five significant digits leave at `price`.
fn five_sig_fig_scale(price: Decimal) -> u32 {
    let Some(value) = price.to_f64().filter(|v| *v > 0.0) else {
        return 8;
    };
    (5 - (value.log10().floor() as i32 + 1)).clamp(0, 8) as u32
}

pub struct BitfinexExchange {
    client: Client,
    api_key: String,
    secret_key: String,
    public_url: String,
    last_nonce: AtomicI64,
    /// `pub:info:pair` (every pair's order limits), fetched once per adapter
    /// rather than once per pair's filter lookup.
    pair_info: OnceCell<Value>,
}

impl BitfinexExchange {
    pub fn new(api_key: String, secret_key: String) -> Self {
        Self {
            client: build_low_latency_client(),
            api_key,
            secret_key,
            public_url: crate::latency::resolve_cex_base_url("bitfinex", BITFINEX_PUBLIC),
            last_nonce: AtomicI64::new(0),
            pair_info: OnceCell::new(),
        }
    }

    async fn pair_info(&self) -> ExchangeResult<&Value> {
        self.pair_info
            .get_or_try_init(|| self.public_get("/v2/conf/pub:info:pair"))
            .await
    }

    async fn public_get(&self, path_and_query: &str) -> ExchangeResult<Value> {
        let url = format!("{}{}", self.public_url, path_and_query);
        bitfinex_check(json_or_status(self.client.get(url).send().await?).await?)
    }

    /// Nonces must strictly increase per key, even for two requests issued in
    /// the same microsecond.
    fn next_nonce(&self) -> i64 {
        let now = chrono::Utc::now().timestamp_micros();
        let mut last = self.last_nonce.load(Ordering::Relaxed);
        loop {
            let next = now.max(last + 1);
            match self.last_nonce.compare_exchange(last, next, Ordering::Relaxed, Ordering::Relaxed) {
                Ok(_) => return next,
                Err(actual) => last = actual,
            }
        }
    }

    /// `path` is e.g. `v2/auth/r/wallets`; the signed string is
    /// `/api/` + path + nonce + body, HMAC-SHA384, hex.
    async fn signed_post(&self, path: &str, body: &Value) -> ExchangeResult<Value> {
        let body_str = body.to_string();
        let nonce = self.next_nonce().to_string();
        let signature = hmac_sha384_hex(
            &self.secret_key,
            &format!("/api/{path}{nonce}{body_str}"),
        );
        let response = self
            .client
            .post(format!("{BITFINEX_AUTH}/{path}"))
            .header("bfx-nonce", nonce)
            .header("bfx-apikey", &self.api_key)
            .header("bfx-signature", signature)
            .header("Content-Type", "application/json")
            .body(body_str)
            .send()
            .await?;
        bitfinex_check(json_or_status(response).await?)
    }

    fn map_interval(interval: &str) -> Option<&'static str> {
        Some(match interval {
            "1m" => "1m",
            "5m" => "5m",
            "15m" => "15m",
            "30m" => "30m",
            "1h" => "1h",
            "6h" => "6h",
            "12h" => "12h",
            "1d" => "1D",
            "1w" => "1W",
            _ => return None,
        })
    }
}

/// Errors arrive as `["error", code, "message"]`.
fn bitfinex_check(response: Value) -> ExchangeResult<Value> {
    if response.get(0).and_then(Value::as_str) == Some("error") {
        return Err(format!(
            "Bitfinex error {}: {}",
            response.get(1).map(Value::to_string).unwrap_or_default(),
            response.get(2).and_then(Value::as_str).unwrap_or("")
        )
        .into());
    }
    Ok(response)
}

/// Parse a v2 order array:
/// `[ID, GID, CID, SYMBOL, MTS_CREATE, MTS_UPDATE, AMOUNT, AMOUNT_ORIG, TYPE,
///   TYPE_PREV, MTS_TIF, _, FLAGS, STATUS, _, _, PRICE, PRICE_AVG, ...]`.
/// `AMOUNT` is what *remains*, signed like `AMOUNT_ORIG`.
fn parse_order(row: &Value, fallback_symbol: &str) -> ExchangeResult<OrderResponse> {
    let id = row
        .get(0)
        .and_then(Value::as_i64)
        .ok_or_else(|| format!("Bitfinex order missing id: {row}"))?;
    let remaining = row.get(6).and_then(json_decimal).unwrap_or_default();
    let original = row.get(7).and_then(json_decimal).unwrap_or_default();
    let filled = original.abs() - remaining.abs();
    let status_text = row.get(13).and_then(Value::as_str).unwrap_or("");
    let status = if status_text.starts_with("EXECUTED") {
        OrderStatus::Filled
    } else if status_text.starts_with("PARTIALLY FILLED") {
        OrderStatus::PartiallyFilled
    } else if status_text.starts_with("ACTIVE") {
        OrderStatus::New
    } else if status_text.contains("CANCELED") {
        OrderStatus::Canceled
    } else {
        OrderStatus::Rejected
    };
    let average = row.get(17).and_then(json_decimal).unwrap_or_default();
    Ok(OrderResponse {
        id: id.to_string(),
        symbol: row
            .get(3)
            .and_then(Value::as_str)
            .unwrap_or(fallback_symbol)
            .to_string(),
        side: if original.is_sign_negative() {
            OrderSide::Sell
        } else {
            OrderSide::Buy
        },
        quantity: original.abs(),
        filled_quantity: filled.max(Decimal::ZERO),
        price: if average > Decimal::ZERO {
            average
        } else {
            row.get(16).and_then(json_decimal).unwrap_or_default()
        },
        status,
        created_at: chrono::Utc::now(),
    })
}

/// The top of one pair's book as the `book` channel (P0, len 1) reports it.
#[derive(Default)]
struct TopOfBook {
    symbol: String,
    bid: Option<(Decimal, Decimal)>,
    ask: Option<(Decimal, Decimal)>,
}

impl TopOfBook {
    /// Apply one `[PRICE, COUNT, AMOUNT]` level: positive amount is the bid
    /// side, negative the ask; `COUNT == 0` removes the level, after which the
    /// venue sends whichever level became the new top.
    fn apply(&mut self, level: &Value) {
        let (Some(price), Some(count), Some(amount)) = (
            level.get(0).and_then(json_decimal),
            level.get(1).and_then(json_decimal),
            level.get(2).and_then(json_decimal),
        ) else {
            return;
        };
        let side = if amount > Decimal::ZERO {
            &mut self.bid
        } else {
            &mut self.ask
        };
        if count.is_zero() {
            if side.is_some_and(|(top, _)| top == price) {
                *side = None;
            }
        } else {
            *side = Some((price, amount.abs()));
        }
    }

    fn quote(&self) -> Option<ParsedQuote> {
        let (bid_price, bid_size) = self.bid?;
        let (ask_price, ask_size) = self.ask?;
        Some(ParsedQuote {
            symbol: self.symbol.clone(),
            bid_price,
            ask_price,
            bid_size,
            ask_size,
        })
    }
}

/// Per-connection state: channel id to that pair's top of book. The `ticker`
/// channel carries the same prices but is throttled to a couple of updates in
/// ten seconds; the length-1 `book` channel ticks several times a second
/// (measured 2026-09-11), at the cost of being incremental.
#[derive(Default)]
struct BitfinexSession {
    channels: HashMap<i64, TopOfBook>,
}

impl QuoteStreamSession for BitfinexSession {
    fn on_frame(&mut self, frame: &str, _replies: &mut Vec<String>) -> Vec<ParsedQuote> {
        let Ok(value) = serde_json::from_str::<Value>(frame) else {
            return Vec::new();
        };
        if value.get("event").and_then(Value::as_str) == Some("subscribed") {
            if let (Some(id), Some(symbol)) = (
                value.get("chanId").and_then(Value::as_i64),
                value.get("symbol").and_then(Value::as_str),
            ) {
                self.channels.insert(
                    id,
                    TopOfBook {
                        symbol: symbol.to_string(),
                        ..TopOfBook::default()
                    },
                );
            }
            return Vec::new();
        }
        // Snapshot `[chanId, [[P,C,A], [P,C,A]]]`, update `[chanId, [P,C,A]]`,
        // heartbeat `[chanId, "hb"]`.
        let Some(book) = value
            .get(0)
            .and_then(Value::as_i64)
            .and_then(|id| self.channels.get_mut(&id))
        else {
            return Vec::new();
        };
        let Some(payload) = value.get(1).and_then(Value::as_array) else {
            return Vec::new();
        };
        if payload.first().is_some_and(Value::is_array) {
            book.bid = None;
            book.ask = None;
            payload.iter().for_each(|level| book.apply(level));
        } else {
            book.apply(&value[1]);
        }
        book.quote().into_iter().collect()
    }
}

#[async_trait]
impl Exchange for BitfinexExchange {
    fn get_type(&self) -> ExchangeType {
        ExchangeType::Bitfinex
    }

    async fn get_symbols(&self) -> ExchangeResult<Vec<String>> {
        let response = self.public_get("/v2/conf/pub:list:pair:exchange").await?;
        Ok(response
            .get(0)
            .and_then(Value::as_array)
            .map(|pairs| {
                pairs
                    .iter()
                    .filter_map(|p| p.as_str().map(|p| format!("t{p}")))
                    .collect()
            })
            .unwrap_or_default())
    }

    async fn get_symbol_filters(
        &self,
        symbol: &str,
    ) -> ExchangeResult<crate::venue_filters::SymbolFilters> {
        let pair = symbol.trim_start_matches('t');
        let info = self.pair_info().await?;
        // `[[[PAIR, [_, _, _, MIN_ORDER, MAX_ORDER, ...]], ...]]`
        let min_qty = info
            .get(0)
            .and_then(Value::as_array)
            .and_then(|rows| {
                rows.iter()
                    .find(|row| row.get(0).and_then(Value::as_str) == Some(pair))
            })
            .and_then(|row| row.get(1)?.get(3))
            .and_then(json_decimal);
        let market = self.get_market_data(symbol).await?;
        Ok(crate::venue_filters::SymbolFilters {
            // Amounts accept 8 decimals on every pair.
            quantity_scale: 8,
            price_scale: five_sig_fig_scale(market.price),
            min_notional: None,
            min_qty,
        })
    }

    async fn get_market_data(&self, symbol: &str) -> ExchangeResult<MarketData> {
        // `[BID, BID_SIZE, ASK, ASK_SIZE, DAILY_CHANGE, DAILY_CHANGE_REL,
        //   LAST_PRICE, VOLUME, HIGH, LOW]`
        let ticker = self.public_get(&format!("/v2/ticker/{symbol}")).await?;
        let field = |i: usize| ticker.get(i).and_then(json_decimal).unwrap_or_default();
        Ok(MarketData {
            symbol: symbol.to_string(),
            price: field(6),
            bid_price: field(0),
            ask_price: field(2),
            volume: field(7),
            timestamp: chrono::Utc::now(),
        })
    }

    fn supports_order_book(&self) -> bool {
        true
    }

    async fn get_order_book(&self, symbol: &str, depth: u32) -> ExchangeResult<OrderBookData> {
        // `len` accepts only 1, 25 or 100.
        let len = match depth {
            0..=1 => 1,
            2..=25 => 25,
            _ => 100,
        };
        let rows = self
            .public_get(&format!("/v2/book/{symbol}/P0?len={len}"))
            .await?;
        // `[PRICE, COUNT, AMOUNT]`: positive amount is a bid, negative an ask.
        let mut bids = Vec::new();
        let mut asks = Vec::new();
        for row in rows.as_array().unwrap_or(&vec![]) {
            let (Some(price), Some(amount)) =
                (row.get(0).and_then(json_decimal), row.get(2).and_then(json_decimal))
            else {
                continue;
            };
            if amount > Decimal::ZERO {
                bids.push((price, amount));
            } else if amount < Decimal::ZERO {
                asks.push((price, -amount));
            }
        }
        bids.sort_by(|a, b| b.0.cmp(&a.0));
        asks.sort_by(|a, b| a.0.cmp(&b.0));
        Ok(OrderBookData {
            symbol: symbol.to_string(),
            bids,
            asks,
        })
    }

    async fn place_order(&self, order: OrderRequest) -> ExchangeResult<OrderResponse> {
        let signed_amount = match order.side {
            OrderSide::Buy => order.quantity,
            OrderSide::Sell => -order.quantity,
        };
        let mut body = json!({
            "symbol": order.symbol,
            "amount": fmt_decimal_wire(signed_amount),
        });
        match order.order_type {
            OrderType::Market => body["type"] = json!("EXCHANGE MARKET"),
            OrderType::Limit => {
                let price = order.price.ok_or("Bitfinex: limit orders require a price")?;
                body["price"] = json!(fmt_decimal_wire(price));
                body["type"] = json!(match order.time_in_force {
                    Some(TimeInForce::IOC) => "EXCHANGE IOC",
                    Some(TimeInForce::FOK) => "EXCHANGE FOK",
                    _ => "EXCHANGE LIMIT",
                });
                if order.time_in_force == Some(TimeInForce::PostOnly) {
                    body["flags"] = json!(FLAG_POST_ONLY);
                }
            }
            _ => return Err("Bitfinex: only market and limit orders are wired".into()),
        }
        // Notification: `[MTS, TYPE, MSG_ID, null, [ORDER, ...], CODE, STATUS, TEXT]`.
        let response = self.signed_post("v2/auth/w/order/submit", &body).await?;
        if response.get(6).and_then(Value::as_str) != Some("SUCCESS") {
            return Err(format!(
                "Bitfinex rejected order: {}",
                response.get(7).and_then(Value::as_str).unwrap_or("unknown reason")
            )
            .into());
        }
        let row = response
            .get(4)
            .and_then(|orders| orders.get(0))
            .ok_or("Bitfinex place_order: notification carried no order")?;
        parse_order(row, &order.symbol)
    }

    async fn cancel_order(&self, _symbol: &str, order_id: &str) -> ExchangeResult<()> {
        let id: i64 = order_id
            .parse()
            .map_err(|_| format!("Bitfinex order id is not numeric: {order_id}"))?;
        self.signed_post("v2/auth/w/order/cancel", &json!({ "id": id }))
            .await?;
        Ok(())
    }

    async fn get_order(&self, symbol: &str, order_id: &str) -> ExchangeResult<OrderResponse> {
        let id: i64 = order_id
            .parse()
            .map_err(|_| format!("Bitfinex order id is not numeric: {order_id}"))?;
        let filter = json!({ "id": [id] });
        // Live orders and finished ones are separate endpoints.
        let active = self.signed_post("v2/auth/r/orders", &filter).await?;
        if let Some(row) = active.get(0) {
            return parse_order(row, symbol);
        }
        let history = self
            .signed_post(&format!("v2/auth/r/orders/{symbol}/hist"), &filter)
            .await?;
        let row = history
            .get(0)
            .ok_or_else(|| format!("Bitfinex get_order: order {order_id} not found"))?;
        parse_order(row, symbol)
    }

    async fn get_balances(&self) -> ExchangeResult<Vec<AccountBalance>> {
        // `[WALLET_TYPE, CURRENCY, BALANCE, UNSETTLED_INTEREST, AVAILABLE, ...]`
        let wallets = self.signed_post("v2/auth/r/wallets", &json!({})).await?;
        Ok(wallets
            .as_array()
            .map(|rows| {
                rows.iter()
                    .filter(|row| row.get(0).and_then(Value::as_str) == Some("exchange"))
                    .filter_map(|row| {
                        let total = row.get(2).and_then(json_decimal)?;
                        // AVAILABLE can be null until Bitfinex computes it; the
                        // total is then the best available figure.
                        let free = row.get(4).and_then(json_decimal).unwrap_or(total);
                        Some(AccountBalance {
                            asset: from_bitfinex_currency(row.get(1)?.as_str()?),
                            free,
                            locked: (total - free).max(Decimal::ZERO),
                        })
                    })
                    .collect()
            })
            .unwrap_or_default())
    }

    async fn get_positions(&self) -> ExchangeResult<Vec<Position>> {
        Err("Bitfinex positions not supported for spot".into())
    }

    async fn set_leverage(&self, _symbol: &str, _leverage: u32) -> ExchangeResult<()> {
        Err("Bitfinex leverage not supported for spot".into())
    }

    async fn get_klines(
        &self,
        symbol: &str,
        interval: &str,
        limit: Option<u32>,
    ) -> ExchangeResult<Vec<Kline>> {
        let timeframe = Self::map_interval(interval)
            .ok_or_else(|| format!("Bitfinex has no {interval} candles"))?;
        let rows = self
            .public_get(&format!(
                "/v2/candles/trade:{timeframe}:{symbol}/hist?limit={}&sort=1",
                limit.unwrap_or(200).clamp(1, 10_000)
            ))
            .await?;
        let interval_ms = crate::exchanges::gate::interval_millis(interval);
        // `[MTS, OPEN, CLOSE, HIGH, LOW, VOLUME]`
        Ok(rows
            .as_array()
            .map(|rows| {
                rows.iter()
                    .filter_map(|row| {
                        let open_time = row.get(0)?.as_i64()?;
                        Some(Kline {
                            open_time,
                            close_time: open_time + interval_ms,
                            open: json_decimal(row.get(1)?)?,
                            close: json_decimal(row.get(2)?)?,
                            high: json_decimal(row.get(3)?)?,
                            low: json_decimal(row.get(4)?)?,
                            volume: json_decimal(row.get(5)?)?,
                        })
                    })
                    .collect()
            })
            .unwrap_or_default())
    }

    async fn start_kline_websocket(
        &self,
        _symbol: &str,
        _timeframe: &str,
        _bot_id: Uuid,
        _signal_sender: broadcast::Sender<WebSocketSignal>,
    ) -> ExchangeResult<()> {
        Err("Bitfinex kline websocket not implemented; klines come from REST".into())
    }

    async fn start_quote_websocket(
        &self,
        symbol: &str,
        signal_sender: broadcast::Sender<QuoteSignal>,
    ) -> ExchangeResult<()> {
        self.start_quote_websocket_batch(&[symbol.to_string()], signal_sender)
            .await
            .map(|_| ())
    }

    async fn start_quote_websocket_batch(
        &self,
        symbols: &[String],
        signal_sender: broadcast::Sender<QuoteSignal>,
    ) -> ExchangeResult<bool> {
        if symbols.is_empty() {
            return Ok(false);
        }
        for chunk in symbols.chunks(CHANNELS_PER_CONNECTION) {
            start_quote_stream(
                QuoteStreamSpec {
                    url: BITFINEX_WS.to_string(),
                    subscribe: chunk
                        .iter()
                        .map(|s| {
                            json!({"event": "subscribe", "channel": "book", "symbol": s,
                                   "prec": "P0", "len": "1"})
                            .to_string()
                        })
                        .collect(),
                    subscribe_delay: Duration::ZERO,
                    keep_alive: WsKeepAlive::Frame {
                        interval: Duration::from_secs(20),
                    },
                    codec: FrameCodec::Text,
                    exchange_type: ExchangeType::Bitfinex,
                },
                BitfinexSession::default,
                signal_sender.clone(),
            );
        }
        Ok(true)
    }

    async fn stop_kline_websocket(&self, _bot_id: Uuid) -> ExchangeResult<()> {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    #[test]
    fn symbols_use_bitfinex_currency_codes() {
        assert_eq!(bitfinex_symbol("BTC", "USDT"), "tBTCUST");
        assert_eq!(bitfinex_symbol("ETH", "USD"), "tETHUSD");
        assert_eq!(bitfinex_symbol("AAVE", "USDT"), "tAAVE:UST");
        assert_eq!(from_bitfinex_currency("UST"), "USDT");
    }

    #[test]
    fn price_scale_follows_five_significant_digits() {
        assert_eq!(five_sig_fig_scale(dec!(77003)), 0);
        assert_eq!(five_sig_fig_scale(dec!(2456.7)), 1);
        assert_eq!(five_sig_fig_scale(dec!(0.52461)), 5);
        assert_eq!(five_sig_fig_scale(dec!(0.00068013)), 8);
    }

    #[test]
    fn top_of_book_follows_live_snapshot_and_updates() {
        // Frames captured from the live P0/len-1 book channel.
        let mut session = BitfinexSession::default();
        let mut replies = Vec::new();
        assert!(session
            .on_frame(
                r#"{"event":"subscribed","channel":"book","chanId":295420,"symbol":"tBTCUST","prec":"P0","freq":"F0","len":"1","pair":"BTCUST"}"#,
                &mut replies
            )
            .is_empty());
        let snapshot = session.on_frame(
            r#"[295420,[[77253,1,0.03867512],[77262,1,-0.00463886]]]"#,
            &mut replies,
        );
        assert_eq!(snapshot[0].symbol, "tBTCUST");
        assert_eq!(snapshot[0].bid_price, dec!(77253));
        assert_eq!(snapshot[0].ask_price, dec!(77262));
        assert_eq!(snapshot[0].ask_size, dec!(0.00463886));

        // The best ask is removed: no quote until its replacement arrives.
        assert!(session.on_frame(r#"[295420,[77262,0,-1]]"#, &mut replies).is_empty());
        let replaced = session.on_frame(r#"[295420,[77261,2,-0.06996368]]"#, &mut replies);
        assert_eq!(replaced[0].ask_price, dec!(77261));
        assert_eq!(replaced[0].bid_price, dec!(77253));

        assert!(session.on_frame(r#"[295420,"hb"]"#, &mut replies).is_empty());
        // An update for a channel we never saw acknowledged is not guessed at.
        assert!(session.on_frame(r#"[1,[1,1,2]]"#, &mut replies).is_empty());
    }

    #[test]
    fn sell_order_fill_is_measured_from_signed_amounts() {
        let row: Value = serde_json::from_str(
            r#"[123,null,1,"tBTCUST",1,2,-0.25,-1.0,"EXCHANGE LIMIT",null,null,null,0,"PARTIALLY FILLED @ 77000.0(-0.75)",null,null,77000.0,77000.0]"#,
        )
        .unwrap();
        let order = parse_order(&row, "tBTCUST").unwrap();
        assert!(matches!(order.side, OrderSide::Sell));
        assert!(matches!(order.status, OrderStatus::PartiallyFilled));
        assert_eq!(order.quantity, dec!(1.0));
        assert_eq!(order.filled_quantity, dec!(0.75));
    }

    #[test]
    fn error_array_is_an_error() {
        let err = bitfinex_check(json!(["error", 10100, "apikey: invalid"])).unwrap_err();
        assert!(err.to_string().contains("apikey: invalid"));
    }
}
