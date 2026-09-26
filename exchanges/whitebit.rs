//! WhiteBIT spot, REST API v4, `BTC_USDT` symbol form.
//!
//! Every private call is a POST whose JSON body carries `request` (the path)
//! and a strictly increasing `nonce`; the body is base64'd into
//! `X-TXC-PAYLOAD` and HMAC-SHA512'd (hex) into `X-TXC-SIGNATURE`.
//!
//! There is no "get one order" endpoint. An order that is still open is found
//! through the active-orders query; once it leaves the book, WhiteBIT only
//! exposes its fills (`trade-account/order`), not its final status. So a
//! closed order is reported from its fills: filled quantity and average price
//! are exact, and it reads as `Filled` if anything filled, `Canceled` if
//! nothing did. A partly-filled-then-cancelled order is therefore reported as
//! `Filled` with its true (partial) filled quantity - the quantity is what the
//! executor settles on.
//!
//! `/order/stock_market` sizes market orders in base units on both sides, so
//! market buys are supported. WhiteBIT has no FOK.

use crate::exchanges::gate::interval_millis;
use crate::exchanges::http_client::{
    build_low_latency_client, build_patient_client, decimal_field, fmt_decimal_wire, json_decimal,
    json_or_status, parse_level_pairs,
};
use crate::exchanges::signing::{base64_encode, hmac_sha512_hex};
use crate::exchanges::traits::*;
use crate::exchanges::websocket_manager::{ParsedQuote, WsKeepAlive, start_combined_json_quotes};
use async_trait::async_trait;
use reqwest::Client;
use rust_decimal::Decimal;
use serde_json::{Value, json};
use std::sync::atomic::{AtomicI64, Ordering};
use std::time::Duration;
use tokio::sync::{OnceCell, broadcast};
use uuid::Uuid;

const WHITEBIT_REST: &str = "https://whitebit.com";
const WHITEBIT_WS: &str = "wss://api.whitebit.com/ws";

pub struct WhiteBitExchange {
    client: Client,
    api_key: String,
    secret_key: String,
    base_url: String,
    last_nonce: AtomicI64,
    /// The whole-venue market list, fetched once per adapter: filters for
    /// every pair read it, and at ~390 KB a fetch per pair was ~40 MB of
    /// startup download for a 100-pair profile.
    market_list: OnceCell<Value>,
}

impl WhiteBitExchange {
    pub fn new(api_key: String, secret_key: String) -> Self {
        Self {
            client: build_low_latency_client(),
            api_key,
            secret_key,
            base_url: crate::latency::resolve_cex_base_url("whitebit", WHITEBIT_REST),
            last_nonce: AtomicI64::new(0),
            market_list: OnceCell::new(),
        }
    }

    async fn public_get(&self, path_and_query: &str) -> ExchangeResult<Value> {
        let url = format!("{}{}", self.base_url, path_and_query);
        json_or_status(self.client.get(url).send().await?).await
    }

    fn next_nonce(&self) -> i64 {
        let now = chrono::Utc::now().timestamp_millis();
        let mut last = self.last_nonce.load(Ordering::Relaxed);
        loop {
            let next = now.max(last + 1);
            match self.last_nonce.compare_exchange(last, next, Ordering::Relaxed, Ordering::Relaxed) {
                Ok(_) => return next,
                Err(actual) => last = actual,
            }
        }
    }

    async fn signed_post(&self, path: &str, mut params: Value) -> ExchangeResult<Value> {
        params["request"] = json!(path);
        params["nonce"] = json!(self.next_nonce());
        let body = params.to_string();
        let payload = base64_encode(&body);
        let signature = hmac_sha512_hex(&self.secret_key, &payload);
        let response = self
            .client
            .post(format!("{}{}", self.base_url, path))
            .header("Content-Type", "application/json")
            .header("X-TXC-APIKEY", &self.api_key)
            .header("X-TXC-PAYLOAD", payload)
            .header("X-TXC-SIGNATURE", signature)
            .body(body)
            .send()
            .await?;
        json_or_status(response).await
    }

    /// The whole-venue market list (~390 KB). It overran the 2 s low-latency
    /// deadline mid-download in live tests (2026-09-11), surfacing as a decode
    /// error, and it only runs at startup - so it goes on the patient client.
    async fn markets(&self) -> ExchangeResult<&Value> {
        self.market_list
            .get_or_try_init(|| async {
                let url = format!("{}/api/v4/public/markets", self.base_url);
                json_or_status(build_patient_client().get(url).send().await?).await
            })
            .await
    }

    async fn market(&self, symbol: &str) -> ExchangeResult<Value> {
        let markets = self.markets().await?;
        markets
            .as_array()
            .and_then(|rows| rows.iter().find(|row| row["name"].as_str() == Some(symbol)))
            .cloned()
            .ok_or_else(|| format!("WhiteBIT: unknown market {symbol}").into())
    }
}

/// Status of an order still on the book (`/api/v4/orders` row).
fn whitebit_open_order(row: &Value, symbol: &str, order_id: &str) -> OrderResponse {
    let filled = decimal_field(row, "dealStock");
    let deal_money = decimal_field(row, "dealMoney");
    OrderResponse {
        id: order_id.to_string(),
        symbol: symbol.to_string(),
        side: match row["side"].as_str() {
            Some("sell") => OrderSide::Sell,
            _ => OrderSide::Buy,
        },
        quantity: decimal_field(row, "amount"),
        filled_quantity: filled,
        price: if filled > Decimal::ZERO && deal_money > Decimal::ZERO {
            deal_money / filled
        } else {
            decimal_field(row, "price")
        },
        status: if filled > Decimal::ZERO {
            OrderStatus::PartiallyFilled
        } else {
            OrderStatus::New
        },
        created_at: chrono::Utc::now(),
    }
}

/// Status of an order that has left the book, rebuilt from its fills.
fn whitebit_closed_order(deals: &[Value], symbol: &str, order_id: &str) -> OrderResponse {
    let mut filled = Decimal::ZERO;
    let mut notional = Decimal::ZERO;
    for deal in deals {
        filled += decimal_field(deal, "amount");
        notional += decimal_field(deal, "deal");
    }
    OrderResponse {
        id: order_id.to_string(),
        symbol: symbol.to_string(),
        side: match deals.first().and_then(|d| d["side"].as_str()) {
            Some("sell") => OrderSide::Sell,
            _ => OrderSide::Buy,
        },
        quantity: filled,
        filled_quantity: filled,
        price: if filled > Decimal::ZERO {
            notional / filled
        } else {
            Decimal::ZERO
        },
        status: if filled > Decimal::ZERO {
            OrderStatus::Filled
        } else {
            OrderStatus::Canceled
        },
        created_at: chrono::Utc::now(),
    }
}

/// `bookTicker_update`: `params[0] = [ts, event_ts, market, update_id, bid,
/// bid_size, ask, ask_size]`.
fn parse_book_ticker(value: &Value) -> Option<ParsedQuote> {
    if value.get("method")?.as_str()? != "bookTicker_update" {
        return None;
    }
    let row = value.get("params")?.get(0)?;
    Some(ParsedQuote {
        symbol: row.get(2)?.as_str()?.to_string(),
        bid_price: json_decimal(row.get(4)?)?,
        bid_size: row.get(5).and_then(json_decimal).unwrap_or(Decimal::ONE),
        ask_price: json_decimal(row.get(6)?)?,
        ask_size: row.get(7).and_then(json_decimal).unwrap_or(Decimal::ONE),
    })
}

#[async_trait]
impl Exchange for WhiteBitExchange {
    fn get_type(&self) -> ExchangeType {
        ExchangeType::WhiteBIT
    }

    async fn get_symbols(&self) -> ExchangeResult<Vec<String>> {
        let markets = self.markets().await?;
        Ok(markets
            .as_array()
            .map(|rows| {
                rows.iter()
                    .filter(|row| row["type"].as_str() == Some("spot"))
                    .filter(|row| row["tradesEnabled"].as_bool().unwrap_or(false))
                    .filter_map(|row| row["name"].as_str().map(str::to_string))
                    .collect()
            })
            .unwrap_or_default())
    }

    async fn get_symbol_filters(
        &self,
        symbol: &str,
    ) -> ExchangeResult<crate::venue_filters::SymbolFilters> {
        let market = self.market(symbol).await?;
        let scale = |key: &str| -> ExchangeResult<u32> {
            json_decimal(&market[key])
                .and_then(|d| d.to_string().parse::<u32>().ok())
                .ok_or_else(|| format!("WhiteBIT {symbol}: missing {key}").into())
        };
        Ok(crate::venue_filters::SymbolFilters {
            quantity_scale: scale("stockPrec")?,
            price_scale: scale("moneyPrec")?,
            min_notional: json_decimal(&market["minTotal"]),
            min_qty: json_decimal(&market["minAmount"]),
        })
    }

    async fn get_market_data(&self, symbol: &str) -> ExchangeResult<MarketData> {
        // The v4 ticker has no bid/ask; the top of the book is the quote, and
        // `price` is its mid.
        let book = self.get_order_book(symbol, 1).await?;
        let (bid, _) = book
            .bids
            .first()
            .copied()
            .ok_or_else(|| format!("WhiteBIT {symbol}: empty bid side"))?;
        let (ask, _) = book
            .asks
            .first()
            .copied()
            .ok_or_else(|| format!("WhiteBIT {symbol}: empty ask side"))?;
        Ok(MarketData {
            symbol: symbol.to_string(),
            price: (bid + ask) / Decimal::TWO,
            bid_price: bid,
            ask_price: ask,
            volume: Decimal::ZERO,
            timestamp: chrono::Utc::now(),
        })
    }

    fn supports_order_book(&self) -> bool {
        true
    }

    async fn get_order_book(&self, symbol: &str, depth: u32) -> ExchangeResult<OrderBookData> {
        let limit = depth.clamp(1, 100);
        let book = self
            .public_get(&format!("/api/v4/public/orderbook/{symbol}?limit={limit}"))
            .await?;
        Ok(OrderBookData {
            symbol: symbol.to_string(),
            bids: parse_level_pairs(&book["bids"]),
            asks: parse_level_pairs(&book["asks"]),
        })
    }

    async fn place_order(&self, order: OrderRequest) -> ExchangeResult<OrderResponse> {
        let mut params = json!({
            "market": order.symbol,
            "side": match order.side { OrderSide::Buy => "buy", OrderSide::Sell => "sell" },
            "amount": fmt_decimal_wire(order.quantity),
        });
        let path = match order.order_type {
            OrderType::Market => "/api/v4/order/stock_market",
            OrderType::Limit => {
                let price = order.price.ok_or("WhiteBIT: limit orders require a price")?;
                params["price"] = json!(fmt_decimal_wire(price));
                match order.time_in_force {
                    Some(TimeInForce::IOC) => params["ioc"] = json!(true),
                    Some(TimeInForce::PostOnly) => params["postOnly"] = json!(true),
                    Some(TimeInForce::FOK) => {
                        return Err("WhiteBIT has no fill-or-kill order type".into());
                    }
                    _ => {}
                }
                "/api/v4/order/new"
            }
            _ => return Err("WhiteBIT: only market and limit orders are wired".into()),
        };
        let response = self.signed_post(path, params).await?;
        let order_id = response["orderId"]
            .as_i64()
            .map(|id| id.to_string())
            .or_else(|| response["orderId"].as_str().map(str::to_string))
            .ok_or_else(|| format!("WhiteBIT place_order: missing orderId in {response}"))?;
        let filled = decimal_field(&response, "dealStock");
        let left = decimal_field(&response, "left");
        Ok(OrderResponse {
            id: order_id,
            symbol: order.symbol,
            side: order.side,
            quantity: order.quantity,
            filled_quantity: filled,
            price: json_decimal(&response["price"])
                .filter(|p| *p > Decimal::ZERO)
                .unwrap_or(order.price.unwrap_or_default()),
            status: if filled > Decimal::ZERO && left.is_zero() {
                OrderStatus::Filled
            } else if filled > Decimal::ZERO {
                OrderStatus::PartiallyFilled
            } else {
                OrderStatus::New
            },
            created_at: chrono::Utc::now(),
        })
    }

    async fn cancel_order(&self, symbol: &str, order_id: &str) -> ExchangeResult<()> {
        let id: i64 = order_id
            .parse()
            .map_err(|_| format!("WhiteBIT order id is not numeric: {order_id}"))?;
        self.signed_post(
            "/api/v4/order/cancel",
            json!({ "market": symbol, "orderId": id }),
        )
        .await?;
        Ok(())
    }

    async fn get_order(&self, symbol: &str, order_id: &str) -> ExchangeResult<OrderResponse> {
        let id: i64 = order_id
            .parse()
            .map_err(|_| format!("WhiteBIT order id is not numeric: {order_id}"))?;
        let active = self
            .signed_post(
                "/api/v4/orders",
                json!({ "market": symbol, "orderId": id, "limit": 1 }),
            )
            .await?;
        if let Some(row) = active.as_array().and_then(|rows| rows.first()) {
            return Ok(whitebit_open_order(row, symbol, order_id));
        }
        let deals = self
            .signed_post(
                "/api/v4/trade-account/order",
                json!({ "orderId": id, "limit": 100 }),
            )
            .await?;
        let records = deals["records"].as_array().cloned().unwrap_or_default();
        Ok(whitebit_closed_order(&records, symbol, order_id))
    }

    async fn get_balances(&self) -> ExchangeResult<Vec<AccountBalance>> {
        let response = self
            .signed_post("/api/v4/trade-account/balance", json!({}))
            .await?;
        Ok(response
            .as_object()
            .map(|by_ticker| {
                by_ticker
                    .iter()
                    .map(|(ticker, row)| AccountBalance {
                        asset: ticker.to_uppercase(),
                        free: decimal_field(row, "available"),
                        locked: decimal_field(row, "freeze"),
                    })
                    .collect()
            })
            .unwrap_or_default())
    }

    async fn get_positions(&self) -> ExchangeResult<Vec<Position>> {
        Err("WhiteBIT positions not supported for spot".into())
    }

    async fn set_leverage(&self, _symbol: &str, _leverage: u32) -> ExchangeResult<()> {
        Err("WhiteBIT leverage not supported for spot".into())
    }

    async fn get_klines(
        &self,
        symbol: &str,
        interval: &str,
        limit: Option<u32>,
    ) -> ExchangeResult<Vec<Kline>> {
        let response = self
            .public_get(&format!(
                "/api/v1/public/kline?market={symbol}&interval={interval}&limit={}",
                limit.unwrap_or(200).clamp(1, 1440)
            ))
            .await?;
        let interval_ms = interval_millis(interval);
        // `[t_sec, open, close, high, low, stock_volume, money_volume]`.
        let mut klines: Vec<Kline> = response["result"]
            .as_array()
            .map(|rows| {
                rows.iter()
                    .filter_map(|row| {
                        let open_time = row.get(0)?.as_i64()? * 1000;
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
            .unwrap_or_default();
        klines.sort_by_key(|k| k.open_time);
        Ok(klines)
    }

    async fn start_kline_websocket(
        &self,
        _symbol: &str,
        _timeframe: &str,
        _bot_id: Uuid,
        _signal_sender: broadcast::Sender<WebSocketSignal>,
    ) -> ExchangeResult<()> {
        Err("WhiteBIT kline websocket not implemented; klines come from REST".into())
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
        for chunk in symbols.chunks(100) {
            // One market per request: a multi-market `params` list is rejected
            // as "invalid argument", while separate requests stack (verified
            // live 2026-09-11).
            start_combined_json_quotes(
                WHITEBIT_WS.to_string(),
                chunk
                    .iter()
                    .enumerate()
                    .map(|(i, s)| json!({"id": i + 1, "method": "bookTicker_subscribe", "params": [s]}))
                    .collect(),
                // WhiteBIT closes a socket that sends nothing for 60 s.
                WsKeepAlive::Json {
                    payload: json!({"id": 0, "method": "ping", "params": []}),
                    interval: Duration::from_secs(30),
                },
                ExchangeType::WhiteBIT,
                parse_book_ticker,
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
    fn book_ticker_parses_from_a_live_frame() {
        let frame: Value = serde_json::from_str(
            r#"{"method": "bookTicker_update", "params": [[1789129462.5200911, 1789129463.44152, "BTC_USDT", 15138630245, "76987.49", "0.013639", "76987.5", "0.013639"]], "id": null}"#,
        )
        .unwrap();
        let quote = parse_book_ticker(&frame).unwrap();
        assert_eq!(quote.symbol, "BTC_USDT");
        assert_eq!(quote.bid_price, dec!(76987.49));
        assert_eq!(quote.ask_price, dec!(76987.5));
    }

    #[test]
    fn closed_order_is_rebuilt_from_its_fills() {
        let deals = vec![
            json!({"amount": "0.5", "price": "100", "deal": "50", "side": "sell"}),
            json!({"amount": "0.5", "price": "102", "deal": "51", "side": "sell"}),
        ];
        let order = whitebit_closed_order(&deals, "BTC_USDT", "7");
        assert!(matches!(order.status, OrderStatus::Filled));
        assert!(matches!(order.side, OrderSide::Sell));
        assert_eq!(order.filled_quantity, dec!(1.0));
        assert_eq!(order.price, dec!(101));
    }

    #[test]
    fn closed_order_with_no_fills_was_cancelled() {
        let order = whitebit_closed_order(&[], "BTC_USDT", "7");
        assert!(matches!(order.status, OrderStatus::Canceled));
        assert_eq!(order.filled_quantity, Decimal::ZERO);
    }
}
