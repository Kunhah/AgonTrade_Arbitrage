//! HTX (formerly Huobi) spot, lowercase `btcusdt` symbol form.
//!
//! HTX differs from every other venue here in three ways that each fail
//! quietly if missed:
//!
//! 1. **Signature v2 lives in the query string.** Credentials, method and
//!    version go in as query parameters, sorted, and the prehash is
//!    `METHOD\nhost\npath\nsorted_query`. The host is part of the hash, so it is
//!    derived from whichever base URL the endpoint racer adopted.
//! 2. **Orders need an account id**, not just a key: the spot account's numeric
//!    id is fetched once and cached.
//! 3. **The market WebSocket is gzip-compressed and pings at the application
//!    level** (`{"ping": n}` must be answered with `{"pong": n}`), inside the
//!    compression. A driver that only reads text frames is dropped every few
//!    seconds.
//!
//! A market BUY is sized in the quote currency and is refused, as on Gate.

use crate::exchanges::gate::interval_millis;
use crate::exchanges::http_client::{
    build_low_latency_client, decimal_field, fmt_decimal_wire, json_decimal, json_or_status,
    parse_level_pairs,
};
use crate::exchanges::signing::{hmac_sha256_base64, percent_encode, sorted_query};
use crate::exchanges::traits::*;
use crate::exchanges::websocket_manager::{
    FrameCodec, ParsedQuote, QuoteStreamSession, QuoteStreamSpec, WsKeepAlive, start_quote_stream,
};
use async_trait::async_trait;
use reqwest::{Client, Method};
use rust_decimal::Decimal;
use serde_json::{Value, json};
use std::collections::HashMap;
use std::time::Duration;
use tokio::sync::{OnceCell, broadcast};
use uuid::Uuid;

const HTX_REST: &str = "https://api.huobi.pro";
const HTX_WS: &str = "wss://api.huobi.pro/ws";

pub struct HtxExchange {
    client: Client,
    api_key: String,
    secret_key: String,
    base_url: String,
    account_id: OnceCell<String>,
}

fn htx_check(response: Value) -> ExchangeResult<Value> {
    // v1 endpoints answer `status: "ok"`; market-data v2 answers `code: 200`.
    let ok = response.get("status").and_then(Value::as_str) == Some("ok")
        || response.get("code").and_then(Value::as_i64) == Some(200);
    if ok {
        return Ok(response);
    }
    let code = response
        .get("err-code")
        .or_else(|| response.get("code"))
        .map(Value::to_string)
        .unwrap_or_default();
    let msg = response
        .get("err-msg")
        .or_else(|| response.get("message"))
        .and_then(Value::as_str)
        .unwrap_or("");
    Err(format!("HTX error {code}: {msg}").into())
}

/// The `METHOD\nhost\npath\nquery` string HTX's signature v2 hashes.
fn htx_prehash(method: &str, host: &str, path: &str, query: &str) -> String {
    format!("{method}\n{host}\n{path}\n{query}")
}

impl HtxExchange {
    pub fn new(api_key: String, secret_key: String) -> Self {
        Self {
            client: build_low_latency_client(),
            api_key,
            secret_key,
            base_url: crate::latency::resolve_cex_base_url("htx", HTX_REST),
            account_id: OnceCell::new(),
        }
    }

    fn host(&self) -> &str {
        self.base_url
            .trim_start_matches("https://")
            .trim_end_matches('/')
    }

    async fn public_get(&self, path_and_query: &str) -> ExchangeResult<Value> {
        let url = format!("{}{}", self.base_url, path_and_query);
        htx_check(json_or_status(self.client.get(url).send().await?).await?)
    }

    /// `params` are GET parameters (signed); POST bodies are JSON and unsigned.
    async fn signed(
        &self,
        method: Method,
        path: &str,
        params: &[(&str, String)],
        body: Option<&Value>,
    ) -> ExchangeResult<Value> {
        let mut query_params: Vec<(&str, String)> = vec![
            ("AccessKeyId", self.api_key.clone()),
            ("SignatureMethod", "HmacSHA256".to_string()),
            ("SignatureVersion", "2".to_string()),
            (
                "Timestamp",
                chrono::Utc::now().format("%Y-%m-%dT%H:%M:%S").to_string(),
            ),
        ];
        query_params.extend(params.iter().cloned());
        let query = sorted_query(&query_params);
        let signature = hmac_sha256_base64(
            &self.secret_key,
            &htx_prehash(method.as_str(), self.host(), path, &query),
        );
        let url = format!(
            "{}{}?{}&Signature={}",
            self.base_url,
            path,
            query,
            percent_encode(&signature)
        );
        let mut request = self
            .client
            .request(method, url)
            .header("Content-Type", "application/json");
        if let Some(body) = body {
            request = request.body(body.to_string());
        }
        htx_check(json_or_status(request.send().await?).await?)
    }

    async fn spot_account_id(&self) -> ExchangeResult<String> {
        self.account_id
            .get_or_try_init(|| async {
                let response = self
                    .signed(Method::GET, "/v1/account/accounts", &[], None)
                    .await?;
                response["data"]
                    .as_array()
                    .and_then(|rows| {
                        rows.iter()
                            .find(|row| row["type"].as_str() == Some("spot"))
                    })
                    .and_then(|row| row["id"].as_i64())
                    .map(|id| id.to_string())
                    .ok_or_else(|| "HTX: no spot account on this API key".into())
            })
            .await
            .cloned()
    }

    fn map_interval(interval: &str) -> &'static str {
        match interval {
            "1m" => "1min",
            "5m" => "5min",
            "15m" => "15min",
            "30m" => "30min",
            "1h" => "60min",
            "4h" => "4hour",
            "1d" => "1day",
            "1w" => "1week",
            _ => "1min",
        }
    }
}

fn htx_order(data: &Value, symbol: &str, order_id: &str) -> OrderResponse {
    // Current responses say `filled-*`; older ones `field-*` (sic). Read both.
    let filled = json_decimal(&data["filled-amount"])
        .or_else(|| json_decimal(&data["field-amount"]))
        .unwrap_or(Decimal::ZERO);
    let filled_cash = json_decimal(&data["filled-cash-amount"])
        .or_else(|| json_decimal(&data["field-cash-amount"]))
        .unwrap_or(Decimal::ZERO);
    let status = match data["state"].as_str().unwrap_or("") {
        "filled" => OrderStatus::Filled,
        "partial-filled" => OrderStatus::PartiallyFilled,
        "canceled" | "partial-canceled" => OrderStatus::Canceled,
        "created" | "submitted" | "canceling" | "pre-submitted" => OrderStatus::New,
        other => {
            tracing::warn!(target: "htx", status = other, "unknown HTX order state; treating as New");
            OrderStatus::New
        }
    };
    let order_type = data["type"].as_str().unwrap_or("");
    OrderResponse {
        id: order_id.to_string(),
        symbol: symbol.to_string(),
        side: if order_type.starts_with("sell") {
            OrderSide::Sell
        } else {
            OrderSide::Buy
        },
        quantity: decimal_field(data, "amount"),
        filled_quantity: filled,
        price: if filled > Decimal::ZERO {
            filled_cash / filled
        } else {
            decimal_field(data, "price")
        },
        status,
        created_at: chrono::Utc::now(),
    }
}

/// Per-connection HTX stream state: nothing to remember, but the pings are
/// application-level and must be echoed as pongs.
struct HtxSession;

impl QuoteStreamSession for HtxSession {
    fn on_frame(&mut self, frame: &str, replies: &mut Vec<String>) -> Vec<ParsedQuote> {
        let Ok(value) = serde_json::from_str::<Value>(frame) else {
            return Vec::new();
        };
        if let Some(ping) = value.get("ping") {
            replies.push(json!({ "pong": ping }).to_string());
            return Vec::new();
        }
        parse_bbo(&value).into_iter().collect()
    }
}

fn parse_bbo(value: &Value) -> Option<ParsedQuote> {
    let tick = value.get("tick")?;
    if !value.get("ch")?.as_str()?.ends_with(".bbo") {
        return None;
    }
    Some(ParsedQuote {
        symbol: tick.get("symbol")?.as_str()?.to_string(),
        bid_price: json_decimal(tick.get("bid")?)?,
        ask_price: json_decimal(tick.get("ask")?)?,
        bid_size: tick.get("bidSize").and_then(json_decimal).unwrap_or(Decimal::ONE),
        ask_size: tick.get("askSize").and_then(json_decimal).unwrap_or(Decimal::ONE),
    })
}

#[async_trait]
impl Exchange for HtxExchange {
    fn get_type(&self) -> ExchangeType {
        ExchangeType::HTX
    }

    async fn get_symbols(&self) -> ExchangeResult<Vec<String>> {
        let response = self
            .public_get("/v1/settings/common/market-symbols")
            .await?;
        Ok(response["data"]
            .as_array()
            .map(|rows| {
                rows.iter()
                    .filter(|row| row["state"].as_str() == Some("online"))
                    .filter_map(|row| row["symbol"].as_str().map(str::to_string))
                    .collect()
            })
            .unwrap_or_default())
    }

    async fn get_symbol_filters(
        &self,
        symbol: &str,
    ) -> ExchangeResult<crate::venue_filters::SymbolFilters> {
        let response = self
            .public_get(&format!(
                "/v1/settings/common/market-symbols?symbols={symbol}"
            ))
            .await?;
        let entry = response["data"]
            .as_array()
            .and_then(|rows| rows.first())
            .ok_or_else(|| format!("HTX {symbol}: no symbol entry"))?;
        // `pp`/`ap` are price/amount decimal places; `minov` is the minimum
        // order value in quote, `minoa` the minimum amount in base.
        Ok(crate::venue_filters::SymbolFilters {
            quantity_scale: entry["ap"]
                .as_u64()
                .ok_or_else(|| format!("HTX {symbol}: missing ap"))? as u32,
            price_scale: entry["pp"]
                .as_u64()
                .ok_or_else(|| format!("HTX {symbol}: missing pp"))? as u32,
            min_notional: json_decimal(&entry["minov"]),
            min_qty: json_decimal(&entry["minoa"]),
        })
    }

    async fn get_market_data(&self, symbol: &str) -> ExchangeResult<MarketData> {
        let response = self
            .public_get(&format!("/market/detail/merged?symbol={symbol}"))
            .await?;
        let tick = &response["tick"];
        let first = |key: &str| tick[key].get(0).and_then(json_decimal).unwrap_or_default();
        Ok(MarketData {
            symbol: symbol.to_string(),
            price: decimal_field(tick, "close"),
            bid_price: first("bid"),
            ask_price: first("ask"),
            // `amount` is base-currency volume; `vol` is quote.
            volume: decimal_field(tick, "amount"),
            timestamp: chrono::Utc::now(),
        })
    }

    fn supports_order_book(&self) -> bool {
        true
    }

    async fn get_order_book(&self, symbol: &str, depth: u32) -> ExchangeResult<OrderBookData> {
        // `depth` accepts only 5, 10 or 20; omitting it returns 150 levels.
        let depth_param = match depth {
            0..=5 => "&depth=5",
            6..=10 => "&depth=10",
            11..=20 => "&depth=20",
            _ => "",
        };
        let response = self
            .public_get(&format!(
                "/market/depth?symbol={symbol}&type=step0{depth_param}"
            ))
            .await?;
        Ok(OrderBookData {
            symbol: symbol.to_string(),
            bids: parse_level_pairs(&response["tick"]["bids"]),
            asks: parse_level_pairs(&response["tick"]["asks"]),
        })
    }

    async fn place_order(&self, order: OrderRequest) -> ExchangeResult<OrderResponse> {
        let side = match order.side {
            OrderSide::Buy => "buy",
            OrderSide::Sell => "sell",
        };
        let kind = match (&order.order_type, order.time_in_force.as_ref()) {
            (OrderType::Market, _) if matches!(order.side, OrderSide::Buy) => {
                return Err("HTX sizes market BUY orders in the quote currency; the engine \
                            sizes in base units, so use a limit IOC order instead"
                    .into());
            }
            (OrderType::Market, _) => "market",
            (OrderType::Limit, Some(TimeInForce::IOC)) => "ioc",
            (OrderType::Limit, Some(TimeInForce::FOK)) => "limit-fok",
            (OrderType::Limit, Some(TimeInForce::PostOnly)) => "limit-maker",
            (OrderType::Limit, _) => "limit",
            _ => return Err("HTX: only market and limit orders are wired".into()),
        };
        let mut body = json!({
            "account-id": self.spot_account_id().await?,
            "symbol": order.symbol,
            "type": format!("{side}-{kind}"),
            "amount": fmt_decimal_wire(order.quantity),
        });
        if matches!(order.order_type, OrderType::Limit) {
            let price = order.price.ok_or("HTX: limit orders require a price")?;
            body["price"] = json!(fmt_decimal_wire(price));
        }
        let response = self
            .signed(Method::POST, "/v1/order/orders/place", &[], Some(&body))
            .await?;
        let order_id = response["data"]
            .as_str()
            .map(str::to_string)
            .or_else(|| response["data"].as_i64().map(|id| id.to_string()))
            .ok_or("HTX place_order: missing order id")?;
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

    async fn cancel_order(&self, _symbol: &str, order_id: &str) -> ExchangeResult<()> {
        self.signed(
            Method::POST,
            &format!("/v1/order/orders/{order_id}/submitcancel"),
            &[],
            Some(&json!({})),
        )
        .await?;
        Ok(())
    }

    async fn get_order(&self, symbol: &str, order_id: &str) -> ExchangeResult<OrderResponse> {
        let response = self
            .signed(
                Method::GET,
                &format!("/v1/order/orders/{order_id}"),
                &[],
                None,
            )
            .await?;
        Ok(htx_order(&response["data"], symbol, order_id))
    }

    async fn get_balances(&self) -> ExchangeResult<Vec<AccountBalance>> {
        let account_id = self.spot_account_id().await?;
        let response = self
            .signed(
                Method::GET,
                &format!("/v1/account/accounts/{account_id}/balance"),
                &[],
                None,
            )
            .await?;
        // One row per (currency, trade|frozen); fold them into one balance.
        let mut by_asset: HashMap<String, AccountBalance> = HashMap::new();
        for row in response["data"]["list"].as_array().unwrap_or(&vec![]) {
            let Some(currency) = row["currency"].as_str() else {
                continue;
            };
            let amount = decimal_field(row, "balance");
            let entry = by_asset
                .entry(currency.to_uppercase())
                .or_insert_with(|| AccountBalance {
                    asset: currency.to_uppercase(),
                    free: Decimal::ZERO,
                    locked: Decimal::ZERO,
                });
            match row["type"].as_str() {
                Some("trade") => entry.free += amount,
                Some("frozen") => entry.locked += amount,
                _ => {}
            }
        }
        Ok(by_asset
            .into_values()
            .filter(|b| b.free > Decimal::ZERO || b.locked > Decimal::ZERO)
            .collect())
    }

    async fn get_positions(&self) -> ExchangeResult<Vec<Position>> {
        Err("HTX positions not supported for spot".into())
    }

    async fn set_leverage(&self, _symbol: &str, _leverage: u32) -> ExchangeResult<()> {
        Err("HTX leverage not supported for spot".into())
    }

    async fn get_klines(
        &self,
        symbol: &str,
        interval: &str,
        limit: Option<u32>,
    ) -> ExchangeResult<Vec<Kline>> {
        let response = self
            .public_get(&format!(
                "/market/history/kline?symbol={symbol}&period={}&size={}",
                Self::map_interval(interval),
                limit.unwrap_or(200).clamp(1, 2000)
            ))
            .await?;
        let interval_ms = interval_millis(interval);
        let mut klines: Vec<Kline> = response["data"]
            .as_array()
            .map(|rows| {
                rows.iter()
                    .filter_map(|row| {
                        let open_time = row["id"].as_i64()? * 1000;
                        Some(Kline {
                            open_time,
                            close_time: open_time + interval_ms,
                            open: json_decimal(&row["open"])?,
                            high: json_decimal(&row["high"])?,
                            low: json_decimal(&row["low"])?,
                            close: json_decimal(&row["close"])?,
                            // `amount` is base volume; `vol` is quote.
                            volume: json_decimal(&row["amount"])?,
                        })
                    })
                    .collect()
            })
            .unwrap_or_default();
        // HTX returns newest first.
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
        Err("HTX kline websocket not implemented; klines come from REST".into())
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

    /// `market.{symbol}.bbo` pushes every best-bid/offer change and names the
    /// pair in each tick, so one socket carries many symbols.
    async fn start_quote_websocket_batch(
        &self,
        symbols: &[String],
        signal_sender: broadcast::Sender<QuoteSignal>,
    ) -> ExchangeResult<bool> {
        if symbols.is_empty() {
            return Ok(false);
        }
        for chunk in symbols.chunks(100) {
            start_quote_stream(
                QuoteStreamSpec {
                    url: HTX_WS.to_string(),
                    subscribe: chunk
                        .iter()
                        .map(|s| json!({"sub": format!("market.{s}.bbo"), "id": s}).to_string())
                        .collect(),
                    subscribe_delay: Duration::ZERO,
                    // HTX drives the heartbeat itself; a protocol ping is harmless
                    // and catches a half-open socket sooner.
                    keep_alive: WsKeepAlive::Frame {
                        interval: Duration::from_secs(20),
                    },
                    codec: FrameCodec::Gzip,
                    exchange_type: ExchangeType::HTX,
                },
                || HtxSession,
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
    fn prehash_includes_host_and_sorted_query() {
        let query = sorted_query(&[
            ("Timestamp", "2026-09-11T10:00:00".to_string()),
            ("AccessKeyId", "key".to_string()),
            ("SignatureVersion", "2".to_string()),
            ("SignatureMethod", "HmacSHA256".to_string()),
        ]);
        assert_eq!(
            htx_prehash("GET", "api.huobi.pro", "/v1/account/accounts", &query),
            "GET\napi.huobi.pro\n/v1/account/accounts\n\
             AccessKeyId=key&SignatureMethod=HmacSHA256&SignatureVersion=2&\
             Timestamp=2026-09-11T10%3A00%3A00"
        );
    }

    #[test]
    fn ping_is_answered_with_a_pong_carrying_the_same_value() {
        let mut replies = Vec::new();
        let quotes = HtxSession.on_frame(r#"{"ping":1789129462986}"#, &mut replies);
        assert!(quotes.is_empty());
        assert_eq!(replies, vec![r#"{"pong":1789129462986}"#.to_string()]);
    }

    #[test]
    fn bbo_tick_parses_from_a_live_frame() {
        let mut replies = Vec::new();
        let quotes = HtxSession.on_frame(
            r#"{"ch":"market.ethusdt.bbo","ts":1789129463162,"tick":{"seqId":175804861076,"ask":2455.1,"askSize":0.3846,"bid":2454.93,"bidSize":2.3265,"quoteTime":1789129463161,"symbol":"ethusdt"}}"#,
            &mut replies,
        );
        assert_eq!(quotes.len(), 1);
        assert_eq!(quotes[0].symbol, "ethusdt");
        assert_eq!(quotes[0].bid_price, dec!(2454.93));
        assert_eq!(quotes[0].ask_size, dec!(0.3846));
    }

    #[test]
    fn order_average_price_comes_from_filled_cash() {
        let order = htx_order(
            &json!({"state": "partial-filled", "type": "buy-limit", "amount": "2",
                    "price": "10", "filled-amount": "1", "filled-cash-amount": "9.5"}),
            "btcusdt",
            "42",
        );
        assert!(matches!(order.status, OrderStatus::PartiallyFilled));
        assert_eq!(order.price, dec!(9.5));
        assert!(matches!(order.side, OrderSide::Buy));
    }

    #[test]
    fn error_envelope_is_an_error() {
        let err = htx_check(json!({"status": "error", "err-code": "api-signature-not-valid",
                                   "err-msg": "Signature not valid"}))
        .unwrap_err();
        assert!(err.to_string().contains("Signature not valid"));
    }
}
