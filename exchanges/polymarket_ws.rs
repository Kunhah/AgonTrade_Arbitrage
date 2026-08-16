//! Polymarket live-data websocket (`wss://ws-live-data.polymarket.com`).
//!
//! The arb scanner polls REST books every 30s, which is fine for a mispricing
//! that stands for minutes. The two strategies added on top of it are *not*
//! poll-shaped:
//!
//!   * [`crate::dip_arb`] fires on a >15% move **within a 3-second window** —
//!     invisible to a 30s poll by construction.
//!   * [`crate::smart_money`] copies a leaderboard wallet's trade; every second
//!     of delay is slippage against the same fill.
//!
//! So this module speaks the venue's push protocol. One connection multiplexes
//! every topic; subscriptions are replayed on reconnect (a reconnect that
//! silently dropped them would leave a dip-arb round blind while still
//! *looking* connected).
//!
//! Read-only: the socket carries public market data plus, when CLOB creds are
//! supplied, our own order/trade events. Nothing here places an order.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use parking_lot::RwLock;
use rust_decimal::Decimal;
use serde_json::{Value, json};
use tokio::sync::broadcast;
use tokio_tungstenite::{connect_async, tungstenite::Message};
use tracing::{debug, info, warn};

use crate::exchanges::traits::OrderBookData;

/// Default live-data endpoint.
pub const LIVE_DATA_WS: &str = "wss://ws-live-data.polymarket.com";

/// One topic/type subscription, in the venue's wire shape.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Subscription {
    pub topic: String,
    pub kind: String,
    /// Raw JSON filter string (the venue takes a *stringified* JSON value,
    /// e.g. `"[\"tokenId\"]"` or `"{\"symbol\":\"BTC/USD\"}"`).
    pub filters: Option<String>,
}

impl Subscription {
    /// Aggregated order book for a set of CLOB token ids.
    pub fn agg_orderbook(token_ids: &[String]) -> Self {
        Self {
            topic: "clob_market".into(),
            kind: "agg_orderbook".into(),
            filters: Some(serde_json::to_string(token_ids).unwrap_or_else(|_| "[]".into())),
        }
    }

    /// Incremental price changes for a set of token ids.
    pub fn price_change(token_ids: &[String]) -> Self {
        Self {
            topic: "clob_market".into(),
            kind: "price_change".into(),
            filters: Some(serde_json::to_string(token_ids).unwrap_or_else(|_| "[]".into())),
        }
    }

    /// The global taker-trade feed (what smart-money copying listens to).
    pub fn all_trades() -> Self {
        Self {
            topic: "activity".into(),
            kind: "trades".into(),
            filters: None,
        }
    }

    /// Chainlink price feed for one symbol — the *same* oracle the UP/DOWN
    /// markets resolve against, so dip-arb must use this rather than a CEX
    /// mid-price when deciding a round's "price to beat".
    pub fn chainlink_price(symbol: &str) -> Self {
        Self {
            topic: "crypto_prices_chainlink".into(),
            kind: "update".into(),
            filters: Some(json!({ "symbol": symbol }).to_string()),
        }
    }

    fn to_json(&self) -> Value {
        let mut node = json!({ "topic": self.topic, "type": self.kind });
        if let Some(filters) = &self.filters {
            node["filters"] = Value::String(filters.clone());
        }
        node
    }
}

/// A decoded push message.
#[derive(Debug, Clone)]
pub enum LiveEvent {
    /// Full aggregated book snapshot for one token.
    Book {
        token_id: String,
        book: OrderBookData,
    },
    /// Someone's trade printed on the public feed.
    Trade(LiveTrade),
    /// Chainlink oracle print for an underlying.
    Price {
        symbol: String,
        value: Decimal,
        timestamp_ms: i64,
    },
}

/// One trade off the public activity feed.
#[derive(Debug, Clone)]
pub struct LiveTrade {
    pub trader: String,
    pub condition_id: String,
    pub asset: String,
    pub outcome: String,
    /// "BUY" / "SELL", upper-cased.
    pub side: String,
    pub size: Decimal,
    pub price: Decimal,
    pub timestamp_ms: i64,
    pub slug: Option<String>,
}

/// A live connection to the venue's push feed.
///
/// Cheap to clone; every clone shares the same socket and the same broadcast
/// channel. Dropping every clone does *not* stop the reader task — call
/// [`LiveFeed::shutdown`] for that.
#[derive(Clone)]
pub struct LiveFeed {
    events: broadcast::Sender<LiveEvent>,
    /// Subscriptions to replay after a reconnect. Shared with the reader task.
    subs: Arc<RwLock<Vec<Subscription>>>,
    /// Set on shutdown; the reader task stops at the next loop boundary.
    stopped: Arc<RwLock<bool>>,
    /// Outbound subscription requests for the live socket.
    outbound: broadcast::Sender<Value>,
    /// Latest book per token, so a late subscriber isn't blind until the next
    /// push.
    books: Arc<RwLock<HashMap<String, OrderBookData>>>,
    url: String,
}

impl LiveFeed {
    /// Connect and start the reader task. Reconnects forever with backoff
    /// until [`LiveFeed::shutdown`].
    pub fn connect() -> Self {
        Self::connect_to(
            &std::env::var("POLYMARKET_WS_URL").unwrap_or_else(|_| LIVE_DATA_WS.to_string()),
        )
    }

    pub fn connect_to(url: &str) -> Self {
        let (events, _) = broadcast::channel(4096);
        let (outbound, _) = broadcast::channel(256);
        let feed = Self {
            events,
            subs: Arc::new(RwLock::new(Vec::new())),
            stopped: Arc::new(RwLock::new(false)),
            outbound,
            books: Arc::new(RwLock::new(HashMap::new())),
            url: url.to_string(),
        };
        feed.clone().spawn_reader();
        feed
    }

    /// Subscribe to live events. Each caller gets its own receiver; a slow
    /// consumer lags rather than blocking the socket.
    pub fn events(&self) -> broadcast::Receiver<LiveEvent> {
        self.events.subscribe()
    }

    /// Register a subscription and send it if the socket is up. Recorded so it
    /// is replayed on every reconnect.
    pub fn subscribe(&self, subscription: Subscription) {
        {
            let mut subs = self.subs.write();
            if subs.contains(&subscription) {
                return;
            }
            subs.push(subscription.clone());
        }
        let _ = self
            .outbound
            .send(json!({ "subscriptions": [subscription.to_json()] }));
    }

    /// Last known book for a token, if we've seen one.
    pub fn book(&self, token_id: &str) -> Option<OrderBookData> {
        self.books.read().get(token_id).cloned()
    }

    /// Stop the reader task at the next loop boundary.
    pub fn shutdown(&self) {
        *self.stopped.write() = true;
    }

    fn is_stopped(&self) -> bool {
        *self.stopped.read()
    }

    fn spawn_reader(self) {
        tokio::spawn(async move {
            let mut backoff = Duration::from_secs(1);
            while !self.is_stopped() {
                match connect_async(&self.url).await {
                    Ok((stream, _)) => {
                        info!(url = %self.url, "polymarket live feed connected");
                        backoff = Duration::from_secs(1);
                        self.run_socket(stream).await;
                        if self.is_stopped() {
                            return;
                        }
                        warn!("polymarket live feed disconnected — reconnecting");
                    }
                    Err(error) => {
                        warn!(?error, "polymarket live feed connect failed");
                    }
                }
                tokio::time::sleep(backoff).await;
                // Cap backoff so a long outage doesn't leave us minutes behind
                // once the venue comes back.
                backoff = (backoff * 2).min(Duration::from_secs(30));
            }
        });
    }

    async fn run_socket<S>(&self, stream: tokio_tungstenite::WebSocketStream<S>)
    where
        S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
    {
        let (mut writer, mut reader) = stream.split();
        let mut outbound = self.outbound.subscribe();

        // Replay every registered subscription. Without this a reconnect looks
        // healthy while delivering nothing.
        let replay: Vec<Value> = self.subs.read().iter().map(Subscription::to_json).collect();
        if !replay.is_empty() {
            let message = json!({ "subscriptions": replay }).to_string();
            if writer.send(Message::Text(message)).await.is_err() {
                return;
            }
        }

        // The venue drops idle sockets; the official client pings every 5s.
        let mut ping = tokio::time::interval(Duration::from_secs(5));
        ping.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

        loop {
            tokio::select! {
                _ = ping.tick() => {
                    if writer.send(Message::Ping(Vec::new())).await.is_err() {
                        return;
                    }
                }
                request = outbound.recv() => {
                    match request {
                        Ok(value) => {
                            if writer.send(Message::Text(value.to_string())).await.is_err() {
                                return;
                            }
                        }
                        // Lagged: the replay above already covers every live
                        // subscription, so dropping queued sends is safe.
                        Err(broadcast::error::RecvError::Lagged(_)) => continue,
                        Err(broadcast::error::RecvError::Closed) => return,
                    }
                }
                incoming = reader.next() => {
                    let Some(message) = incoming else { return };
                    match message {
                        Ok(Message::Text(text)) => self.dispatch(&text),
                        Ok(Message::Binary(bytes)) => {
                            if let Ok(text) = String::from_utf8(bytes) {
                                self.dispatch(&text);
                            }
                        }
                        Ok(Message::Ping(payload)) => {
                            if writer.send(Message::Pong(payload)).await.is_err() {
                                return;
                            }
                        }
                        Ok(Message::Close(_)) | Err(_) => return,
                        Ok(_) => {}
                    }
                }
            }
            if self.is_stopped() {
                return;
            }
        }
    }

    fn dispatch(&self, text: &str) {
        let Ok(value) = serde_json::from_str::<Value>(text) else {
            return;
        };
        // The venue sends either one message or a batch.
        let messages: Vec<&Value> = match value.as_array() {
            Some(rows) => rows.iter().collect(),
            None => vec![&value],
        };
        for message in messages {
            for event in decode_message(message) {
                if let LiveEvent::Book { token_id, book } = &event {
                    self.books.write().insert(token_id.clone(), book.clone());
                }
                // No receivers is normal (nothing subscribed yet) — not an error.
                let _ = self.events.send(event);
            }
        }
    }
}

/// Decode one push message into zero or more events. Split out from the socket
/// loop so the wire formats are unit-testable without a live connection.
fn decode_message(message: &Value) -> Vec<LiveEvent> {
    let topic = message.get("topic").and_then(Value::as_str).unwrap_or("");
    let kind = message.get("type").and_then(Value::as_str).unwrap_or("");
    let payload = message.get("payload").unwrap_or(message);

    // A payload is sometimes a single object, sometimes an array of them.
    let rows: Vec<&Value> = match payload.as_array() {
        Some(rows) => rows.iter().collect(),
        None => vec![payload],
    };

    match (topic, kind) {
        ("clob_market", "agg_orderbook") | ("clob_market", "book") => rows
            .iter()
            .filter_map(|row| {
                decode_book(row).map(|(token_id, book)| LiveEvent::Book { token_id, book })
            })
            .collect(),
        ("activity", _) => rows
            .iter()
            .filter_map(|row| decode_trade(row).map(LiveEvent::Trade))
            .collect(),
        ("crypto_prices_chainlink", _) | ("crypto_prices", _) => {
            rows.iter().filter_map(|row| decode_price(row)).collect()
        }
        _ => Vec::new(),
    }
}

fn decode_book(row: &Value) -> Option<(String, OrderBookData)> {
    let token_id = row
        .get("asset_id")
        .or_else(|| row.get("assetId"))
        .or_else(|| row.get("token_id"))
        .and_then(Value::as_str)?
        .to_string();

    let levels = |key: &str| -> Vec<(Decimal, Decimal)> {
        row.get(key)
            .and_then(Value::as_array)
            .map(|rows| {
                rows.iter()
                    .filter_map(|level| {
                        let price = decimal_field(level, "price")?;
                        let size = decimal_field(level, "size")?;
                        (price > Decimal::ZERO && size > Decimal::ZERO).then_some((price, size))
                    })
                    .collect()
            })
            .unwrap_or_default()
    };

    let mut bids = levels("bids");
    let mut asks = levels("asks");
    // Normalize to best-first; the venue does not guarantee ordering and every
    // consumer reads top-of-book off `first()`.
    bids.sort_by(|a, b| b.0.cmp(&a.0));
    asks.sort_by(|a, b| a.0.cmp(&b.0));

    Some((
        token_id.clone(),
        OrderBookData {
            symbol: row
                .get("market")
                .and_then(Value::as_str)
                .unwrap_or(&token_id)
                .to_string(),
            bids,
            asks,
        },
    ))
}

fn decode_trade(row: &Value) -> Option<LiveTrade> {
    // The activity feed nests the wallet under `trader` but flattens it on
    // some message types.
    let trader = row
        .get("trader")
        .and_then(|t| t.get("address"))
        .and_then(Value::as_str)
        .or_else(|| row.get("proxyWallet").and_then(Value::as_str))
        .or_else(|| row.get("user").and_then(Value::as_str))?
        .to_ascii_lowercase();

    let timestamp_ms = row
        .get("timestamp")
        .and_then(|v| {
            v.as_i64()
                .or_else(|| v.as_str().and_then(|s| s.parse::<i64>().ok()))
        })
        .map(|t| if t > 1_000_000_000_000 { t } else { t * 1000 })
        .unwrap_or(0);

    Some(LiveTrade {
        trader,
        condition_id: row
            .get("conditionId")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string(),
        asset: row
            .get("asset")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string(),
        outcome: row
            .get("outcome")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string(),
        side: row
            .get("side")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_ascii_uppercase(),
        size: decimal_field(row, "size").unwrap_or(Decimal::ZERO),
        price: decimal_field(row, "price").unwrap_or(Decimal::ZERO),
        timestamp_ms,
        slug: row
            .get("slug")
            .or_else(|| row.get("marketSlug"))
            .and_then(Value::as_str)
            .map(str::to_string),
    })
}

fn decode_price(row: &Value) -> Option<LiveEvent> {
    let symbol = row.get("symbol").and_then(Value::as_str)?.to_string();
    let value = decimal_field(row, "value")
        .or_else(|| decimal_field(row, "price"))
        .or_else(|| decimal_field(row, "p"))?;
    let timestamp_ms = row
        .get("timestamp")
        .and_then(|v| {
            v.as_i64()
                .or_else(|| v.as_str().and_then(|s| s.parse::<i64>().ok()))
        })
        .map(|t| if t > 1_000_000_000_000 { t } else { t * 1000 })
        .unwrap_or_else(|| chrono::Utc::now().timestamp_millis());
    debug!(%symbol, %value, "chainlink price");
    Some(LiveEvent::Price {
        symbol,
        value,
        timestamp_ms,
    })
}

fn decimal_field(node: &Value, key: &str) -> Option<Decimal> {
    let value = node.get(key)?;
    value
        .as_str()
        .and_then(|s| s.parse::<Decimal>().ok())
        .or_else(|| value.as_f64().and_then(|f| Decimal::try_from(f).ok()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;
    use serde_json::json;

    #[test]
    fn subscription_filters_are_stringified_json() {
        let sub = Subscription::agg_orderbook(&["111".into(), "222".into()]);
        let wire = sub.to_json();
        // The venue takes filters as a *string*, not a nested array.
        assert_eq!(wire["filters"], json!("[\"111\",\"222\"]"));
        assert_eq!(wire["topic"], "clob_market");
    }

    #[test]
    fn chainlink_subscription_targets_the_resolution_oracle() {
        let sub = Subscription::chainlink_price("BTC/USD");
        assert_eq!(sub.topic, "crypto_prices_chainlink");
        assert_eq!(sub.filters.as_deref(), Some("{\"symbol\":\"BTC/USD\"}"));
    }

    #[test]
    fn decodes_book_and_sorts_best_first() {
        let message = json!({
            "topic": "clob_market",
            "type": "agg_orderbook",
            "payload": {
                "asset_id": "111",
                "market": "0xabc",
                "bids": [{"price": "0.40", "size": "100"}, {"price": "0.45", "size": "50"}],
                "asks": [{"price": "0.55", "size": "80"}, {"price": "0.52", "size": "30"}]
            }
        });
        let events = decode_message(&message);
        assert_eq!(events.len(), 1);
        let LiveEvent::Book { token_id, book } = &events[0] else {
            panic!("expected a book event");
        };
        assert_eq!(token_id, "111");
        assert_eq!(book.bids.first().unwrap().0, dec!(0.45));
        assert_eq!(book.asks.first().unwrap().0, dec!(0.52));
    }

    #[test]
    fn decodes_batched_payload() {
        let message = json!({
            "topic": "clob_market",
            "type": "agg_orderbook",
            "payload": [
                {"asset_id": "111", "bids": [], "asks": [{"price":"0.5","size":"1"}]},
                {"asset_id": "222", "bids": [], "asks": [{"price":"0.5","size":"1"}]}
            ]
        });
        assert_eq!(decode_message(&message).len(), 2);
    }

    #[test]
    fn decodes_nested_trader_address() {
        let message = json!({
            "topic": "activity",
            "type": "trades",
            "payload": {
                "trader": { "address": "0xABC", "name": "whale" },
                "conditionId": "0xcond",
                "asset": "111",
                "outcome": "Yes",
                "side": "buy",
                "size": "25",
                "price": "0.61",
                "timestamp": 1_700_000_000
            }
        });
        let events = decode_message(&message);
        let LiveEvent::Trade(trade) = &events[0] else {
            panic!("expected a trade event");
        };
        assert_eq!(trade.trader, "0xabc", "addresses normalize to lowercase");
        assert_eq!(trade.side, "BUY");
        assert_eq!(trade.size, dec!(25));
        assert_eq!(trade.timestamp_ms, 1_700_000_000_000);
    }

    #[test]
    fn decodes_chainlink_price() {
        let message = json!({
            "topic": "crypto_prices_chainlink",
            "type": "update",
            "payload": { "symbol": "BTC/USD", "value": 95000.5, "timestamp": 1_700_000_000_000i64 }
        });
        let events = decode_message(&message);
        let LiveEvent::Price { symbol, value, .. } = &events[0] else {
            panic!("expected a price event");
        };
        assert_eq!(symbol, "BTC/USD");
        assert_eq!(*value, dec!(95000.5));
    }

    #[test]
    fn unknown_topics_are_ignored_not_panicked() {
        assert!(decode_message(&json!({"topic": "rfq", "type": "quote"})).is_empty());
        assert!(decode_message(&json!({})).is_empty());
    }
}
