use anyhow::{Context, Result};
use futures_util::{SinkExt, StreamExt, stream::SplitSink};
use once_cell::sync::Lazy;
use serde_json::Value;
use parking_lot::Mutex;
use std::collections::VecDeque;
use std::time::Duration;
use tokio::net::TcpStream;
use tokio::sync::broadcast;
use tokio::time::{Instant as TokioInstant, sleep, sleep_until};
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream, connect_async, tungstenite::Message};
use tracing::{error, info, warn};

use crate::exchanges::traits::{ExchangeType, Kline, QuoteSignal, WebSocketSignal};
use rust_decimal::Decimal;
use serde::Deserialize;
use uuid::Uuid;

pub struct WebSocketManager {
    url: String,
    retry_count: u32,
    max_retries: u32,
    base_delay_ms: u64,
}

const BINANCE_MAX_MSGS_PER_SEC: u64 = 5;
const BINANCE_MAX_CONNECTIONS_PER_5_MIN: usize = 300;
const BINANCE_CONNECTION_WINDOW: Duration = Duration::from_secs(300);

static BINANCE_CONNECTION_ATTEMPTS: Lazy<Mutex<VecDeque<TokioInstant>>> =
    Lazy::new(|| Mutex::new(VecDeque::new()));

/// How often the aggregated WS connection-failure summary may log. When the
/// host briefly loses network, every persistent quote socket drops at once;
/// without aggregation the connect-retry code logged one WARN per socket per
/// attempt — hundreds of identical lines for a single event.
const WS_FAILURE_LOG_EVERY: Duration = Duration::from_secs(2);

/// Rolling counter behind [`record_ws_connection_failure`].
struct WsFailureAgg {
    window_start: TokioInstant,
    count: u64,
    sample: String,
}

static WS_FAILURE_AGG: Lazy<Mutex<Option<WsFailureAgg>>> = Lazy::new(|| Mutex::new(None));

/// Funnel a WS connection failure through one throttled counter that emits at
/// most a single summary WARN per [`WS_FAILURE_LOG_EVERY`], reporting how many
/// attempts failed in the window plus a sample error — instead of one line per
/// connection per attempt. Mirrors what the REST polling loop already does for a
/// full-venue outage. The previous distinct "failed after N attempts" ERROR is
/// folded into this same aggregated WARN.
pub fn record_ws_connection_failure(error: &str) {
    let now = TokioInstant::now();
    let mut guard = WS_FAILURE_AGG.lock();
    match guard.as_mut() {
        Some(agg) => {
            agg.count += 1;
            agg.sample = error.to_string();
            if now.duration_since(agg.window_start) >= WS_FAILURE_LOG_EVERY {
                warn!(
                    failed_attempts = agg.count,
                    sample_error = %agg.sample,
                    "websocket connection failures (throttled summary)"
                );
                agg.window_start = now;
                agg.count = 0;
            }
        }
        None => {
            // First failure of a fresh storm: surface it immediately, then count.
            warn!(
                sample_error = %error,
                "websocket connection failure (throttled summary)"
            );
            *guard = Some(WsFailureAgg {
                window_start: now,
                count: 0,
                sample: error.to_string(),
            });
        }
    }
}

/// Capped-exponential reconnect delay with *equal jitter*: half the computed
/// exponential delay plus a uniform random point in the other half (so each
/// attempt waits in [50%, 100%] of the computed delay). Sockets that died
/// together therefore retry out of lockstep instead of re-storming on every
/// cycle. Base 1s, doubling, capped at 60s.
pub fn jittered_backoff(attempt: u32) -> Duration {
    use rand::Rng;
    let capped_ms = 1000u64
        .saturating_mul(2u64.saturating_pow(attempt))
        .min(60_000);
    let half = capped_ms / 2;
    let jitter = rand::thread_rng().gen_range(0..=half);
    Duration::from_millis(half + jitter)
}

impl WebSocketManager {
    pub fn new(url: String) -> Self {
        Self {
            url,
            retry_count: 0,
            max_retries: 5,
            base_delay_ms: 1000, // Start with 1 second
        }
    }

    /// Connect with exponential backoff retry strategy
    pub async fn connect_with_retry(
        &mut self,
    ) -> Result<WebSocketStream<MaybeTlsStream<TcpStream>>> {
        loop {
            match connect_async(&self.url).await {
                Ok((ws_stream, _)) => {
                    info!("✅ WebSocket connected to {}", self.url);
                    self.retry_count = 0; // Reset on successful connection
                    return Ok(ws_stream);
                }
                Err(e) if self.retry_count < self.max_retries => {
                    let delay = Duration::from_millis(std::cmp::min(
                        self.base_delay_ms * 2_u64.pow(self.retry_count),
                        60000,
                    ));
                    warn!(
                        "WebSocket connection failed (attempt {}/{}): {}. Retrying in {:?}",
                        self.retry_count + 1,
                        self.max_retries,
                        e,
                        delay
                    );
                    tokio::time::sleep(delay).await;
                    self.retry_count += 1;
                }
                Err(e) => {
                    error!(
                        "WebSocket connection failed after {} attempts: {}",
                        self.max_retries, e
                    );
                    return Err(e.into());
                }
            }
        }
    }

    /// Send ping message (generic for Binance, Kraken)
    pub async fn send_ping(ws: &mut WebSocketStream<MaybeTlsStream<TcpStream>>) -> Result<()> {
        ws.send(Message::Ping(vec![].into()))
            .await
            .context("Failed to send ping")?;
        Ok(())
    }

    /// Send JSON message
    pub async fn send_json(
        ws: &mut WebSocketStream<MaybeTlsStream<TcpStream>>,
        payload: &Value,
    ) -> Result<()> {
        let msg = serde_json::to_string(payload)?;
        ws.send(Message::Text(msg.into()))
            .await
            .context("Failed to send JSON message")?;
        Ok(())
    }
}

pub async fn binance_wait_for_connection_slot() {
    loop {
        // The critical section never awaits, so a sync `parking_lot::Mutex`
        // avoids the per-acquire context switch of `tokio::sync::Mutex` and
        // serializes connection slots with much less overhead.
        let wait_for = {
            let mut attempts = BINANCE_CONNECTION_ATTEMPTS.lock();
            let now = TokioInstant::now();

            while let Some(front) = attempts.front() {
                if now.duration_since(*front) >= BINANCE_CONNECTION_WINDOW {
                    attempts.pop_front();
                } else {
                    break;
                }
            }

            if attempts.len() < BINANCE_MAX_CONNECTIONS_PER_5_MIN {
                attempts.push_back(now);
                return;
            }

            BINANCE_CONNECTION_WINDOW
                .saturating_sub(now.duration_since(*attempts.front().unwrap()))
        };
        sleep(wait_for).await;
    }
}

pub async fn binance_wait_for_send_slot(last_sent_at: &mut TokioInstant) {
    let min_interval = Duration::from_millis(1000 / BINANCE_MAX_MSGS_PER_SEC);
    let next_allowed = *last_sent_at + min_interval;
    let now = TokioInstant::now();
    if now < next_allowed {
        sleep_until(next_allowed).await;
    }
    *last_sent_at = TokioInstant::now();
}

/// Standalone function to connect with retry (used by individual exchange implementations)
pub async fn connect_with_retry(
    url: &str,
) -> Result<(
    WebSocketStream<MaybeTlsStream<TcpStream>>,
    tokio_tungstenite::tungstenite::handshake::client::Response,
)> {
    let mut retry_count = 0;
    let max_retries = 5;

    loop {
        match connect_async(url).await {
            Ok(result) => {
                info!("✅ WebSocket connected to {}", url);
                return Ok(result);
            }
            Err(e) if retry_count < max_retries => {
                // Throttled, aggregated logging (one summary per interval) plus
                // jittered backoff so a herd of sockets that dropped together
                // doesn't re-storm in lockstep.
                record_ws_connection_failure(&e.to_string());
                tokio::time::sleep(jittered_backoff(retry_count)).await;
                retry_count += 1;
            }
            Err(e) => {
                record_ws_connection_failure(&e.to_string());
                return Err(e.into());
            }
        }
    }
}

pub async fn connect_with_retry_binance(
    url: &str,
) -> Result<(
    WebSocketStream<MaybeTlsStream<TcpStream>>,
    tokio_tungstenite::tungstenite::handshake::client::Response,
)> {
    let mut retry_count = 0;
    let max_retries = 5;

    loop {
        binance_wait_for_connection_slot().await;
        match connect_async(url).await {
            Ok(result) => {
                info!("✅ WebSocket connected to {}", url);
                return Ok(result);
            }
            Err(e) if retry_count < max_retries => {
                record_ws_connection_failure(&e.to_string());
                sleep(jittered_backoff(retry_count)).await;
                retry_count += 1;
            }
            Err(e) => {
                record_ws_connection_failure(&e.to_string());
                return Err(e.into());
            }
        }
    }
}

/// Standalone function to send ping
pub async fn send_ping(
    ws: &mut SplitSink<WebSocketStream<MaybeTlsStream<TcpStream>>, Message>,
) -> Result<()> {
    ws.send(Message::Ping(vec![].into()))
        .await
        .context("Failed to send ping")?;
    Ok(())
}

/// Combined Binance bookTicker stream: ONE WebSocket carrying many symbols
/// instead of one connection per symbol. The universe is chunked at 100 streams
/// per socket so a very wide universe spreads across a few connections rather
/// than a single giant one, keeping Binance's connection-rate footprint flat as
/// symbols grow (and avoiding the N-way reconnect handshake storm that re-trips
/// the `-1003` ban). Spawns one self-reconnecting task per chunk; each frame
/// arrives wrapped as `{stream, data}` with the symbol in `data.s` (uppercase,
/// already in our venue-native form, so no extra mapping is needed).
///
/// `base_ws` is the venue root (`wss://stream.binance.com:9443` for spot,
/// `wss://fstream.binance.com` for USD-M futures); `exchange_symbols` are
/// venue-native (e.g. `BTCUSDT`). Connection establishment goes through
/// `connect_with_retry_binance`, which already serializes against the shared
/// Binance connection-rate limiter.
pub fn start_binance_combined_book_ticker(
    base_ws: &str,
    exchange_symbols: &[String],
    exchange_type: ExchangeType,
    signal_sender: broadcast::Sender<QuoteSignal>,
) {
    const STREAMS_PER_SOCKET: usize = 100;
    for chunk in exchange_symbols.chunks(STREAMS_PER_SOCKET) {
        let streams = chunk
            .iter()
            .map(|s| format!("{}@bookTicker", s.to_lowercase()))
            .collect::<Vec<_>>()
            .join("/");
        let ws_url = format!("{base_ws}/stream?streams={streams}");
        let sender = signal_sender.clone();
        let exchange_type = exchange_type.clone();
        tokio::spawn(async move {
            loop {
                if sender.receiver_count() == 0 {
                    return;
                }
                match connect_with_retry_binance(&ws_url).await {
                    Ok((ws_stream, _)) => {
                        let (mut write, mut read) = ws_stream.split();
                        let mut last_ping = TokioInstant::now();
                        let mut last_send_at = TokioInstant::now() - Duration::from_secs(1);
                        let ping_interval = Duration::from_secs(20);

                        loop {
                            tokio::select! {
                                msg = read.next() => {
                                    match msg {
                                        Some(Ok(Message::Text(text))) => {
                                            if let Ok(frame) = serde_json::from_str::<CombinedBookTicker>(&text) {
                                                let d = frame.data;
                                                if let (Ok(bid_price), Ok(ask_price), Ok(bid_size), Ok(ask_size)) = (
                                                    d.b.parse(),
                                                    d.a.parse(),
                                                    d.bid_size.parse(),
                                                    d.ask_size.parse(),
                                                ) {
                                                    let signal = QuoteSignal {
                                                        symbol: d.s,
                                                        bid_price,
                                                        ask_price,
                                                        bid_size,
                                                        ask_size,
                                                        timestamp: chrono::Utc::now(),
                                                        exchange_type: exchange_type.clone(),
                                                    };
                                                    if sender.send(signal).is_err() {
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
                                _ = sleep_until(last_ping + ping_interval) => {
                                    binance_wait_for_send_slot(&mut last_send_at).await;
                                    if send_ping(&mut write).await.is_err() {
                                        break;
                                    }
                                    last_ping = TokioInstant::now();
                                }
                            }
                        }
                    }
                    Err(_) => sleep(Duration::from_secs(2)).await,
                }
            }
        });
    }
}

/// One frame of a Binance *combined* stream: `{stream, data}`. We only need the
/// inner bookTicker payload, which carries the symbol in `s` (uppercase).
#[derive(Deserialize)]
struct CombinedBookTicker {
    data: CombinedBookTickerData,
}

#[derive(Deserialize)]
struct CombinedBookTickerData {
    s: String,
    b: String,
    a: String,
    #[serde(rename = "B")]
    bid_size: String,
    #[serde(rename = "A")]
    ask_size: String,
}

/// One top-of-book update parsed out of a combined-stream frame. `symbol` is the
/// venue-native symbol (e.g. `BTC-USDT`, `XBT/USD`, `PI_XBTUSD`) — already in the
/// form the adapter's reverse symbol map expects, so it routes straight through
/// with no extra translation.
#[derive(Debug, Clone)]
pub struct ParsedQuote {
    pub symbol: String,
    pub bid_price: Decimal,
    pub ask_price: Decimal,
    pub bid_size: Decimal,
    pub ask_size: Decimal,
}

/// Per-venue keep-alive policy for [`start_combined_json_quotes`].
pub enum WsKeepAlive {
    /// WS-protocol ping frame (Kraken, Coinbase, Kraken Futures).
    Frame,
    /// A text payload sent verbatim on the interval (OKX: `ping`; Bybit:
    /// `{"op":"ping"}`; KuCoin: a JSON ping at the server-advised interval).
    Text(String),
}

/// Generic combined-stream driver for venues whose quote feed is plain JSON and
/// that multiplex many symbols on ONE connection — the non-Binance analogue of
/// [`start_binance_combined_book_ticker`]. Opens a single self-reconnecting
/// socket, sends `subscribe_msgs` on connect, parses each incoming text frame
/// with `parse` (which routes by the symbol embedded in the message) and
/// republishes every [`ParsedQuote`] as a [`QuoteSignal`]. Reuses the shared
/// throttled-failure logging + jittered backoff. Venues opt in from their
/// `start_quote_websocket_batch` override; anything that doesn't keeps the
/// per-symbol fallback.
///
/// `subscribe_msgs` is a list so a venue can subscribe either with one message
/// carrying the whole universe (OKX/Bybit args array, Kraken/Coinbase symbol
/// array) or one message per symbol (KuCoin one ticker topic each).
pub fn start_combined_json_quotes(
    ws_url: String,
    subscribe_msgs: Vec<String>,
    keep_alive: WsKeepAlive,
    ping_interval: Duration,
    parse: std::sync::Arc<dyn Fn(&str) -> Vec<ParsedQuote> + Send + Sync>,
    signal_sender: broadcast::Sender<QuoteSignal>,
    exchange_type: ExchangeType,
) {
    tokio::spawn(async move {
        let mut retry = 0u32;
        loop {
            if signal_sender.receiver_count() == 0 {
                return;
            }
            match connect_with_retry(&ws_url).await {
                Ok((ws_stream, _)) => {
                    retry = 0;
                    let (mut write, mut read) = ws_stream.split();
                    // Subscribe (all messages in order). A send failure here
                    // means the socket is already gone — reconnect.
                    let mut subscribed = true;
                    for msg in &subscribe_msgs {
                        if write
                            .send(Message::Text(msg.clone().into()))
                            .await
                            .is_err()
                        {
                            subscribed = false;
                            break;
                        }
                    }
                    if !subscribed {
                        sleep(jittered_backoff(retry)).await;
                        retry = retry.saturating_add(1);
                        continue;
                    }
                    let mut last_ping = TokioInstant::now();
                    loop {
                        tokio::select! {
                            msg = read.next() => {
                                match msg {
                                    Some(Ok(Message::Text(text))) => {
                                        for q in parse(&text) {
                                            let signal = QuoteSignal {
                                                symbol: q.symbol,
                                                bid_price: q.bid_price,
                                                ask_price: q.ask_price,
                                                bid_size: q.bid_size,
                                                ask_size: q.ask_size,
                                                timestamp: chrono::Utc::now(),
                                                exchange_type: exchange_type.clone(),
                                            };
                                            if signal_sender.send(signal).is_err() {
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
                            _ = sleep_until(last_ping + ping_interval) => {
                                let sent = match &keep_alive {
                                    WsKeepAlive::Frame => {
                                        write.send(Message::Ping(vec![].into())).await
                                    }
                                    WsKeepAlive::Text(payload) => {
                                        write.send(Message::Text(payload.clone().into())).await
                                    }
                                };
                                if sent.is_err() {
                                    break;
                                }
                                last_ping = TokioInstant::now();
                            }
                        }
                    }
                }
                Err(_) => {
                    sleep(jittered_backoff(retry)).await;
                    retry = retry.saturating_add(1);
                }
            }
        }
    });
}

/// Parse Binance kline WebSocket message
pub fn parse_binance_kline(msg: &Value) -> Result<Kline> {
    let k = &msg["k"];
    Ok(Kline {
        open_time: k["t"].as_i64().context("Missing open_time")?,
        close_time: k["T"].as_i64().context("Missing close_time")?,
        open: k["o"].as_str().context("Missing open")?.parse()?,
        high: k["h"].as_str().context("Missing high")?.parse()?,
        low: k["l"].as_str().context("Missing low")?.parse()?,
        close: k["c"].as_str().context("Missing close")?.parse()?,
        volume: k["v"].as_str().context("Missing volume")?.parse()?,
    })
}

/// Parse Coinbase candle WebSocket message
pub fn parse_coinbase_candle(msg: &Value) -> Result<Kline> {
    let candles = msg["candles"].as_array().context("Missing candles array")?;
    if candles.is_empty() {
        anyhow::bail!("Empty candles array");
    }

    let candle = &candles[0];
    let start = candle["start"]
        .as_str()
        .context("Missing start")?
        .parse::<i64>()?;

    Ok(Kline {
        open_time: start * 1000,          // Convert to milliseconds
        close_time: start * 1000 + 60000, // Assume 1-minute candle
        open: candle["open"].as_str().context("Missing open")?.parse()?,
        high: candle["high"].as_str().context("Missing high")?.parse()?,
        low: candle["low"].as_str().context("Missing low")?.parse()?,
        close: candle["close"].as_str().context("Missing close")?.parse()?,
        volume: candle["volume"]
            .as_str()
            .context("Missing volume")?
            .parse()?,
    })
}

/// Parse Kraken OHLC WebSocket message (v2 format)
pub fn parse_kraken_ohlc(msg: &Value) -> Result<Kline> {
    let data = &msg["data"];
    if let Some(ohlc_data) = data.get(0) {
        // Kraken v2 uses RFC3339 timestamps - convert to Unix milliseconds
        let timestamp_str = ohlc_data["timestamp"]
            .as_str()
            .context("Missing timestamp")?;
        let timestamp_ms = chrono::DateTime::parse_from_rfc3339(timestamp_str)?.timestamp_millis();

        Ok(Kline {
            open_time: timestamp_ms,
            close_time: timestamp_ms + 60000, // Assume 1-minute
            open: ohlc_data["open"]
                .as_str()
                .context("Missing open")?
                .parse()?,
            high: ohlc_data["high"]
                .as_str()
                .context("Missing high")?
                .parse()?,
            low: ohlc_data["low"].as_str().context("Missing low")?.parse()?,
            close: ohlc_data["close"]
                .as_str()
                .context("Missing close")?
                .parse()?,
            volume: ohlc_data["volume"]
                .as_str()
                .context("Missing volume")?
                .parse()?,
        })
    } else {
        anyhow::bail!("No OHLC data in message");
    }
}
