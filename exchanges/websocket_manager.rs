use anyhow::{Context, Result};
use futures_util::{SinkExt, StreamExt, stream::SplitSink};
use once_cell::sync::Lazy;
use parking_lot::Mutex;
use serde_json::Value;
use std::collections::VecDeque;
use std::time::Duration;
use tokio::net::TcpStream;
use tokio::sync::broadcast;
use tokio::time::{Instant as TokioInstant, sleep, sleep_until};
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream, connect_async, tungstenite::Message};
use tracing::{info, warn};

use crate::exchanges::traits::{ExchangeType, Kline, QuoteSignal, WebSocketSignal};
use rand::Rng;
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

/// At most one aggregated WS-failure summary per this interval, no matter how
/// many sockets fail at once.
const WS_FAILURE_LOG_INTERVAL: Duration = Duration::from_secs(2);

#[derive(Default)]
struct WsFailureLog {
    /// Failures recorded since the last summary line was emitted.
    pending: u64,
    /// When the last summary was emitted (None until the first failure).
    last_emit: Option<TokioInstant>,
    /// A representative error from the current window.
    sample: String,
}

static WS_FAILURE_LOG: Lazy<Mutex<WsFailureLog>> =
    Lazy::new(|| Mutex::new(WsFailureLog::default()));

/// Throttle the per-connection WebSocket failure logging. With one socket per
/// symbol across ~10 venues, a single host network blip otherwise makes every
/// socket log its own identical WARN in the same millisecond - hundreds of
/// lines for one event. We count failures and emit at most one aggregated
/// summary per `WS_FAILURE_LOG_INTERVAL`, mirroring how the REST polling loop
/// already collapses a full-venue outage into a single line. The leading-edge
/// failure logs immediately; the pile-up behind it is summarised on the next
/// due tick.
fn record_ws_connection_failure(error: &str) {
    // Build the (count, sample) to log *inside* the lock, but emit *outside*
    // it - `warn!` shouldn't run while holding the mutex.
    let summary = {
        let mut log = WS_FAILURE_LOG.lock();
        log.pending += 1;
        if log.sample.is_empty() {
            log.sample = error.to_string();
        }
        let now = TokioInstant::now();
        let due = log
            .last_emit
            .map(|last| now.duration_since(last) >= WS_FAILURE_LOG_INTERVAL)
            .unwrap_or(true);
        if due {
            let count = log.pending;
            let sample = std::mem::take(&mut log.sample);
            log.pending = 0;
            log.last_emit = Some(now);
            Some((count, sample))
        } else {
            None
        }
    };
    if let Some((failed_attempts, latest_error)) = summary {
        warn!(
            failed_attempts,
            latest_error = %latest_error,
            "WebSocket connection attempts failing; retrying with jittered backoff"
        );
    }
}

/// Capped exponential backoff with equal jitter. Without the jitter, every
/// socket that dropped on the same network blip retries in lockstep on the
/// same 1s/2s/4s... schedule - a synchronized thundering herd on every cycle.
/// Equal jitter spreads each connection's next attempt across [50%, 100%] of
/// the computed delay so they desynchronise.
fn jittered_backoff(base_delay_ms: u64, retry_count: u32) -> Duration {
    let capped = base_delay_ms
        .saturating_mul(2_u64.saturating_pow(retry_count))
        .min(60_000);
    let half = capped / 2;
    let jitter = if half > 0 {
        rand::thread_rng().gen_range(0..=half)
    } else {
        0
    };
    Duration::from_millis(half + jitter)
}

/// A session shorter than this is treated as a failed connection rather than a
/// healthy one that happened to end: the socket came up, produced little or
/// nothing, and dropped. Reconnecting to it deserves backoff, not an immediate
/// retry.
const WS_HEALTHY_SESSION: Duration = Duration::from_secs(60);

/// Floor on the gap between one session ending and the next connect. Even a
/// perfectly healthy socket that drops gets this much pause, so a venue that
/// cycles connections can never be reconnected in a tight loop.
const WS_RECONNECT_FLOOR_MS: u64 = 1_000;

/// Paces a self-reconnecting socket loop.
///
/// Every one of these loops used to back off *only* when `connect_async`
/// itself returned an error. A connection that was accepted and then dropped -
/// which is what a venue does when it rejects a subscription, rate-limits, or
/// idles you out - fell through to the top of the loop and reconnected with no
/// delay at all. The retry counter inside `connect_with_retry` never engaged
/// either, because from its point of view every attempt *succeeded*. The
/// result was a hot reconnect loop that logged "WebSocket connected" a few
/// dozen times a minute forever, and it was invisible in the logs precisely
/// because the connects were succeeding.
///
/// That storm is also what fed the process's memory growth: each connect runs
/// a DNS lookup on Tokio's blocking pool, whose threads are created and
/// retired on demand, and glibc mints a fresh never-returned 64 MB malloc
/// arena per new thread. The reconnect rate was the throttle on an arena leak.
///
/// So: back off on *dropped sessions*, not just on failed connects. A session
/// that lasted at least `WS_HEALTHY_SESSION` resets the escalation - it was a
/// working socket, and an ordinary drop shouldn't be penalised - but still
/// takes the floor delay.
pub struct ReconnectPacer {
    /// Consecutive sessions that ended before they proved healthy.
    consecutive_failures: u32,
}

impl Default for ReconnectPacer {
    fn default() -> Self {
        Self::new()
    }
}

impl ReconnectPacer {
    pub fn new() -> Self {
        Self {
            consecutive_failures: 0,
        }
    }

    /// Await the delay owed after a session that was established at
    /// `connected_at` has ended, for whatever reason.
    pub async fn session_ended(&mut self, connected_at: TokioInstant) {
        if TokioInstant::now().duration_since(connected_at) >= WS_HEALTHY_SESSION {
            self.consecutive_failures = 0;
        } else {
            self.consecutive_failures = self.consecutive_failures.saturating_add(1);
        }
        self.sleep_for_current_level().await;
    }

    /// Await the delay owed after `connect_with_retry` gave up entirely.
    pub async fn connect_failed(&mut self) {
        self.consecutive_failures = self.consecutive_failures.saturating_add(1);
        self.sleep_for_current_level().await;
    }

    async fn sleep_for_current_level(&self) {
        // `jittered_backoff` is exponential from the *first* retry, so a single
        // isolated drop would otherwise wait 0.5-1s anyway; the floor keeps a
        // healthy reconnect prompt while still never being instant.
        let delay = jittered_backoff(
            WS_RECONNECT_FLOOR_MS,
            self.consecutive_failures.saturating_sub(1).min(6),
        );
        sleep(delay).await;
    }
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
                    info!("WebSocket connected to {}", self.url);
                    self.retry_count = 0; // Reset on successful connection
                    return Ok(ws_stream);
                }
                Err(e) if self.retry_count < self.max_retries => {
                    record_ws_connection_failure(&e.to_string());
                    let delay = jittered_backoff(self.base_delay_ms, self.retry_count);
                    tokio::time::sleep(delay).await;
                    self.retry_count += 1;
                }
                Err(e) => {
                    record_ws_connection_failure(&e.to_string());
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

            BINANCE_CONNECTION_WINDOW.saturating_sub(now.duration_since(*attempts.front().unwrap()))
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
    let base_delay_ms = 1000u64;

    loop {
        match connect_async(url).await {
            Ok(result) => {
                info!("WebSocket connected to {}", url);
                return Ok(result);
            }
            Err(e) if retry_count < max_retries => {
                record_ws_connection_failure(&e.to_string());
                let delay = jittered_backoff(base_delay_ms, retry_count);
                tokio::time::sleep(delay).await;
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
    let base_delay_ms = 1000u64;

    loop {
        binance_wait_for_connection_slot().await;
        match connect_async(url).await {
            Ok(result) => {
                info!("WebSocket connected to {}", url);
                return Ok(result);
            }
            Err(e) if retry_count < max_retries => {
                record_ws_connection_failure(&e.to_string());
                let delay = jittered_backoff(base_delay_ms, retry_count);
                sleep(delay).await;
                retry_count += 1;
            }
            Err(e) => {
                record_ws_connection_failure(&e.to_string());
                return Err(e.into());
            }
        }
    }
}

/// Zero-copy view over a bookTicker payload as it arrives inside a Binance
/// *combined* stream frame. Field names (`s`/`b`/`a`/`B`/`A`) are identical
/// between Spot and USDⓈ-M Futures. We borrow the symbol too (combined streams
/// don't tell you which symbol a frame is for via the URL, only via the data).
#[derive(Deserialize)]
struct CombinedBookTicker<'a> {
    #[serde(rename = "s", borrow)]
    symbol: &'a str,
    #[serde(rename = "b", borrow)]
    bid_price: &'a str,
    #[serde(rename = "a", borrow)]
    ask_price: &'a str,
    #[serde(rename = "B", borrow)]
    bid_size: &'a str,
    #[serde(rename = "A", borrow)]
    ask_size: &'a str,
}

/// Combined-stream envelope: `{"stream":"btcusdt@bookTicker","data":{...}}`.
/// We only need `data`; the `stream` name is redundant with `data.s`.
#[derive(Deserialize)]
struct CombinedStreamFrame<'a> {
    #[serde(borrow)]
    data: CombinedBookTicker<'a>,
}

/// Binance permits up to 1024 streams on a single connection; we cap a bit
/// lower so a very wide universe spreads across a handful of connections
/// (and one slow connection can't stall the whole book) while still
/// collapsing the common tens-of-symbols case into a single socket.
const BINANCE_STREAMS_PER_CONNECTION: usize = 100;

/// Open Binance bookTicker quote streams over **combined** connections - one
/// socket carrying many symbols (`/stream?streams=a@bookTicker/b@bookTicker/...`)
/// instead of one socket per symbol. This replaces the per-symbol fan-out that
/// multiplied Binance's connection-rate-limit pressure (and turned every
/// reconnect into an N-way handshake storm). Symbols are chunked at
/// `BINANCE_STREAMS_PER_CONNECTION`; each chunk gets one self-reconnecting
/// task. `base_ws_url` is the scheme+host (e.g. `wss://fstream.binance.com`).
///
/// `exchange_symbols` must be the venue-native symbols (e.g. `BTCUSDT`); the
/// `symbol` we put on each `QuoteSignal` is taken from the frame's `s` field,
/// which Binance echoes in that same uppercase form - so it routes straight
/// through the adapter's reverse symbol map without extra bookkeeping.
pub fn start_binance_combined_book_ticker(
    base_ws_url: &str,
    exchange_symbols: &[String],
    exchange_type: ExchangeType,
    signal_sender: broadcast::Sender<QuoteSignal>,
) {
    for chunk in exchange_symbols.chunks(BINANCE_STREAMS_PER_CONNECTION) {
        let streams = chunk
            .iter()
            .map(|symbol| format!("{}@bookTicker", symbol.to_lowercase()))
            .collect::<Vec<_>>()
            .join("/");
        let url = format!("{base_ws_url}/stream?streams={streams}");
        let sender = signal_sender.clone();
        let exchange_type = exchange_type.clone();

        tokio::spawn(async move {
            let mut pacer = ReconnectPacer::new();
            loop {
                if sender.receiver_count() == 0 {
                    return;
                }
                match connect_with_retry_binance(&url).await {
                    Ok((ws_stream, _)) => {
                        let connected_at = TokioInstant::now();
                        let (mut write, mut read) = ws_stream.split();
                        let mut last_ping = TokioInstant::now();
                        let mut last_send_at = TokioInstant::now() - Duration::from_secs(1);
                        let ping_interval = Duration::from_secs(20);

                        loop {
                            tokio::select! {
                                msg = read.next() => {
                                    match msg {
                                        Some(Ok(Message::Text(text))) => {
                                            // Zero-copy: borrow the price/size strings straight
                                            // out of the frame buffer. Same hot-path discipline
                                            // as the per-symbol parse this replaces.
                                            if let Ok(frame) = serde_json::from_str::<CombinedStreamFrame>(&text) {
                                                let d = frame.data;
                                                if let (Ok(bid_price), Ok(ask_price), Ok(bid_size), Ok(ask_size)) = (
                                                    d.bid_price.parse(),
                                                    d.ask_price.parse(),
                                                    d.bid_size.parse(),
                                                    d.ask_size.parse(),
                                                ) {
                                                    let signal = QuoteSignal {
                                                        symbol: d.symbol.to_string(),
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
                        pacer.session_ended(connected_at).await;
                    }
                    Err(_) => pacer.connect_failed().await,
                }
            }
        });
    }
}

/// One top-of-book quote extracted from a venue's combined-stream message,
/// already normalised to the venue-native symbol form (so it routes straight
/// through the adapter's reverse symbol map).
pub struct ParsedQuote {
    pub symbol: String,
    pub bid_price: Decimal,
    pub ask_price: Decimal,
    pub bid_size: Decimal,
    pub ask_size: Decimal,
}

/// How to keep a combined JSON quote stream alive. Venues differ: some want a
/// WS-level ping frame, OKX wants the literal text `ping`, Bybit wants a JSON
/// `{"op":"ping"}`.
pub enum WsKeepAlive {
    Frame { interval: Duration },
    Text { payload: String, interval: Duration },
    Json { payload: Value, interval: Duration },
}

impl WsKeepAlive {
    fn interval(&self) -> Duration {
        match self {
            WsKeepAlive::Frame { interval }
            | WsKeepAlive::Text { interval, .. }
            | WsKeepAlive::Json { interval, .. } => *interval,
        }
    }

    async fn send(
        &self,
        write: &mut SplitSink<WebSocketStream<MaybeTlsStream<TcpStream>>, Message>,
    ) -> Result<()> {
        match self {
            WsKeepAlive::Frame { .. } => write.send(Message::Ping(vec![].into())).await?,
            WsKeepAlive::Text { payload, .. } => {
                write.send(Message::Text(payload.clone().into())).await?
            }
            WsKeepAlive::Json { payload, .. } => {
                write
                    .send(Message::Text(payload.to_string().into()))
                    .await?
            }
        }
        Ok(())
    }
}

/// Generic combined-stream driver for text/JSON venues (OKX, Bybit, Kraken v2,
/// Coinbase): ONE self-reconnecting connection that subscribes to many symbols
/// and routes each incoming message by the symbol embedded in it. This is the
/// non-Binance analogue of `start_binance_combined_book_ticker` - it replaces
/// the previous one-socket-per-symbol fan-out so a wide universe (and the
/// reconnect storm when the host network blips) stays flat. `subscribe` is the
/// set of messages to send right after connecting; `parse` turns one incoming
/// JSON value into a `ParsedQuote` (returning `None` to skip acks, heartbeats,
/// and anything that isn't a quote).
pub fn start_combined_json_quotes(
    url: String,
    subscribe: Vec<Value>,
    keep_alive: WsKeepAlive,
    exchange_type: ExchangeType,
    parse: fn(&Value) -> Option<ParsedQuote>,
    signal_sender: broadcast::Sender<QuoteSignal>,
) {
    tokio::spawn(async move {
        let interval = keep_alive.interval();
        let mut pacer = ReconnectPacer::new();
        loop {
            if signal_sender.receiver_count() == 0 {
                return;
            }
            match connect_with_retry(&url).await {
                Ok((ws_stream, _)) => {
                    let connected_at = TokioInstant::now();
                    let (mut write, mut read) = ws_stream.split();

                    let mut subscribe_failed = false;
                    for msg in &subscribe {
                        if write
                            .send(Message::Text(msg.to_string().into()))
                            .await
                            .is_err()
                        {
                            subscribe_failed = true;
                            break;
                        }
                    }
                    if subscribe_failed {
                        pacer.session_ended(connected_at).await;
                        continue;
                    }

                    let mut last_ping = TokioInstant::now();
                    loop {
                        tokio::select! {
                            msg = read.next() => {
                                match msg {
                                    Some(Ok(Message::Text(text))) => {
                                        if let Ok(value) = serde_json::from_str::<Value>(&text) {
                                            if let Some(q) = parse(&value) {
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
                            _ = sleep_until(last_ping + interval) => {
                                if keep_alive.send(&mut write).await.is_err() {
                                    break;
                                }
                                last_ping = TokioInstant::now();
                            }
                        }
                    }
                    pacer.session_ended(connected_at).await;
                }
                Err(_) => pacer.connect_failed().await,
            }
        }
    });
}

/// How a venue frames its quote stream on the wire.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FrameCodec {
    /// JSON in text frames.
    Text,
    /// JSON gzip-compressed into binary frames (HTX, BingX). Their pings arrive
    /// compressed too, so a driver that only reads text frames never sees the
    /// ping, never answers it, and is dropped by the venue every few seconds.
    Gzip,
}

impl FrameCodec {
    fn decode(self, message: &Message) -> Option<String> {
        use std::io::Read;
        match message {
            Message::Text(text) => Some(text.to_string()),
            Message::Binary(bytes) => match self {
                FrameCodec::Gzip => {
                    let mut out = String::new();
                    flate2::read::GzDecoder::new(&bytes[..])
                        .read_to_string(&mut out)
                        .ok()
                        .map(|_| out)
                }
                FrameCodec::Text => std::str::from_utf8(bytes).ok().map(str::to_string),
            },
            _ => None,
        }
    }
}

/// One connection's worth of venue-specific stream state.
///
/// [`start_combined_json_quotes`] covers venues whose every message is a
/// self-contained quote. Some are not, and a stateless `fn(&Value)` cannot
/// serve them:
///   * Bitfinex names the pair only in the subscribe acknowledgement; every
///     later update carries just a numeric channel id.
///   * Gemini streams book *changes*, so the top of book exists only as a book
///     the client maintains.
///   * HTX, BingX and Crypto.com ping at the application level and drop a
///     client that doesn't echo a reply built from the ping itself.
///
/// A session is created fresh for every connection, because channel ids and
/// books rebuilt from a snapshot die with the socket that issued them.
pub trait QuoteStreamSession: Send + 'static {
    /// Handle one decoded frame. Push anything the venue expects back (an
    /// application-level pong, a heartbeat acknowledgement) onto `replies`, and
    /// return the quotes the frame carried, if any.
    fn on_frame(&mut self, frame: &str, replies: &mut Vec<String>) -> Vec<ParsedQuote>;
}

/// Connection parameters for [`start_quote_stream`].
pub struct QuoteStreamSpec {
    pub url: String,
    /// Sent as text frames right after connecting (after `subscribe_delay`).
    pub subscribe: Vec<String>,
    /// Crypto.com rate-limits requests sent in the first second of a
    /// connection, so its subscribe has to wait; zero everywhere else.
    pub subscribe_delay: Duration,
    pub keep_alive: WsKeepAlive,
    pub codec: FrameCodec,
    pub exchange_type: ExchangeType,
}

/// Stateful counterpart of [`start_combined_json_quotes`]: one self-reconnecting
/// connection, paced by [`ReconnectPacer`], whose frames are decoded per
/// `spec.codec` and interpreted by a fresh [`QuoteStreamSession`] per
/// connection.
pub fn start_quote_stream<S, F>(
    spec: QuoteStreamSpec,
    new_session: F,
    signal_sender: broadcast::Sender<QuoteSignal>,
) where
    S: QuoteStreamSession,
    F: Fn() -> S + Send + 'static,
{
    tokio::spawn(async move {
        let interval = spec.keep_alive.interval();
        let mut pacer = ReconnectPacer::new();
        loop {
            if signal_sender.receiver_count() == 0 {
                return;
            }
            match connect_with_retry(&spec.url).await {
                Ok((ws_stream, _)) => {
                    let connected_at = TokioInstant::now();
                    let (mut write, mut read) = ws_stream.split();
                    let mut session = new_session();

                    if !spec.subscribe_delay.is_zero() {
                        sleep(spec.subscribe_delay).await;
                    }
                    let mut subscribe_failed = false;
                    for msg in &spec.subscribe {
                        if write
                            .send(Message::Text(msg.clone().into()))
                            .await
                            .is_err()
                        {
                            subscribe_failed = true;
                            break;
                        }
                    }
                    if subscribe_failed {
                        pacer.session_ended(connected_at).await;
                        continue;
                    }

                    let mut replies: Vec<String> = Vec::new();
                    let mut last_ping = TokioInstant::now();
                    'session: loop {
                        tokio::select! {
                            msg = read.next() => {
                                let frame = match msg {
                                    Some(Ok(Message::Ping(payload))) => {
                                        if write.send(Message::Pong(payload)).await.is_err() {
                                            break 'session;
                                        }
                                        continue;
                                    }
                                    Some(Ok(Message::Close(_))) | Some(Err(_)) | None => break 'session,
                                    Some(Ok(message)) => message,
                                };
                                let Some(text) = spec.codec.decode(&frame) else { continue };
                                for q in session.on_frame(&text, &mut replies) {
                                    let signal = QuoteSignal {
                                        symbol: q.symbol,
                                        bid_price: q.bid_price,
                                        ask_price: q.ask_price,
                                        bid_size: q.bid_size,
                                        ask_size: q.ask_size,
                                        timestamp: chrono::Utc::now(),
                                        exchange_type: spec.exchange_type.clone(),
                                    };
                                    if signal_sender.send(signal).is_err() {
                                        return;
                                    }
                                }
                                for reply in replies.drain(..) {
                                    if write.send(Message::Text(reply.into())).await.is_err() {
                                        break 'session;
                                    }
                                }
                            }
                            _ = sleep_until(last_ping + interval) => {
                                if spec.keep_alive.send(&mut write).await.is_err() {
                                    break 'session;
                                }
                                last_ping = TokioInstant::now();
                            }
                        }
                    }
                    pacer.session_ended(connected_at).await;
                }
                Err(_) => pacer.connect_failed().await,
            }
        }
    });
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

#[cfg(test)]
mod tests {
    use super::*;

    /// The bug this guards: a socket that connects and is immediately dropped
    /// used to reconnect with *zero* delay, forever. Whatever else the pacer
    /// does, it must never hand back an instant retry.
    #[tokio::test(start_paused = true)]
    async fn a_dropped_session_is_never_retried_instantly() {
        let mut pacer = ReconnectPacer::new();
        let connected_at = TokioInstant::now();
        // A session that died the moment it opened.
        let before = TokioInstant::now();
        pacer.session_ended(connected_at).await;
        assert!(TokioInstant::now().duration_since(before) > Duration::ZERO);
    }

    /// Repeated short sessions - the reconnect-storm signature - have to
    /// escalate, so a venue that keeps closing on us is backed off rather than
    /// hammered at a fixed rate.
    #[tokio::test(start_paused = true)]
    async fn repeated_short_sessions_escalate() {
        let mut pacer = ReconnectPacer::new();

        let first_start = TokioInstant::now();
        pacer.session_ended(TokioInstant::now()).await;
        let first = TokioInstant::now().duration_since(first_start);

        // Drive the escalation well past the first step.
        for _ in 0..8 {
            pacer.session_ended(TokioInstant::now()).await;
        }

        let last_start = TokioInstant::now();
        pacer.session_ended(TokioInstant::now()).await;
        let last = TokioInstant::now().duration_since(last_start);

        assert!(
            last > first,
            "escalation stalled: first={first:?} last={last:?}"
        );
        // Capped, not unbounded.
        assert!(
            last <= Duration::from_secs(60),
            "delay exceeded cap: {last:?}"
        );
    }

    /// A socket that ran healthily for a long time and then dropped is an
    /// ordinary event, not a failure - it must not inherit the escalation
    /// earned by earlier bad sessions.
    #[tokio::test(start_paused = true)]
    async fn a_healthy_session_resets_the_escalation() {
        let mut pacer = ReconnectPacer::new();
        for _ in 0..8 {
            pacer.session_ended(TokioInstant::now()).await;
        }

        // Now a session that stayed up comfortably past the healthy threshold.
        let connected_at = TokioInstant::now();
        tokio::time::sleep(WS_HEALTHY_SESSION + Duration::from_secs(1)).await;

        let start = TokioInstant::now();
        pacer.session_ended(connected_at).await;
        let delay = TokioInstant::now().duration_since(start);

        assert!(
            delay <= Duration::from_millis(WS_RECONNECT_FLOOR_MS),
            "healthy drop was penalised: {delay:?}"
        );
    }
}
