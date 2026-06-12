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

use crate::exchanges::traits::{ExchangeType, Kline, WebSocketSignal};
use rust_decimal::Decimal;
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
    let base_delay_ms = 1000u64;

    loop {
        match connect_async(url).await {
            Ok(result) => {
                info!("✅ WebSocket connected to {}", url);
                return Ok(result);
            }
            Err(e) if retry_count < max_retries => {
                let delay = Duration::from_millis(std::cmp::min(
                    base_delay_ms * 2_u64.pow(retry_count),
                    60000,
                ));
                warn!(
                    "WebSocket connection failed (attempt {}/{}): {}. Retrying in {:?}",
                    retry_count + 1,
                    max_retries,
                    e,
                    delay
                );
                tokio::time::sleep(delay).await;
                retry_count += 1;
            }
            Err(e) => {
                error!(
                    "WebSocket connection failed after {} attempts: {}",
                    max_retries, e
                );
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
                info!("✅ WebSocket connected to {}", url);
                return Ok(result);
            }
            Err(e) if retry_count < max_retries => {
                let delay = Duration::from_millis(std::cmp::min(
                    base_delay_ms * 2_u64.pow(retry_count),
                    60000,
                ));
                warn!(
                    "WebSocket connection failed (attempt {}/{}): {}. Retrying in {:?}",
                    retry_count + 1,
                    max_retries,
                    e,
                    delay
                );
                sleep(delay).await;
                retry_count += 1;
            }
            Err(e) => {
                error!(
                    "WebSocket connection failed after {} attempts: {}",
                    max_retries, e
                );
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
