//! Market-data recorder.
//!
//! Captures real L2 order-book snapshots from live venues to a JSONL file so
//! they can be replayed deterministically by [`crate::backtest`]. One JSON
//! object per line; each is a depth snapshot stamped with a wall-clock
//! millisecond timestamp. Recording the *book* (not just top-of-book) is what
//! lets the backtester reproduce realistic slippage — the same thing shadow
//! mode does live, but now repeatable.
//!
//! Run with `ARB_RUN_MODE=record`. Tuned by env:
//! - `ARB_RECORD_OUT`         output path (default `recording.jsonl`). A path
//!                            ending in `.gz` is gzip-compressed on the fly —
//!                            recommended for long runs, since raw L2 depth is
//!                            bulky (~GB/day) and compresses ~5-10x.
//! - `ARB_RECORD_DEPTH`       L2 levels per snapshot (default 50)
//! - `ARB_RECORD_INTERVAL_MS` poll cadence per (venue, symbol) (default 250)
//! - `ARB_RECORD_SECS`        stop after N seconds (default 0 = until Ctrl-C)
//! - `ARB_RECORD_APPEND`      `1`/`true` to append to an existing output instead
//!                            of truncating it, so a restarted recorder resumes
//!                            the same file (gzip members concatenate cleanly,
//!                            and the replay reader handles multi-member gzip).
//! - `ARB_RECORD_ENSURE_DAYS` when set, "top up to N days" mode (deploy-time
//!                            bootstrap): measure how much the existing output
//!                            already spans, exit immediately if it's ≥ N days,
//!                            otherwise record only the *deficit* (appending)
//!                            and stop. Overrides `ARB_RECORD_SECS`/`_APPEND`.
//!
//! Durability: the writer flushes every [`FLUSH_EVERY`] lines, so an abrupt
//! kill loses at most that many trailing snapshots rather than the whole
//! in-flight buffer.

use crate::config::BotConfig;
use crate::venue::Venue;
use anyhow::Result;
use flate2::Compression;
use flate2::read::GzDecoder;
use flate2::write::GzEncoder;
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use std::io::{BufRead, BufReader, BufWriter, Write};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::mpsc;
use tokio::time::{MissedTickBehavior, interval};
use tracing::{info, warn};

/// One recorded depth snapshot. Prices/quantities are kept as `Decimal` so a
/// round-trip through JSON loses no precision. `bids` are best-first
/// (descending price); `asks` best-first (ascending price).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RecordedBook {
    /// Wall-clock capture time, milliseconds since the Unix epoch. Used by the
    /// backtester to order events and to enforce recorded-time staleness /
    /// cooldown gates.
    pub ts_ms: i64,
    pub exchange: String,
    pub symbol: String,
    pub bids: Vec<(Decimal, Decimal)>,
    pub asks: Vec<(Decimal, Decimal)>,
}

/// Flush the writer every this many lines so a crash loses only the trailing
/// few snapshots, not the whole OS/encoder buffer.
const FLUSH_EVERY: u64 = 256;

fn env_u32(key: &str, default: u32) -> u32 {
    std::env::var(key)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

fn env_bool(key: &str) -> bool {
    std::env::var(key)
        .map(|v| matches!(v.trim().to_ascii_lowercase().as_str(), "1" | "true" | "yes"))
        .unwrap_or(false)
}

/// Drain recorded snapshots from `rx` into `sink` as newline-delimited JSON,
/// returning the number of lines written. Synchronous (`blocking_recv`) so it
/// can run on a blocking thread alongside the sync gzip encoder. Flushes every
/// [`FLUSH_EVERY`] lines so a crash loses only the trailing few snapshots.
fn drain_to<W: Write>(rx: &mut mpsc::Receiver<RecordedBook>, sink: &mut W) -> u64 {
    let mut written: u64 = 0;
    while let Some(book) = rx.blocking_recv() {
        match serde_json::to_string(&book) {
            Ok(mut line) => {
                line.push('\n');
                if let Err(error) = sink.write_all(line.as_bytes()) {
                    warn!(?error, "recorder: write failed");
                    break;
                }
                written += 1;
                if written % FLUSH_EVERY == 0 {
                    if let Err(error) = sink.flush() {
                        warn!(?error, "recorder: periodic flush failed");
                        break;
                    }
                }
            }
            Err(error) => warn!(?error, "recorder: serialize failed"),
        }
    }
    written
}

/// Open the recorder's output file, truncating by default or appending when
/// `ARB_RECORD_APPEND` is set (so a restarted recorder resumes the same file).
fn open_output(path: &str, append: bool) -> std::io::Result<std::fs::File> {
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create(true);
    if append {
        options.append(true);
    } else {
        options.truncate(true);
    }
    options.open(path)
}

/// Capture-time span (seconds) already present in `path`: `max(ts) − min(ts)`
/// over the recorded snapshots. Returns 0 when the file is missing, empty, or
/// unreadable. Reads only the `ts_ms` field, so it's cheap even on a big gzip.
fn existing_span_secs(path: &str) -> i64 {
    #[derive(Deserialize)]
    struct TsOnly {
        ts_ms: i64,
    }
    let Ok(file) = std::fs::File::open(path) else {
        return 0;
    };
    let reader: Box<dyn BufRead> = if path.ends_with(".gz") {
        Box::new(BufReader::new(GzDecoder::new(file)))
    } else {
        Box::new(BufReader::new(file))
    };
    let (mut min, mut max) = (i64::MAX, i64::MIN);
    for line in reader.lines() {
        let Ok(line) = line else { break };
        if let Ok(row) = serde_json::from_str::<TsOnly>(&line) {
            min = min.min(row.ts_ms);
            max = max.max(row.ts_ms);
        }
    }
    if max < min { 0 } else { (max - min) / 1000 }
}

/// Entry point for `ARB_RUN_MODE=record`. Builds the configured venues, spawns
/// one polling task per (venue, symbol), and streams snapshots to a JSONL file
/// until the duration elapses or Ctrl-C.
pub async fn run(config: BotConfig) -> Result<()> {
    let out_path =
        std::env::var("ARB_RECORD_OUT").unwrap_or_else(|_| "recording.jsonl".to_string());
    let depth = env_u32("ARB_RECORD_DEPTH", 50);
    let interval_ms = env_u32("ARB_RECORD_INTERVAL_MS", 250).max(1) as u64;
    let mut duration_secs = env_u32("ARB_RECORD_SECS", 0);
    let mut append = env_bool("ARB_RECORD_APPEND");

    // "Ensure N days" bootstrap: only record the deficit, and skip entirely if
    // the output already covers the target. Lets a deploy run the recorder
    // unconditionally — it records on a fresh volume, no-ops once it has enough.
    if let Some(ensure_days) = std::env::var("ARB_RECORD_ENSURE_DAYS")
        .ok()
        .and_then(|v| v.parse::<f64>().ok())
        .filter(|d| *d > 0.0)
    {
        let target_secs = (ensure_days * 86_400.0) as i64;
        let have_secs = existing_span_secs(&out_path);
        if have_secs >= target_secs {
            info!(
                path = %out_path,
                have_days = have_secs as f64 / 86_400.0,
                target_days = ensure_days,
                "recorder: already have enough data — nothing to record"
            );
            return Ok(());
        }
        let deficit = (target_secs - have_secs).max(1) as u32;
        info!(
            path = %out_path,
            have_days = have_secs as f64 / 86_400.0,
            target_days = ensure_days,
            record_secs = deficit,
            "recorder: topping up to target coverage"
        );
        duration_secs = deficit;
        append = true; // extend the existing file rather than overwrite it
    }

    // Raw adapters (no shadow wrapping) — we want the real book.
    let exchanges = crate::app::build_exchanges(&config, false)?;

    let (tx, mut rx) = mpsc::channel::<RecordedBook>(4096);

    // Writer task: owns the file, drains the channel, flushes on close. Runs on
    // a blocking thread because gzip (flate2) is synchronous; the recorder
    // process does nothing else, so a dedicated blocking writer is the clean
    // fit. A `.gz` output path is compressed on the fly.
    let writer_path = out_path.clone();
    let writer = tokio::task::spawn_blocking(move || -> u64 {
        let file = match open_output(&writer_path, append) {
            Ok(file) => file,
            Err(error) => {
                warn!(path = %writer_path, ?error, "recorder: failed to open output file");
                return 0;
            }
        };
        if writer_path.ends_with(".gz") {
            // GzEncoder must be finished (not just flushed) to write the gzip
            // trailer, so own it here and call finish() after draining.
            let mut encoder = GzEncoder::new(BufWriter::new(file), Compression::default());
            let written = drain_to(&mut rx, &mut encoder);
            if let Err(error) = encoder.finish() {
                warn!(?error, "recorder: gzip finish failed");
            }
            written
        } else {
            let mut buf = BufWriter::new(file);
            let written = drain_to(&mut rx, &mut buf);
            let _ = buf.flush();
            written
        }
    });

    // One poller per (venue, symbol).
    let mut pollers = Vec::new();
    for venue in &exchanges {
        for symbol in venue.symbols() {
            let venue: Arc<dyn Venue> = Arc::clone(venue);
            let symbol = symbol.clone();
            let tx = tx.clone();
            pollers.push(tokio::spawn(async move {
                let mut ticker = interval(Duration::from_millis(interval_ms));
                ticker.set_missed_tick_behavior(MissedTickBehavior::Skip);
                loop {
                    ticker.tick().await;
                    let Some(book) = venue.order_book(&symbol, depth).await else {
                        continue;
                    };
                    let record = RecordedBook {
                        ts_ms: chrono::Utc::now().timestamp_millis(),
                        exchange: venue.id().0.clone(),
                        symbol: symbol.0.clone(),
                        bids: book
                            .bids
                            .into_iter()
                            .map(|l| (l.price, l.quantity))
                            .collect(),
                        asks: book
                            .asks
                            .into_iter()
                            .map(|l| (l.price, l.quantity))
                            .collect(),
                    };
                    if tx.send(record).await.is_err() {
                        break; // writer gone
                    }
                }
            }));
        }
    }
    drop(tx); // only poller clones keep the channel alive now

    info!(
        path = %out_path,
        venues = exchanges.len(),
        depth,
        interval_ms,
        duration_secs,
        append,
        "recorder started — capturing real L2 depth"
    );

    // Stop on duration (if set) or Ctrl-C, then abort pollers so the writer's
    // channel closes and it flushes.
    if duration_secs > 0 {
        tokio::select! {
            _ = tokio::time::sleep(Duration::from_secs(duration_secs as u64)) => {}
            _ = tokio::signal::ctrl_c() => {}
        }
    } else {
        let _ = tokio::signal::ctrl_c().await;
    }

    for poller in pollers {
        poller.abort();
    }
    let written = writer.await.unwrap_or(0);
    info!(path = %out_path, snapshots = written, "recorder stopped");
    Ok(())
}
