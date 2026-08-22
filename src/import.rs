//! Historical market-data importer.
//!
//! Converts an external L2 order-book export into the JSONL [`RecordedBook`]
//! format the [`crate::backtest`] replayer consumes - so you can backtest on
//! months of third-party history (Tardis, Kaiko, CoinAPI, an exchange archive,
//! a SQL dump, ...) instead of only data you recorded yourself going forward.
//!
//! Rather than chase every vendor's bespoke schema, the importer reads one
//! universal **long/tidy CSV** that anything can be massaged into with a few
//! lines of script:
//!
//! ```text
//! ts_ms,exchange,symbol,side,price,quantity
//! 1700000000000,binance,BTC/USDT,bid,42999.5,1.2
//! 1700000000000,binance,BTC/USDT,ask,43000.5,0.8
//! 1700000000000,kraken,BTC/USDT,bid,42998.0,2.0
//! ...
//! ```
//!
//! - One row per price level. `side` is `bid`/`ask` (also accepts
//!   `buy`/`sell`/`b`/`a`). `ts_ms` is the snapshot's capture time in epoch ms.
//! - All rows sharing the same `(ts_ms, exchange, symbol)` form one snapshot.
//!   Rows for a snapshot **must be contiguous** (the usual result of exporting
//!   sorted by exchange/symbol/time); the importer groups consecutive runs and
//!   emits one [`RecordedBook`] each, sorting bids best-first (desc) and asks
//!   best-first (asc) so the fill simulator can walk them.
//! - A leading header row is auto-detected (skipped if the first field isn't a
//!   number) - column *order* is fixed, names are ignored.
//!
//! Both sides stream, so multi-GB inputs convert in bounded memory. `.gz`
//! input and `.gz` output are handled transparently by extension.
//!
//! Run with `ARB_RUN_MODE=import`, tuned by env:
//! - `ARB_IMPORT_IN`   input CSV path (`.gz` ok). Required.
//! - `ARB_IMPORT_OUT`  output path (default `recording.jsonl`; `.gz` ok).

use crate::record::RecordedBook;
use anyhow::{Result, anyhow};
use flate2::Compression;
use flate2::read::GzDecoder;
use flate2::write::GzEncoder;
use rust_decimal::Decimal;
use std::fs::File;
use std::io::{BufRead, BufReader, BufWriter, Write};
use std::str::FromStr;
use tracing::{info, warn};

/// Entry point for `ARB_RUN_MODE=import`.
pub fn run() -> Result<()> {
    let in_path = std::env::var("ARB_IMPORT_IN")
        .map_err(|_| anyhow!("ARB_RUN_MODE=import requires ARB_IMPORT_IN=<input.csv>"))?;
    let out_path =
        std::env::var("ARB_IMPORT_OUT").unwrap_or_else(|_| "recording.jsonl".to_string());

    let reader = open_reader(&in_path)
        .map_err(|error| anyhow!("failed to open import input {in_path}: {error}"))?;
    let file = File::create(&out_path)
        .map_err(|error| anyhow!("failed to create import output {out_path}: {error}"))?;

    let (snapshots, levels, bad_lines) = if out_path.ends_with(".gz") {
        let mut encoder = GzEncoder::new(BufWriter::new(file), Compression::default());
        let counts = convert(reader, &mut encoder)?;
        encoder
            .finish()
            .map_err(|error| anyhow!("failed to finalize gzip output {out_path}: {error}"))?;
        counts
    } else {
        let mut writer = BufWriter::new(file);
        let counts = convert(reader, &mut writer)?;
        writer
            .flush()
            .map_err(|error| anyhow!("failed to flush output {out_path}: {error}"))?;
        counts
    };

    info!(
        input = %in_path,
        output = %out_path,
        snapshots,
        levels,
        bad_lines,
        "import complete"
    );
    println!(
        "imported {snapshots} snapshots ({levels} levels, {bad_lines} bad rows) \
         from {in_path} -> {out_path}"
    );
    Ok(())
}

/// Open a CSV for streaming reads, transparently decompressing `.gz`.
fn open_reader(path: &str) -> std::io::Result<Box<dyn BufRead>> {
    let file = File::open(path)?;
    if path.ends_with(".gz") {
        Ok(Box::new(BufReader::new(GzDecoder::new(file))))
    } else {
        Ok(Box::new(BufReader::new(file)))
    }
}

/// One parsed CSV row: a single price level on one venue/symbol at one time.
struct Row {
    ts_ms: i64,
    exchange: String,
    symbol: String,
    is_bid: bool,
    price: Decimal,
    quantity: Decimal,
}

/// Stream rows from `reader`, group contiguous `(ts_ms, exchange, symbol)` runs
/// into [`RecordedBook`]s, and write each as a JSON line to `sink`. Returns
/// `(snapshots, levels, bad_rows)`.
fn convert<R: BufRead, W: Write>(reader: R, sink: &mut W) -> Result<(u64, u64, u64)> {
    let mut snapshots = 0u64;
    let mut levels = 0u64;
    let mut bad_lines = 0u64;
    let mut first_line = true;

    // The snapshot currently being assembled from contiguous same-key rows.
    let mut current: Option<RecordedBook> = None;

    for line in reader.lines() {
        let line = line.map_err(|error| anyhow!("error reading import input: {error}"))?;
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        // Auto-skip a leading header row (first field not numeric).
        if first_line {
            first_line = false;
            let first_field = trimmed.split(',').next().unwrap_or("");
            if first_field.trim().parse::<i64>().is_err() {
                continue;
            }
        }

        let Some(row) = parse_row(trimmed) else {
            bad_lines += 1;
            continue;
        };

        // Flush the in-progress snapshot when the key changes.
        let same_key = current.as_ref().is_some_and(|book| {
            book.ts_ms == row.ts_ms && book.exchange == row.exchange && book.symbol == row.symbol
        });
        if !same_key {
            if let Some(book) = current.take() {
                write_book(sink, &book)?;
                snapshots += 1;
            }
            current = Some(RecordedBook {
                ts_ms: row.ts_ms,
                exchange: row.exchange.clone(),
                symbol: row.symbol.clone(),
                bids: Vec::new(),
                asks: Vec::new(),
            });
        }

        let book = current.as_mut().expect("current set above");
        if row.is_bid {
            book.bids.push((row.price, row.quantity));
        } else {
            book.asks.push((row.price, row.quantity));
        }
        levels += 1;
    }

    if let Some(book) = current.take() {
        write_book(sink, &book)?;
        snapshots += 1;
    }

    if snapshots == 0 {
        warn!("import produced no snapshots - check the input format");
    }
    Ok((snapshots, levels, bad_lines))
}

/// Sort the book best-first (bids desc, asks asc) and write it as one JSON line.
fn write_book<W: Write>(sink: &mut W, book: &RecordedBook) -> Result<()> {
    let mut book = book.clone();
    // Best-first: highest bid first, lowest ask first - the order the fill
    // simulator assumes when walking depth.
    book.bids.sort_by(|a, b| b.0.cmp(&a.0));
    book.asks.sort_by(|a, b| a.0.cmp(&b.0));
    let line = serde_json::to_string(&book)?;
    sink.write_all(line.as_bytes())?;
    sink.write_all(b"\n")?;
    Ok(())
}

/// Parse one `ts_ms,exchange,symbol,side,price,quantity` row. Returns `None`
/// for rows that don't match (counted as bad lines, never abort the import).
fn parse_row(line: &str) -> Option<Row> {
    let mut fields = line.split(',');
    let ts_ms = fields.next()?.trim().parse::<i64>().ok()?;
    let exchange = fields.next()?.trim().to_string();
    let symbol = fields.next()?.trim().to_string();
    let side = fields.next()?.trim().to_ascii_lowercase();
    let price = Decimal::from_str(fields.next()?.trim()).ok()?;
    let quantity = Decimal::from_str(fields.next()?.trim()).ok()?;

    let is_bid = match side.as_str() {
        "bid" | "buy" | "b" => true,
        "ask" | "sell" | "a" | "s" => false,
        _ => return None,
    };
    if exchange.is_empty() || symbol.is_empty() {
        return None;
    }
    Some(Row {
        ts_ms,
        exchange,
        symbol,
        is_bid,
        price,
        quantity,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Cursor;

    /// Long-CSV rows (with a header and a couple of bad rows) group into
    /// per-(ts,exchange,symbol) snapshots, best-first sorted, as JSONL.
    #[test]
    fn groups_rows_into_sorted_snapshots() {
        let csv = "\
ts_ms,exchange,symbol,side,price,quantity
1000,binance,BTC/USDT,bid,99,1
1000,binance,BTC/USDT,bid,100,2
1000,binance,BTC/USDT,ask,101,3
1000,binance,BTC/USDT,ask,102,1
garbage,row,here,bid,x,y
1000,kraken,BTC/USDT,bid,100,5
1000,kraken,BTC/USDT,ask,100,5
2000,binance,BTC/USDT,bid,105,1
";
        let mut out = Vec::new();
        let (snapshots, levels, bad) =
            convert(Cursor::new(csv.as_bytes()), &mut out).expect("convert");

        assert_eq!(snapshots, 3, "binance@1000, kraken@1000, binance@2000");
        assert_eq!(levels, 7);
        assert_eq!(bad, 1, "the garbage row is skipped, not fatal");

        let books: Vec<RecordedBook> = String::from_utf8(out)
            .unwrap()
            .lines()
            .map(|l| serde_json::from_str(l).unwrap())
            .collect();
        assert_eq!(books.len(), 3);

        let first = &books[0];
        assert_eq!(first.exchange, "binance");
        assert_eq!(first.ts_ms, 1000);
        // Bids best-first (desc): 100 then 99. Asks best-first (asc): 101 then 102.
        assert_eq!(first.bids[0].0, Decimal::from(100));
        assert_eq!(first.bids[1].0, Decimal::from(99));
        assert_eq!(first.asks[0].0, Decimal::from(101));
        assert_eq!(first.asks[1].0, Decimal::from(102));
    }

    /// A file with no header (first field already numeric) keeps every row.
    #[test]
    fn headerless_input_keeps_first_row() {
        let csv = "1000,binance,BTC/USDT,bid,100,2\n1000,binance,BTC/USDT,ask,101,3\n";
        let mut out = Vec::new();
        let (snapshots, levels, bad) =
            convert(Cursor::new(csv.as_bytes()), &mut out).expect("convert");
        assert_eq!(snapshots, 1);
        assert_eq!(levels, 2);
        assert_eq!(bad, 0);
    }
}
