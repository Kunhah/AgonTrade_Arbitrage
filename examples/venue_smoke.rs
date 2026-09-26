//! Live smoke test of every venue adapter's public (keyless) surface.
//!
//! Builds each venue through `ExchangeFactory` exactly as a profile would, then
//! exercises symbols, filters, ticker, depth, klines and the combined quote
//! stream against the real venue, and sanity-checks what comes back (bid < ask,
//! books not crossed, candles chronological, the stream routing to the symbols
//! it was asked for). No orders, no credentials.
//!
//! ```text
//! cargo run --release --example venue_smoke            # the long-tail venues
//! cargo run --release --example venue_smoke -- Gate XT # just these
//! ```

use epochalquant_arbitrage::exchanges::factory::{ExchangeConfig, ExchangeFactory};
use epochalquant_arbitrage::exchanges::traits::{ExchangeType, QuoteSignal};
use epochalquant_arbitrage::user_profiles::parse_exchange_type;
use futures_util::future::join_all;
use std::collections::HashMap;
use std::time::Duration;
use tokio::sync::broadcast;

const DEFAULT_VENUES: &[&str] = &[
    "Gate", "Bitget", "HTX", "Bitfinex", "Bitstamp", "Gemini", "CryptoCom", "BingX", "BitMart",
    "Poloniex", "XT", "WhiteBIT", "BloFin",
];
const STREAM_FOR: Duration = Duration::from_secs(10);

async fn smoke(venue: ExchangeType) -> (String, Vec<String>) {
    let name = format!("{venue:?}");
    let mut problems = Vec::new();
    let mut notes = Vec::new();
    let exchange = match ExchangeFactory::create_exchange(ExchangeConfig {
        exchange_type: venue.clone(),
        api_key: String::new(),
        secret_key: String::new(),
        passphrase: Some("public".to_string()),
        is_testnet: false,
        onchain: None,
        gmx_chain_id: None,
    }) {
        Ok(exchange) => exchange,
        Err(error) => return (name, vec![format!("FAIL construct: {error}")]),
    };
    let btc = ExchangeFactory::canonical_exchange_symbol(&venue, "BTC/USDT");
    let eth = ExchangeFactory::canonical_exchange_symbol(&venue, "ETH/USDT");

    match exchange.get_symbols().await {
        Ok(symbols) if symbols.contains(&btc) => notes.push(format!("{} symbols", symbols.len())),
        Ok(symbols) => problems.push(format!("symbols ({}) lack {btc}", symbols.len())),
        Err(error) => problems.push(format!("symbols: {error}")),
    }
    match exchange.get_symbol_filters(&btc).await {
        Ok(f) => notes.push(format!(
            "filters qty_scale={} px_scale={} min_qty={:?} min_notional={:?}",
            f.quantity_scale, f.price_scale, f.min_qty, f.min_notional
        )),
        Err(error) => problems.push(format!("filters: {error}")),
    }
    match exchange.get_market_data(&btc).await {
        Ok(m) if m.bid_price > rust_decimal::Decimal::ZERO && m.bid_price < m.ask_price => {
            notes.push(format!("ticker {} / {} last {}", m.bid_price, m.ask_price, m.price))
        }
        Ok(m) => problems.push(format!("ticker implausible: bid {} ask {}", m.bid_price, m.ask_price)),
        Err(error) => problems.push(format!("ticker: {error}")),
    }
    match exchange.get_order_book(&btc, 5).await {
        Ok(book) => match (book.bids.first(), book.asks.first()) {
            (Some(bid), Some(ask)) if bid.0 < ask.0 => {
                let sorted = book.bids.windows(2).all(|w| w[0].0 > w[1].0)
                    && book.asks.windows(2).all(|w| w[0].0 < w[1].0);
                if !sorted {
                    problems.push("book levels not best-first".to_string());
                }
                notes.push(format!("book {}x{} levels", book.bids.len(), book.asks.len()));
            }
            _ => problems.push("book empty or crossed".to_string()),
        },
        Err(error) => problems.push(format!("book: {error}")),
    }
    match exchange.get_klines(&btc, "1m", Some(5)).await {
        Ok(k) if !k.is_empty() && k.windows(2).all(|w| w[0].open_time < w[1].open_time) => {
            let last = k.last().unwrap();
            if !(last.low <= last.open && last.open <= last.high && last.low <= last.close && last.close <= last.high) {
                problems.push(format!("kline OHLC out of order: {last:?}"));
            }
            notes.push(format!("{} klines", k.len()));
        }
        Ok(k) => problems.push(format!("klines empty or unsorted ({})", k.len())),
        Err(error) => problems.push(format!("klines: {error}")),
    }

    let (tx, mut rx) = broadcast::channel::<QuoteSignal>(4096);
    // Mirror the engine: a venue without a combined stream gets one socket per
    // symbol.
    let started = match exchange
        .start_quote_websocket_batch(&[btc.clone(), eth.clone()], tx.clone())
        .await
    {
        Ok(false) => {
            let mut per_symbol = Ok(true);
            for symbol in [&btc, &eth] {
                if let Err(error) = exchange.start_quote_websocket(symbol, tx.clone()).await {
                    per_symbol = Err(error);
                }
            }
            per_symbol
        }
        other => other,
    };
    match started {
        Ok(true) => {
            let mut per_symbol: HashMap<String, usize> = HashMap::new();
            let deadline = tokio::time::Instant::now() + STREAM_FOR;
            while let Ok(Ok(quote)) = tokio::time::timeout_at(deadline, rx.recv()).await {
                if quote.bid_price >= quote.ask_price {
                    problems.push(format!("stream crossed quote {} >= {}", quote.bid_price, quote.ask_price));
                    break;
                }
                *per_symbol.entry(quote.symbol).or_default() += 1;
            }
            for symbol in [&btc, &eth] {
                if !per_symbol.contains_key(symbol) {
                    problems.push(format!("stream sent nothing for {symbol} (got {per_symbol:?})"));
                }
            }
            notes.push(format!("stream {per_symbol:?}"));
        }
        Ok(false) => problems.push("stream: batch unsupported".to_string()),
        Err(error) => problems.push(format!("stream: {error}")),
    }

    let mut lines: Vec<String> = problems.iter().map(|p| format!("FAIL {p}")).collect();
    lines.extend(notes.into_iter().map(|n| format!("ok   {n}")));
    (name, lines)
}

#[tokio::main]
async fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let names: Vec<String> = if args.is_empty() {
        DEFAULT_VENUES.iter().map(|s| s.to_string()).collect()
    } else {
        args
    };
    let venues: Vec<ExchangeType> = names
        .iter()
        .map(|n| parse_exchange_type(n).unwrap_or_else(|e| panic!("{e}")))
        .collect();
    let mut failed = 0;
    for (name, lines) in join_all(venues.into_iter().map(smoke)).await {
        let bad = lines.iter().any(|l| l.starts_with("FAIL"));
        failed += bad as usize;
        println!("== {name} {}", if bad { "FAILED" } else { "ok" });
        for line in lines {
            println!("   {line}");
        }
    }
    println!("\n{failed} venue(s) with failures");
    std::process::exit(if failed > 0 { 1 } else { 0 });
}
