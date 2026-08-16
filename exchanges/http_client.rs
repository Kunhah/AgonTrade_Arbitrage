use crate::exchanges::traits::MarketData;
use crate::venue_filters::{SymbolFilters, step_to_scale};
use reqwest::Client;
use rust_decimal::Decimal;
use serde_json::Value;
use std::collections::HashMap;
use std::sync::OnceLock;
use std::time::Duration;

type ExchangeResult<T> = Result<T, Box<dyn std::error::Error + Send + Sync>>;

/// Parse a Binance `symbols[]` entry (same shape on spot + USD-M futures)
/// into our normalized [`SymbolFilters`]. Both venues expose a `filters`
/// array whose `filterType` discriminates `PRICE_FILTER`, `LOT_SIZE`, and
/// either `NOTIONAL` (spot) or `MIN_NOTIONAL` (futures). Anything we
/// can't read is left as a soft `None` so the caller falls back to
/// family defaults rather than blocking the whole symbol.
pub fn parse_binance_filters(entry: &Value) -> ExchangeResult<SymbolFilters> {
    let filters = entry["filters"]
        .as_array()
        .ok_or("binance exchangeInfo entry missing `filters`")?;
    let find = |kind: &str| -> Option<&Value> {
        filters
            .iter()
            .find(|f| f["filterType"].as_str() == Some(kind))
    };
    let decimal_field = |f: &Value, key: &str| -> Option<Decimal> {
        f.get(key)
            .and_then(Value::as_str)
            .and_then(|s| s.parse().ok())
    };

    let price_scale = find("PRICE_FILTER")
        .and_then(|f| decimal_field(f, "tickSize"))
        .and_then(step_to_scale)
        .ok_or("binance exchangeInfo: missing/invalid PRICE_FILTER.tickSize")?;
    let lot = find("LOT_SIZE").ok_or("binance exchangeInfo: missing LOT_SIZE")?;
    let quantity_scale = decimal_field(lot, "stepSize")
        .and_then(step_to_scale)
        .ok_or("binance exchangeInfo: invalid LOT_SIZE.stepSize")?;
    let min_qty = decimal_field(lot, "minQty");
    // Spot calls it `NOTIONAL` with `minNotional`; futures calls it
    // `MIN_NOTIONAL` with `notional`. Try both, since the same parser
    // handles both venues.
    let min_notional = find("NOTIONAL")
        .and_then(|f| decimal_field(f, "minNotional"))
        .or_else(|| find("MIN_NOTIONAL").and_then(|f| decimal_field(f, "notional")));

    Ok(SymbolFilters {
        quantity_scale,
        price_scale,
        min_notional,
        min_qty,
    })
}

/// Serialize a `Decimal` for transmission to an exchange.
///
/// `Decimal::to_string()` preserves the value's source scale, so a price
/// computed as `(bid + ask) / 2` may emit "27500.0000000000" even though
/// "27500" is the equivalent — many venues reject the longer form with a
/// precision/lot-size error. `Decimal::normalize()` collapses the trailing
/// zeros without changing the numeric value, which is the cheapest fix
/// that doesn't require a per-symbol tick-size table.
///
/// This isn't a full venue-precision solution: if a value carries *more*
/// significant decimals than the venue's tick/lot allows (e.g. 1.123456789
/// where the venue caps at 8 dp), the venue will still reject. That case
/// needs a per-symbol precision lookup, which is intentionally out of scope
/// here — see the wider `ExchangeFactory` discussion.
pub fn fmt_decimal_wire(value: Decimal) -> String {
    value.normalize().to_string()
}

/// Parse a JSON array of order-book levels shaped like
/// `[["price","qty", ...], ...]` into `(price, qty)` decimal pairs. This is
/// the common wire shape across Binance (`depth`), Bybit (`orderbook`),
/// Kraken (`Depth`, which appends a timestamp), and OKX (`books`, which
/// appends order-count fields) — we only read the first two elements of
/// each inner array, so the extra trailing fields are ignored. Levels that
/// fail to parse (or carry a non-positive qty) are skipped rather than
/// failing the whole book, so one malformed row can't blind the simulator.
/// Both string-encoded numbers (CEX norm) and bare JSON numbers are
/// accepted.
pub fn parse_level_pairs(node: &Value) -> Vec<(Decimal, Decimal)> {
    let read = |v: &Value| -> Option<Decimal> {
        v.as_str()
            .and_then(|s| s.parse::<Decimal>().ok())
            .or_else(|| v.as_f64().and_then(|f| Decimal::try_from(f).ok()))
    };
    node.as_array()
        .map(|levels| {
            levels
                .iter()
                .filter_map(|level| {
                    let arr = level.as_array()?;
                    let price = read(arr.first()?)?;
                    let qty = read(arr.get(1)?)?;
                    if price > Decimal::ZERO && qty > Decimal::ZERO {
                        Some((price, qty))
                    } else {
                        None
                    }
                })
                .collect()
        })
        .unwrap_or_default()
}

/// Parse a Binance bookTicker *array* (the response to
/// `/api/v3/ticker/bookTicker` or `/fapi/v1/ticker/bookTicker` with no
/// `symbol` param) into a `symbol → MarketData` map. Each entry is shaped
/// `{"symbol":"BTCUSDT","bidPrice":"…","askPrice":"…","bidQty":"…","askQty":"…"}`;
/// bookTicker has no `price` field so we synthesize one from the bid/ask
/// midpoint, matching the per-symbol `get_market_data` path.
///
/// Entries with a missing/unparseable/non-positive bid or ask are skipped
/// (one bad row can't blind the whole batch). If `node` is *not* an array —
/// e.g. Binance returned an error envelope `{"code":-1003,"msg":"…"}` — this
/// returns an empty map, which the caller treats as a failed tick and backs
/// off.
pub fn parse_book_ticker_array(node: &Value) -> HashMap<String, MarketData> {
    let read = |entry: &Value, key: &str| -> Option<Decimal> {
        entry
            .get(key)
            .and_then(Value::as_str)
            .and_then(|s| s.parse::<Decimal>().ok())
    };
    let now = chrono::Utc::now();
    node.as_array()
        .map(|entries| {
            entries
                .iter()
                .filter_map(|entry| {
                    let symbol = entry.get("symbol").and_then(Value::as_str)?.to_string();
                    let bid_price = read(entry, "bidPrice")?;
                    let ask_price = read(entry, "askPrice")?;
                    if bid_price <= Decimal::ZERO || ask_price <= Decimal::ZERO {
                        return None;
                    }
                    Some((
                        symbol.clone(),
                        MarketData {
                            symbol,
                            price: (bid_price + ask_price) / Decimal::from(2u32),
                            bid_price,
                            ask_price,
                            volume: Decimal::ZERO,
                            timestamp: now,
                        },
                    ))
                })
                .collect()
        })
        .unwrap_or_default()
}

/// Process-wide shared HTTP client. Returning a clone (cheap — `Client`
/// holds an `Arc` internally) lets every exchange + every profile share a
/// single connection pool keyed by host. Previously each call built its
/// own `Client`, so N profiles × M exchanges each held up to 32 idle
/// sockets per host — enough to exhaust the container's FD table and
/// silently break login (web→bot auth couldn't connect).
pub fn build_low_latency_client() -> Client {
    static SHARED: OnceLock<Client> = OnceLock::new();
    SHARED
        .get_or_init(|| {
            // Timeouts are tuned for arbitrage: a stalled exchange should fail the
            // call quickly so the scheduler can move on instead of holding the cycle.
            // 500 ms / 2 s is comfortably above p99 for healthy CEX REST endpoints.
            //
            // Latency-reduction knobs (all shave round-trips off the hot path):
            //   * `tcp_nodelay` — no Nagle buffering; small order payloads ship
            //     immediately.
            //   * `tcp_keepalive` — keep idle sockets alive at the TCP layer so a
            //     warm connection survives quiet spells between ticks instead of
            //     being torn down and re-handshaked.
            //   * `pool_idle_timeout` > the latency monitor's sweep cadence, so
            //     the periodic probe keeps a hot TLS socket pooled to every host
            //     the trading path dials (probe and trade share this pool).
            Client::builder()
                .tcp_nodelay(true)
                .tcp_keepalive(Duration::from_secs(30))
                .pool_max_idle_per_host(12)
                .pool_idle_timeout(Duration::from_secs(90))
                .connect_timeout(Duration::from_millis(500))
                .timeout(Duration::from_secs(2))
                .build()
                .expect("failed to build reqwest client")
        })
        .clone()
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn book_ticker_array_parses_and_skips_bad_rows() {
        let payload = json!([
            {"symbol": "BTCUSDT", "bidPrice": "60000.0", "askPrice": "60001.0", "bidQty": "1", "askQty": "2"},
            // non-positive bid → skipped
            {"symbol": "BADUSDT", "bidPrice": "0", "askPrice": "10"},
            // unparseable ask → skipped
            {"symbol": "JUNKUSDT", "bidPrice": "1", "askPrice": "n/a"},
            // missing symbol → skipped
            {"bidPrice": "1", "askPrice": "2"},
        ]);
        let map = parse_book_ticker_array(&payload);
        assert_eq!(map.len(), 1);
        let btc = map.get("BTCUSDT").expect("BTCUSDT present");
        assert_eq!(btc.bid_price, "60000.0".parse::<Decimal>().unwrap());
        assert_eq!(btc.ask_price, "60001.0".parse::<Decimal>().unwrap());
        // price synthesized from the midpoint
        assert_eq!(btc.price, "60000.5".parse::<Decimal>().unwrap());
    }

    #[test]
    fn book_ticker_error_envelope_yields_empty_map() {
        // Binance returns a JSON *object* (not an array) on an error such as
        // -1003 "too many requests" — the caller treats empty as a failed tick.
        let envelope = json!({"code": -1003, "msg": "Way too many requests"});
        assert!(parse_book_ticker_array(&envelope).is_empty());
    }
}
