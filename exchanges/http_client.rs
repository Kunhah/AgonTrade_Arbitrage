use crate::venue_filters::{SymbolFilters, step_to_scale};
use reqwest::Client;
use rust_decimal::Decimal;
use serde_json::Value;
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
        f.get(key).and_then(Value::as_str).and_then(|s| s.parse().ok())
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
            Client::builder()
                .tcp_nodelay(true)
                .pool_max_idle_per_host(8)
                .pool_idle_timeout(Duration::from_secs(90))
                .connect_timeout(Duration::from_millis(500))
                .timeout(Duration::from_secs(2))
                .build()
                .expect("failed to build reqwest client")
        })
        .clone()
}
