use crate::exchanges::traits::MarketData;
use crate::venue_filters::{SymbolFilters, step_to_scale};
use reqwest::{Client, ClientBuilder};
use rust_decimal::Decimal;
use serde_json::Value;
use std::collections::HashMap;
use std::net::{IpAddr, Ipv4Addr};
use std::sync::OnceLock;
use std::time::Duration;

type ExchangeResult<T> = Result<T, Box<dyn std::error::Error + Send + Sync>>;

/// Parse Binance's array-form `bookTicker` response (the no-symbol variant of
/// `/api/v3/ticker/bookTicker` on spot and `/fapi/v1/ticker/bookTicker` on
/// USD-M futures) into a map keyed by the venue-native symbol. Both surfaces
/// return the same shape: `[{ "symbol", "bidPrice", "bidQty", "askPrice",
/// "askQty", ... }, ...]`.
///
/// One batched request replaces one REST call per symbol - the whole reason
/// this exists, since per-symbol polling of a wide universe is what trips
/// Binance's request-weight IP ban (`-1003`). Entries with a missing or
/// non-positive bid/ask are skipped rather than failing the whole batch, so a
/// single thin/halted symbol can't blank the others. An error envelope (a JSON
/// object, not an array) yields an empty map, which the caller treats as a
/// failed tick.
pub fn parse_book_ticker_array(response: &Value) -> HashMap<String, MarketData> {
    let mut out = HashMap::new();
    let Some(entries) = response.as_array() else {
        return out;
    };
    let timestamp = chrono::Utc::now();
    for entry in entries {
        let Some(symbol) = entry.get("symbol").and_then(Value::as_str) else {
            continue;
        };
        let parse = |key: &str| -> Option<Decimal> {
            entry
                .get(key)
                .and_then(Value::as_str)
                .and_then(|s| s.parse().ok())
        };
        let (Some(bid_price), Some(ask_price)) = (parse("bidPrice"), parse("askPrice")) else {
            continue;
        };
        if bid_price <= Decimal::ZERO || ask_price <= Decimal::ZERO {
            continue;
        }
        out.insert(
            symbol.to_string(),
            MarketData {
                symbol: symbol.to_string(),
                price: (bid_price + ask_price) / Decimal::from(2u32),
                bid_price,
                ask_price,
                volume: Decimal::ZERO,
                timestamp,
            },
        );
    }
    out
}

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
/// "27500" is the equivalent - many venues reject the longer form with a
/// precision/lot-size error. `Decimal::normalize()` collapses the trailing
/// zeros without changing the numeric value, which is the cheapest fix
/// that doesn't require a per-symbol tick-size table.
///
/// This isn't a full venue-precision solution: if a value carries *more*
/// significant decimals than the venue's tick/lot allows (e.g. 1.123456789
/// where the venue caps at 8 dp), the venue will still reject. That case
/// needs a per-symbol precision lookup, which is intentionally out of scope
/// here - see the wider `ExchangeFactory` discussion.
pub fn fmt_decimal_wire(value: Decimal) -> String {
    value.normalize().to_string()
}

/// Turn a response into JSON, or into an error that says what actually came
/// back.
///
/// `response.json()` never looks at the status line, so an HTTP error *page* -
/// a WAF block, a rate-limit notice, a maintenance splash - fails as
/// "error decoding response body", which is indistinguishable from a schema
/// change or a truncated read. The status code and the first line of the body
/// name the real cause immediately.
pub async fn json_or_status(response: reqwest::Response) -> ExchangeResult<Value> {
    let status = response.status();
    let host = response.url().host_str().unwrap_or("venue").to_string();
    let body = response.text().await?;
    match serde_json::from_str::<Value>(&body) {
        Ok(value) if status.is_success() => Ok(value),
        // Valid JSON, but the venue is telling us no - pass its own words on.
        Ok(value) => Err(format!("{host} returned HTTP {}: {value}", status.as_u16()).into()),
        Err(_) => {
            let snippet: String = body
                .chars()
                .map(|c| if c.is_control() { ' ' } else { c })
                .collect::<String>()
                .split_whitespace()
                .collect::<Vec<_>>()
                .join(" ")
                .chars()
                .take(160)
                .collect();
            Err(format!(
                "{host} returned HTTP {} with a non-JSON body (an error page, not data): {snippet}",
                status.as_u16()
            )
            .into())
        }
    }
}

/// Read a decimal that a venue may send either as a JSON string (`"77015.64"`)
/// or a bare number (`77015.64`, `6.5E-5` - HTX and BingX do both, sometimes in
/// one payload). Numbers go through their textual form, so a price printed as
/// `0.1` stays exactly `0.1` instead of the nearest binary float. `None` for
/// anything else, including an unparseable string.
pub fn json_decimal(value: &Value) -> Option<Decimal> {
    let text = match value {
        Value::String(raw) => raw.trim().to_string(),
        Value::Number(number) => number.to_string(),
        _ => return None,
    };
    text.parse::<Decimal>()
        .or_else(|_| Decimal::from_scientific(&text))
        .ok()
}

/// [`json_decimal`] of `value[key]`, or zero when absent/unparseable. For
/// fields where "missing" and "zero" mean the same thing (balances, fills);
/// use `json_decimal` directly where the distinction matters.
pub fn decimal_field(value: &Value, key: &str) -> Decimal {
    value
        .get(key)
        .and_then(json_decimal)
        .unwrap_or(Decimal::ZERO)
}

/// Parse a JSON array of order-book levels shaped like
/// `[["price","qty", ...], ...]` into `(price, qty)` decimal pairs. This is
/// the common wire shape across Binance (`depth`), Bybit (`orderbook`),
/// Kraken (`Depth`, which appends a timestamp), and OKX (`books`, which
/// appends order-count fields) - we only read the first two elements of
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

/// Global switch for the outbound address family. See [`apply_egress_policy`].
pub const IPV4_ONLY_ENV: &str = "ARB_IPV4_ONLY";

fn parse_bool_env(key: &str) -> Option<bool> {
    let value = std::env::var(key).ok()?;
    Some(!matches!(
        value.trim().to_ascii_lowercase().as_str(),
        "0" | "false" | "no" | "off"
    ))
}

/// Whether outbound HTTP should be pinned to IPv4.
///
/// A host that advertises IPv6 without a working IPv6 route stalls every
/// request in the *connect* phase and then fails it - uniformly, across every
/// unrelated venue, however near or far. On the latency dashboard that reads as
/// "every exchange is slow and half of them are down", which is
/// indistinguishable from a market-wide outage until you notice the penalty is
/// identical for a Tokyo CEX and a nearby RPC. Distance-independent latency is
/// the tell: real network distance is never uniform.
///
/// Binding the local address to the IPv4 wildcard forces the A record. Every
/// venue we trade publishes one, so nothing is given up.
///
/// `override_key` lets a component keep a pre-existing switch of its own (the
/// stablecoin screener shipped one before this was global); when that variable
/// is unset, the global [`IPV4_ONLY_ENV`] decides. On by default - turn it off
/// only on a deployment that is genuinely IPv6-only.
pub fn ipv4_only(override_key: Option<&str>) -> bool {
    override_key
        .and_then(parse_bool_env)
        .or_else(|| parse_bool_env(IPV4_ONLY_ENV))
        .unwrap_or(true)
}

/// Apply the egress address-family policy to a client builder. Every outbound
/// HTTP client in the process should be built through this, so a new client
/// cannot silently reintroduce the dead-IPv6-route stall.
pub fn apply_egress_policy(builder: ClientBuilder, override_key: Option<&str>) -> ClientBuilder {
    if ipv4_only(override_key) {
        builder.local_address(IpAddr::V4(Ipv4Addr::UNSPECIFIED))
    } else {
        builder
    }
}

/// HTTP client for on-chain JSON-RPC reads.
///
/// Separate from [`build_low_latency_client`] because the two workloads are not
/// alike. A CEX REST quote is a cache lookup that a healthy venue answers in
/// tens of milliseconds, so a 2 s ceiling only ever cuts off a stall. An
/// `eth_call` is *executed* by the node - a Uniswap V3 quoter walks tick
/// bitmaps, and a busy free endpoint queues it behind everyone else's - so the
/// same ceiling turns ordinary public-RPC jitter into "the pool did not return
/// a quote", which reads to an operator as a broken address rather than a slow
/// node.
///
/// It stays well under the failover budget in
/// [`crate::exchanges::onchain`], so a stalled endpoint is abandoned in time to
/// try the next one rather than consuming the whole budget alone.
/// Connect budget for on-chain JSON-RPC. Named so the failover policy can
/// assert against the real value rather than a copy of it that can drift.
pub const ONCHAIN_CONNECT_TIMEOUT: Duration = Duration::from_secs(2);
/// Request budget for on-chain JSON-RPC on the trading path. This, not the
/// connect budget, is what bounds how stale a quote may be.
pub const ONCHAIN_REQUEST_TIMEOUT: Duration = Duration::from_secs(3);

pub fn build_onchain_rpc_client() -> Client {
    static SHARED: OnceLock<Client> = OnceLock::new();
    SHARED
        .get_or_init(|| {
            apply_egress_policy(
                Client::builder()
                    .tcp_nodelay(true)
                    .pool_max_idle_per_host(8)
                    .pool_idle_timeout(Duration::from_secs(90))
                    // Connect is not the same budget as request, and sizing it
                    // like one is a mistake worth naming: this covers DNS, the
                    // TCP handshake *and* the TLS handshake, and it is paid
                    // only when a pooled socket is not already warm. At 1 s a
                    // deployment one ocean away from a Cloudflare-fronted
                    // public RPC fails every *cold* connection - uniformly,
                    // on every endpoint and every chain, because they are all
                    // roughly equidistant - and a venue that cannot open a
                    // socket reports itself unquotable. Widening it costs the
                    // hot path nothing in steady state (the pool keeps
                    // connections for 90 s) while making a cold start
                    // survivable. What actually bounds a stale quote is the
                    // request timeout below, which is deliberately unchanged.
                    .connect_timeout(ONCHAIN_CONNECT_TIMEOUT)
                    .timeout(ONCHAIN_REQUEST_TIMEOUT),
                None,
            )
            .build()
            .expect("failed to build reqwest client")
        })
        .clone()
}

/// HTTP client for lookups an operator is *waiting on*, rather than ones the
/// trading loop depends on.
///
/// Verification and trading want opposite things from a timeout. A quote for
/// the trading loop is worthless once it is stale, so failing fast is correct
/// there. A venue check is a one-off action the operator explicitly asked for:
/// being right matters enormously and being quick barely matters at all, so the
/// same budgets turn ordinary public-RPC slowness into "this venue does not
/// work" - a false negative on a question the operator asked precisely because
/// they wanted a trustworthy answer.
///
/// The request budget in particular has to cover a *heavy* `eth_call`: a
/// Uniswap V3 quoter walks tick bitmaps and a depth ladder asks for that
/// fourteen times over, and a busy free endpoint queues each one behind
/// everyone else's.
pub fn build_patient_client() -> Client {
    static SHARED: OnceLock<Client> = OnceLock::new();
    SHARED
        .get_or_init(|| {
            apply_egress_policy(
                Client::builder()
                    .tcp_nodelay(true)
                    .pool_max_idle_per_host(8)
                    .pool_idle_timeout(Duration::from_secs(90))
                    .connect_timeout(Duration::from_secs(5))
                    .timeout(Duration::from_secs(15)),
                None,
            )
            .build()
            .expect("failed to build reqwest client")
        })
        .clone()
}

/// Process-wide shared HTTP client. Returning a clone (cheap - `Client`
/// holds an `Arc` internally) lets every exchange + every profile share a
/// single connection pool keyed by host. Previously each call built its
/// own `Client`, so N profiles x M exchanges each held up to 32 idle
/// sockets per host - enough to exhaust the container's FD table and
/// silently break login (web->bot auth couldn't connect).
pub fn build_low_latency_client() -> Client {
    static SHARED: OnceLock<Client> = OnceLock::new();
    SHARED
        .get_or_init(|| {
            // Timeouts are tuned for arbitrage: a stalled exchange should fail the
            // call quickly so the scheduler can move on instead of holding the cycle.
            // 500 ms / 2 s is comfortably above p99 for healthy CEX REST endpoints.
            //
            // That 500 ms connect budget is also why the egress policy matters
            // most here: a dead IPv6 route burns it before the A record is ever
            // tried, so every *new* connection to a venue fails outright and only
            // already-pooled sockets keep working.
            apply_egress_policy(
                Client::builder()
                    .tcp_nodelay(true)
                    .pool_max_idle_per_host(8)
                    .pool_idle_timeout(Duration::from_secs(90))
                    .connect_timeout(Duration::from_millis(500))
                    .timeout(Duration::from_secs(2)),
                None,
            )
            .build()
            .expect("failed to build reqwest client")
        })
        .clone()
}
