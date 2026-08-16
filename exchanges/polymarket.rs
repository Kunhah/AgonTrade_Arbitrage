use crate::exchanges::http_client::build_low_latency_client;
use crate::exchanges::traits::*;
use async_trait::async_trait;
use reqwest::Client;
use rust_decimal::Decimal;
use serde_json::{Value, json};
use std::collections::HashMap;
use tokio::sync::broadcast;
use uuid::Uuid;

/// Polymarket (prediction-market CLOB on Polygon).
///
/// This adapter is **read-only** for now: it exposes the public CLOB order
/// book + Gamma market catalog so the prediction-arbitrage scanner
/// ([`crate::prediction`]) can detect "YES + NO < \$1" and neg-risk basket
/// mispricings. It does *not* place orders — order placement needs EIP-712
/// signing against the CLOB / CTF split-merge contracts, which is the phase-2
/// live path. Every trading method therefore returns "not implemented", and
/// [`ExchangeCapabilities::can_trade`] is false, so the dashboard lists it as a
/// data source rather than a trading target.
///
/// Reads need no auth (public endpoints):
///   * Gamma  `https://gamma-api.polymarket.com/markets` — market catalog,
///     `clobTokenIds` (index 0 = YES, 1 = NO), `negRisk` flag, liquidity.
///   * CLOB   `https://clob.polymarket.com/book`  — single-token order book.
///   * CLOB   `https://clob.polymarket.com/books` — batched (≤50 tokens/call).
pub struct PolymarketExchange {
    http: Client,
    gamma_base: String,
    clob_base: String,
}

/// One tradable outcome of a market — a single CLOB token. A binary market has
/// two (YES at index 0, NO at index 1). `token_id` is the CLOB `asset_id` used
/// to fetch the order book.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct PredictionOutcome {
    pub token_id: String,
    pub label: String,
}

/// A binary Polymarket market resolved from the Gamma catalog: two outcome
/// tokens (YES/NO) whose prices settle to exactly \$1 for the winning side.
///
/// Multi-candidate ("who wins?") events are modelled on Polymarket as a *group*
/// of binary markets that share a `neg_risk_market_id`; the prediction engine
/// re-assembles the basket from that group id.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct PredictionMarket {
    /// Stable per-market id (Polymarket `conditionId`).
    pub condition_id: String,
    pub question: String,
    /// True when this market trades on the neg-risk CTF contracts — its
    /// outcomes are linked to the other markets in the same neg-risk group.
    pub neg_risk: bool,
    /// Group key shared by every binary market in a neg-risk event
    /// (Polymarket `negRiskMarketID`). `None` for standalone binary markets.
    pub neg_risk_market_id: Option<String>,
    /// Gamma liquidity figure — used to rank the scan universe so we spend the
    /// (Cloudflare-throttled) book-fetch budget on markets that can actually
    /// absorb size.
    pub liquidity_usd: Decimal,
    /// [YES, NO] in that order (Gamma `clobTokenIds` index convention).
    pub outcomes: Vec<PredictionOutcome>,
}

impl PredictionMarket {
    /// The YES outcome (index 0), if present.
    pub fn yes(&self) -> Option<&PredictionOutcome> {
        self.outcomes.first()
    }

    /// The NO outcome (index 1), if present.
    pub fn no(&self) -> Option<&PredictionOutcome> {
        self.outcomes.get(1)
    }
}

impl PolymarketExchange {
    /// The CLOB base URL — used by the live executor to build order requests.
    pub fn clob_base(&self) -> &str {
        &self.clob_base
    }

    pub fn new() -> Self {
        Self {
            http: build_low_latency_client(),
            gamma_base: std::env::var("POLYMARKET_GAMMA_BASE")
                .unwrap_or_else(|_| "https://gamma-api.polymarket.com".to_string()),
            clob_base: std::env::var("POLYMARKET_CLOB_BASE")
                .unwrap_or_else(|_| "https://clob.polymarket.com".to_string()),
        }
    }

    /// Discover active, order-book-enabled binary markets from the Gamma
    /// catalog, ranked by liquidity (descending), capped at `limit`.
    ///
    /// `clobTokenIds` and `outcomes` arrive from Gamma as JSON-*encoded
    /// strings* (e.g. `"[\"123\",\"456\"]"`), so we parse them a second time.
    /// Markets missing a two-token pair or an order book are skipped rather
    /// than failing the whole page — one malformed row can't blind the scan.
    pub async fn discover_markets(&self, limit: usize) -> ExchangeResult<Vec<PredictionMarket>> {
        let url = format!(
            "{}/markets?active=true&closed=false&archived=false&limit={}&order=liquidityNum&ascending=false",
            self.gamma_base,
            limit.clamp(1, 500)
        );
        let resp = self.http.get(&url).send().await?;
        if !resp.status().is_success() {
            return Err(format!("gamma /markets returned {}", resp.status()).into());
        }
        let body: Value = resp.json().await?;
        // Gamma returns either a bare array or `{ "data": [...] }` depending on
        // endpoint version — accept both.
        let rows = body
            .as_array()
            .cloned()
            .or_else(|| body.get("data").and_then(|d| d.as_array()).cloned())
            .unwrap_or_default();

        let mut markets = Vec::new();
        for row in &rows {
            if let Some(market) = parse_gamma_market(row) {
                markets.push(market);
            }
        }
        Ok(markets)
    }

    /// Fetch order books for up to 50 token ids in one batched CLOB call.
    /// Returns a `token_id → OrderBookData` map (bids best-first / descending,
    /// asks best-first / ascending). Tokens the venue doesn't answer for are
    /// simply absent — the caller treats a missing token as "no book this tick".
    pub async fn fetch_books(
        &self,
        token_ids: &[String],
    ) -> ExchangeResult<HashMap<String, OrderBookData>> {
        let mut out = HashMap::new();
        // CLOB caps POST /books at 50 tokens per request.
        for chunk in token_ids.chunks(50) {
            let params: Vec<Value> = chunk.iter().map(|id| json!({ "token_id": id })).collect();
            let url = format!("{}/books", self.clob_base);
            let resp = self.http.post(&url).json(&params).send().await?;
            if !resp.status().is_success() {
                // Skip this chunk on throttling / transient errors; the next
                // scan tick retries. Failing hard would blind the whole scan.
                continue;
            }
            let body: Value = resp.json().await?;
            if let Some(books) = body.as_array() {
                for book in books {
                    if let Some((token_id, data)) = parse_clob_book(book) {
                        out.insert(token_id, data);
                    }
                }
            }
        }
        Ok(out)
    }
}

impl Default for PolymarketExchange {
    fn default() -> Self {
        Self::new()
    }
}

/// [`parse_gamma_market`] for other modules that page the same catalog with
/// different filters (see [`crate::exchanges::polymarket_data`]).
pub fn parse_gamma_market_public(row: &Value) -> Option<PredictionMarket> {
    parse_gamma_market(row)
}

/// [`decode_string_array`] for other Gamma readers — the JSON-encoded-string
/// array convention is catalog-wide, not specific to this module.
pub fn decode_string_array_public(node: Option<&Value>) -> Option<Vec<String>> {
    decode_string_array(node)
}

/// Parse one Gamma `/markets` entry into a [`PredictionMarket`]. Returns `None`
/// for markets we can't trade the arb on (no order book, not exactly two
/// outcome tokens, missing ids).
fn parse_gamma_market(row: &Value) -> Option<PredictionMarket> {
    // Order book must be enabled or the CLOB has no depth to arb against.
    if let Some(false) = row.get("enableOrderBook").and_then(Value::as_bool) {
        return None;
    }
    let condition_id = row.get("conditionId").and_then(Value::as_str)?.to_string();
    let question = row
        .get("question")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string();

    let token_ids = decode_string_array(row.get("clobTokenIds"))?;
    // Only classic binary markets (YES/NO) — multi-token markets aren't the
    // CLOB shape we model.
    if token_ids.len() != 2 {
        return None;
    }
    let labels = decode_string_array(row.get("outcomes")).unwrap_or_default();
    let outcomes = token_ids
        .into_iter()
        .enumerate()
        .map(|(i, token_id)| PredictionOutcome {
            token_id,
            label: labels
                .get(i)
                .cloned()
                .unwrap_or_else(|| if i == 0 { "Yes".into() } else { "No".into() }),
        })
        .collect();

    let neg_risk = row.get("negRisk").and_then(Value::as_bool).unwrap_or(false);
    // Gamma spells the grouping key a few ways across versions.
    let neg_risk_market_id = ["negRiskMarketID", "negRiskMarketId", "negRiskRequestID"]
        .iter()
        .find_map(|k| row.get(*k).and_then(Value::as_str))
        .map(|s| s.to_string());

    let liquidity_usd = row
        .get("liquidityNum")
        .and_then(Value::as_f64)
        .and_then(|f| Decimal::try_from(f).ok())
        .or_else(|| {
            row.get("liquidity")
                .and_then(Value::as_str)
                .and_then(|s| s.parse().ok())
        })
        .unwrap_or(Decimal::ZERO);

    Some(PredictionMarket {
        condition_id,
        question,
        neg_risk,
        neg_risk_market_id,
        liquidity_usd,
        outcomes,
    })
}

/// Decode a Gamma field that is a JSON-encoded string array
/// (e.g. `"[\"a\",\"b\"]"`). Also tolerates an already-decoded JSON array.
fn decode_string_array(node: Option<&Value>) -> Option<Vec<String>> {
    let node = node?;
    if let Some(arr) = node.as_array() {
        return Some(
            arr.iter()
                .filter_map(|v| v.as_str().map(str::to_string))
                .collect(),
        );
    }
    let raw = node.as_str()?;
    let parsed: Value = serde_json::from_str(raw).ok()?;
    Some(
        parsed
            .as_array()?
            .iter()
            .filter_map(|v| v.as_str().map(str::to_string))
            .collect(),
    )
}

/// Parse one CLOB order-book object (`{asset_id, bids, asks, ...}`) into a
/// `(token_id, OrderBookData)` pair. Polymarket book levels are `{price,size}`
/// *objects* (not the `[price,qty]` arrays CEX venues use), so we can't reuse
/// the shared `parse_level_pairs`. Bids are sorted descending, asks ascending,
/// so callers can read best-of-book off `first()`.
fn parse_clob_book(book: &Value) -> Option<(String, OrderBookData)> {
    let token_id = book
        .get("asset_id")
        .and_then(Value::as_str)
        .or_else(|| book.get("token_id").and_then(Value::as_str))?
        .to_string();

    let read_levels = |key: &str| -> Vec<(Decimal, Decimal)> {
        book.get(key)
            .and_then(Value::as_array)
            .map(|levels| {
                levels
                    .iter()
                    .filter_map(|lvl| {
                        let price = decimal_field(lvl, "price")?;
                        let size = decimal_field(lvl, "size")?;
                        (price > Decimal::ZERO && size > Decimal::ZERO).then_some((price, size))
                    })
                    .collect()
            })
            .unwrap_or_default()
    };

    let mut bids = read_levels("bids");
    let mut asks = read_levels("asks");
    // Polymarket doesn't guarantee ordering; normalize to best-first so the
    // engine can trust `first()`.
    bids.sort_by(|a, b| b.0.cmp(&a.0));
    asks.sort_by(|a, b| a.0.cmp(&b.0));

    Some((
        token_id,
        OrderBookData {
            symbol: book
                .get("market")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string(),
            bids,
            asks,
        },
    ))
}

fn decimal_field(node: &Value, key: &str) -> Option<Decimal> {
    let v = node.get(key)?;
    v.as_str()
        .and_then(|s| s.parse::<Decimal>().ok())
        .or_else(|| v.as_f64().and_then(|f| Decimal::try_from(f).ok()))
}

#[async_trait]
impl Exchange for PolymarketExchange {
    fn get_type(&self) -> ExchangeType {
        ExchangeType::Polymarket
    }

    async fn get_symbols(&self) -> ExchangeResult<Vec<String>> {
        // "Symbols" here are CLOB token ids; surface the current active
        // universe's YES/NO token ids so callers can address a book.
        let markets = self.discover_markets(200).await?;
        Ok(markets
            .into_iter()
            .flat_map(|m| m.outcomes.into_iter().map(|o| o.token_id))
            .collect())
    }

    async fn get_market_data(&self, symbol: &str) -> ExchangeResult<MarketData> {
        // `symbol` is a CLOB token id. Derive top-of-book from the order book.
        let books = self.fetch_books(&[symbol.to_string()]).await?;
        let book = books
            .get(symbol)
            .ok_or("polymarket: no order book for token")?;
        let bid_price = book.bids.first().map(|l| l.0).unwrap_or(Decimal::ZERO);
        let ask_price = book.asks.first().map(|l| l.0).unwrap_or(Decimal::ZERO);
        let mid = if bid_price > Decimal::ZERO && ask_price > Decimal::ZERO {
            (bid_price + ask_price) / Decimal::from(2u32)
        } else {
            bid_price.max(ask_price)
        };
        Ok(MarketData {
            symbol: symbol.to_string(),
            price: mid,
            bid_price,
            ask_price,
            volume: Decimal::ZERO,
            timestamp: chrono::Utc::now(),
        })
    }

    async fn get_order_book(&self, symbol: &str, _depth: u32) -> ExchangeResult<OrderBookData> {
        let books = self.fetch_books(&[symbol.to_string()]).await?;
        books
            .into_iter()
            .find(|(id, _)| id == symbol)
            .map(|(_, data)| data)
            .ok_or_else(|| "polymarket: no order book for token".into())
    }

    async fn place_order(&self, order: OrderRequest) -> ExchangeResult<OrderResponse> {
        // Live CLOB order via the operator-signed path. Hard-gated: requires the
        // full POLYMARKET_* credential set AND POLYMARKET_LIVE_ENABLED=true.
        // The prediction executor calls submit_clob_order directly (with the
        // market's neg_risk flag); this trait entry point assumes a binary
        // market and FOK semantics for manual / generic use.
        let cfg = crate::exchanges::polymarket_exec::PolymarketLiveConfig::from_env().ok_or(
            "Polymarket live creds not configured (need POLYMARKET_OPERATOR_KEY, \
             POLYMARKET_API_KEY/SECRET/PASSPHRASE, POLYMARKET_RPC_URL)",
        )?;
        if !cfg.live_enabled {
            return Err("Polymarket live execution disabled (POLYMARKET_LIVE_ENABLED)".into());
        }
        let side = match order.side {
            OrderSide::Buy => crate::exchanges::polymarket_sign::ClobSide::Buy,
            OrderSide::Sell => crate::exchanges::polymarket_sign::ClobSide::Sell,
        };
        let price = order
            .price
            .ok_or("Polymarket orders require a limit price (share price 0–1)")?;
        let fill = crate::exchanges::polymarket_exec::submit_clob_order(
            &self.clob_base,
            &cfg,
            &order.symbol,
            side,
            price,
            order.quantity,
            false,
            "FOK",
        )
        .await?;
        // FOK fill is now confirmed fail-closed from the venue status: report
        // Filled only on an explicit match, else New (never over-count fills).
        let (filled_quantity, status) = if fill.matched {
            (order.quantity, OrderStatus::Filled)
        } else {
            (Decimal::ZERO, OrderStatus::New)
        };
        Ok(OrderResponse {
            id: fill.order_id,
            symbol: order.symbol,
            side: order.side,
            quantity: order.quantity,
            filled_quantity,
            price,
            status,
            created_at: chrono::Utc::now(),
        })
    }

    async fn cancel_order(&self, _symbol: &str, _order_id: &str) -> ExchangeResult<()> {
        Err("Polymarket connector is read-only".into())
    }

    async fn get_order(&self, _symbol: &str, _order_id: &str) -> ExchangeResult<OrderResponse> {
        Err("Polymarket connector is read-only".into())
    }

    async fn get_balances(&self) -> ExchangeResult<Vec<AccountBalance>> {
        Err("Polymarket balances live in the user's on-chain wallet".into())
    }

    async fn get_positions(&self) -> ExchangeResult<Vec<Position>> {
        Ok(vec![])
    }

    async fn set_leverage(&self, _symbol: &str, _leverage: u32) -> ExchangeResult<()> {
        // Prediction markets have no leverage.
        Ok(())
    }

    async fn get_klines(
        &self,
        _symbol: &str,
        _interval: &str,
        _limit: Option<u32>,
    ) -> ExchangeResult<Vec<Kline>> {
        Err("Polymarket klines are not exposed by this connector".into())
    }

    async fn start_kline_websocket(
        &self,
        _symbol: &str,
        _timeframe: &str,
        _bot_id: Uuid,
        _signal_sender: broadcast::Sender<WebSocketSignal>,
    ) -> ExchangeResult<()> {
        Err("Polymarket websocket streaming is not implemented".into())
    }

    async fn stop_kline_websocket(&self, _bot_id: Uuid) -> ExchangeResult<()> {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn parses_gamma_binary_market() {
        let row = json!({
            "conditionId": "0xabc",
            "question": "Will it rain tomorrow?",
            "enableOrderBook": true,
            "negRisk": false,
            "clobTokenIds": "[\"111\", \"222\"]",
            "outcomes": "[\"Yes\", \"No\"]",
            "liquidityNum": 12345.6
        });
        let m = parse_gamma_market(&row).expect("market parses");
        assert_eq!(m.condition_id, "0xabc");
        assert_eq!(m.yes().unwrap().token_id, "111");
        assert_eq!(m.no().unwrap().token_id, "222");
        assert_eq!(m.yes().unwrap().label, "Yes");
        assert!(!m.neg_risk);
        assert_eq!(m.liquidity_usd, Decimal::try_from(12345.6).unwrap());
    }

    #[test]
    fn skips_market_without_order_book() {
        let row = json!({
            "conditionId": "0xabc",
            "enableOrderBook": false,
            "clobTokenIds": "[\"111\", \"222\"]"
        });
        assert!(parse_gamma_market(&row).is_none());
    }

    #[test]
    fn skips_non_binary_market() {
        let row = json!({
            "conditionId": "0xabc",
            "enableOrderBook": true,
            "clobTokenIds": "[\"1\",\"2\",\"3\"]"
        });
        assert!(parse_gamma_market(&row).is_none());
    }

    #[test]
    fn captures_neg_risk_group() {
        let row = json!({
            "conditionId": "0xcandidate-a",
            "enableOrderBook": true,
            "negRisk": true,
            "negRiskMarketID": "event-42",
            "clobTokenIds": "[\"1\",\"2\"]",
            "outcomes": "[\"Yes\",\"No\"]"
        });
        let m = parse_gamma_market(&row).expect("market parses");
        assert!(m.neg_risk);
        assert_eq!(m.neg_risk_market_id.as_deref(), Some("event-42"));
    }

    #[test]
    fn parses_clob_book_and_sorts_best_first() {
        let book = json!({
            "asset_id": "111",
            "market": "0xabc",
            // deliberately unsorted
            "bids": [{"price": "0.40", "size": "100"}, {"price": "0.45", "size": "50"}],
            "asks": [{"price": "0.55", "size": "80"}, {"price": "0.52", "size": "30"}]
        });
        let (token, data) = parse_clob_book(&book).expect("book parses");
        assert_eq!(token, "111");
        // best bid = highest price, best ask = lowest price
        assert_eq!(
            data.bids.first().unwrap().0,
            Decimal::try_from(0.45).unwrap()
        );
        assert_eq!(
            data.asks.first().unwrap().0,
            Decimal::try_from(0.52).unwrap()
        );
    }
}
