//! Polymarket Data API + Gamma catalog reads beyond the order book.
//!
//! [`crate::exchanges::polymarket`] covers the two endpoints the arb scanner
//! needs (market catalog + books). This module covers the rest of the public
//! read surface that the *strategy* layers need:
//!
//!   * **Data API** (`data-api.polymarket.com`) - a wallet's positions and
//!     realized PnL, the trader leaderboard, the global trade feed, market
//!     holders. This is what makes trader-quality scoring
//!     ([`crate::smart_money`]) possible: you cannot judge a leaderboard
//!     entry without pulling its position history.
//!   * **Gamma extras** - events, trending markets, and the short-duration
//!     UP/DOWN crypto markets that [`crate::dip_arb`] trades.
//!
//! Everything here is unauthenticated and read-only. Endpoints that a rate
//! limiter might reject return an error rather than an empty list, so a caller
//! can tell "no data" from "we got throttled" - silently treating a 429 as an
//! empty leaderboard would make every trader look unqualified.

use rust_decimal::Decimal;
use serde_json::Value;

use crate::exchanges::http_client::build_low_latency_client;
use crate::exchanges::traits::ExchangeResult;

/// One open (or historical) position held by a wallet, as the Data API
/// reports it. Field names mirror the API's camelCase payload.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct DataPosition {
    pub condition_id: String,
    /// CLOB token id of the outcome held.
    pub asset: String,
    pub outcome: String,
    pub size: Decimal,
    pub avg_price: Decimal,
    pub current_price: Decimal,
    /// Realized+unrealized cash PnL in USD. The sign of this field is what
    /// win-rate and profit-factor scoring is computed from.
    pub cash_pnl: Decimal,
    pub initial_value: Decimal,
    pub current_value: Decimal,
    pub redeemable: bool,
    pub title: String,
    pub slug: String,
}

/// One trader-leaderboard row.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct LeaderboardEntry {
    pub address: String,
    pub name: Option<String>,
    pub rank: u32,
    pub pnl: Decimal,
    pub volume: Decimal,
    pub trade_count: u32,
}

/// One trade off the public global feed.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct DataTrade {
    pub trader: String,
    pub condition_id: String,
    pub asset: String,
    pub outcome: String,
    /// "BUY" or "SELL", upper-cased.
    pub side: String,
    pub size: Decimal,
    pub price: Decimal,
    pub timestamp_ms: i64,
    pub transaction_hash: Option<String>,
    pub slug: Option<String>,
}

/// Leaderboard window.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LeaderboardPeriod {
    Day,
    Week,
    Month,
    All,
}

impl LeaderboardPeriod {
    pub fn as_str(self) -> &'static str {
        match self {
            LeaderboardPeriod::Day => "DAY",
            LeaderboardPeriod::Week => "WEEK",
            LeaderboardPeriod::Month => "MONTH",
            LeaderboardPeriod::All => "ALL",
        }
    }

    /// Parse a config string; unknown values fall back to `Week` (the window
    /// the reference bot ranks on) rather than erroring a whole scan cycle.
    pub fn parse(value: &str) -> Self {
        match value.trim().to_ascii_uppercase().as_str() {
            "DAY" => LeaderboardPeriod::Day,
            "MONTH" => LeaderboardPeriod::Month,
            "ALL" => LeaderboardPeriod::All,
            _ => LeaderboardPeriod::Week,
        }
    }
}

/// Read-only client for the Data API and the Gamma catalog extras.
pub struct PolymarketDataApi {
    http: reqwest::Client,
    data_base: String,
    gamma_base: String,
}

impl Default for PolymarketDataApi {
    fn default() -> Self {
        Self::new()
    }
}

impl PolymarketDataApi {
    pub fn new() -> Self {
        Self {
            http: build_low_latency_client(),
            data_base: std::env::var("POLYMARKET_DATA_BASE")
                .unwrap_or_else(|_| "https://data-api.polymarket.com".to_string()),
            gamma_base: std::env::var("POLYMARKET_GAMMA_BASE")
                .unwrap_or_else(|_| "https://gamma-api.polymarket.com".to_string()),
        }
    }

    /// Every position a wallet holds, newest first. `limit` is clamped to the
    /// API's 500-row page.
    pub async fn positions(
        &self,
        address: &str,
        limit: usize,
    ) -> ExchangeResult<Vec<DataPosition>> {
        let url = format!(
            "{}/positions?user={}&limit={}&sortBy=CURRENT&sortDirection=DESC",
            self.data_base,
            address,
            limit.clamp(1, 500)
        );
        let rows = self.get_array(&url).await?;
        Ok(rows.iter().filter_map(parse_position).collect())
    }

    /// The trader leaderboard for a window, ordered by PnL (or volume).
    pub async fn leaderboard(
        &self,
        period: LeaderboardPeriod,
        limit: usize,
        by_volume: bool,
    ) -> ExchangeResult<Vec<LeaderboardEntry>> {
        let url = format!(
            "{}/v1/leaderboard?timePeriod={}&orderBy={}&category=OVERALL&limit={}&offset=0",
            self.data_base,
            period.as_str(),
            if by_volume { "VOL" } else { "PNL" },
            limit.clamp(1, 500)
        );
        let rows = self.get_array(&url).await?;
        Ok(rows
            .iter()
            .enumerate()
            .filter_map(|(i, row)| parse_leaderboard_entry(row, i))
            .collect())
    }

    /// Recent trades across all markets (the public "activity" feed), newest
    /// first. Used as the polling fallback when the websocket feed is down.
    pub async fn recent_trades(&self, limit: usize) -> ExchangeResult<Vec<DataTrade>> {
        let url = format!(
            "{}/trades?limit={}&takerOnly=true",
            self.data_base,
            limit.clamp(1, 500)
        );
        let rows = self.get_array(&url).await?;
        Ok(rows.iter().filter_map(parse_trade).collect())
    }

    /// Recent trades by one wallet.
    pub async fn trades_by_user(
        &self,
        address: &str,
        limit: usize,
    ) -> ExchangeResult<Vec<DataTrade>> {
        let url = format!(
            "{}/trades?user={}&limit={}",
            self.data_base,
            address,
            limit.clamp(1, 500)
        );
        let rows = self.get_array(&url).await?;
        Ok(rows.iter().filter_map(parse_trade).collect())
    }

    /// Total portfolio value of a wallet, in USD.
    pub async fn account_value(&self, address: &str) -> ExchangeResult<Decimal> {
        let url = format!("{}/value?user={}", self.data_base, address);
        let body: Value = self.get_json(&url).await?;
        // The endpoint answers either `{value: n}` or `[{value: n}]`.
        let node = body
            .as_array()
            .and_then(|rows| rows.first().cloned())
            .unwrap_or(body);
        Ok(decimal_field(&node, "value").unwrap_or(Decimal::ZERO))
    }

    /// Trending markets from Gamma, ranked by 24h volume.
    pub async fn trending_markets(
        &self,
        limit: usize,
    ) -> ExchangeResult<Vec<crate::exchanges::polymarket::PredictionMarket>> {
        let url = format!(
            "{}/markets?active=true&closed=false&archived=false&limit={}&order=volume24hr&ascending=false",
            self.gamma_base,
            limit.clamp(1, 200)
        );
        let rows = self.get_array(&url).await?;
        Ok(rows
            .iter()
            .filter_map(crate::exchanges::polymarket::parse_gamma_market_public)
            .collect())
    }

    /// Short-duration crypto UP/DOWN markets (`btc-updown-15m-...`) - the
    /// universe [`crate::dip_arb`] trades. Gamma has no "series" filter that
    /// covers these cleanly, so we pull the freshest active markets and match
    /// on the slug convention.
    pub async fn updown_markets(&self, limit: usize) -> ExchangeResult<Vec<UpDownMarket>> {
        let url = format!(
            "{}/markets?active=true&closed=false&archived=false&limit={}&order=startDate&ascending=false",
            self.gamma_base,
            limit.clamp(1, 500)
        );
        let rows = self.get_array(&url).await?;
        Ok(rows.iter().filter_map(parse_updown_market).collect())
    }

    async fn get_array(&self, url: &str) -> ExchangeResult<Vec<Value>> {
        let body: Value = self.get_json(url).await?;
        Ok(body
            .as_array()
            .cloned()
            .or_else(|| body.get("data").and_then(Value::as_array).cloned())
            .unwrap_or_default())
    }

    async fn get_json(&self, url: &str) -> ExchangeResult<Value> {
        let resp = self.http.get(url).send().await?;
        let status = resp.status();
        if !status.is_success() {
            // Surface the status: a throttled read must not be mistaken for
            // "this wallet has no positions".
            return Err(format!("polymarket data api {status} for {url}").into());
        }
        Ok(resp.json().await?)
    }
}

/// A 5- or 15-minute crypto UP/DOWN market: two outcome tokens whose winner is
/// decided by whether the underlying closes above the round's opening
/// ("price to beat") Chainlink print.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct UpDownMarket {
    pub name: String,
    pub slug: String,
    pub condition_id: String,
    pub up_token_id: String,
    pub down_token_id: String,
    pub underlying: Underlying,
    pub duration_minutes: u32,
    /// Unix ms of the round close, parsed from Gamma's `endDate`.
    pub end_time_ms: i64,
    pub neg_risk: bool,
}

/// Underlying asset of an UP/DOWN market.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "UPPERCASE")]
pub enum Underlying {
    Btc,
    Eth,
    Sol,
    Xrp,
}

impl Underlying {
    pub fn as_str(self) -> &'static str {
        match self {
            Underlying::Btc => "BTC",
            Underlying::Eth => "ETH",
            Underlying::Sol => "SOL",
            Underlying::Xrp => "XRP",
        }
    }

    /// The websocket `crypto_prices_chainlink` symbol for this underlying -
    /// the same feed the market resolves against.
    pub fn chainlink_symbol(self) -> &'static str {
        match self {
            Underlying::Btc => "BTC/USD",
            Underlying::Eth => "ETH/USD",
            Underlying::Sol => "SOL/USD",
            Underlying::Xrp => "XRP/USD",
        }
    }

    /// Binance spot symbol, for the fallback price feed.
    pub fn binance_symbol(self) -> &'static str {
        match self {
            Underlying::Btc => "BTCUSDT",
            Underlying::Eth => "ETHUSDT",
            Underlying::Sol => "SOLUSDT",
            Underlying::Xrp => "XRPUSDT",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        match value.trim().to_ascii_uppercase().as_str() {
            "BTC" | "BITCOIN" => Some(Underlying::Btc),
            "ETH" | "ETHEREUM" => Some(Underlying::Eth),
            "SOL" | "SOLANA" => Some(Underlying::Sol),
            "XRP" | "RIPPLE" => Some(Underlying::Xrp),
            _ => None,
        }
    }
}

/// Pull the underlying out of an UP/DOWN slug (`eth-updown-15m-1767165300`).
pub fn underlying_from_slug(slug: &str) -> Option<Underlying> {
    let lower = slug.to_ascii_lowercase();
    for (prefix, underlying) in [
        ("btc", Underlying::Btc),
        ("eth", Underlying::Eth),
        ("sol", Underlying::Sol),
        ("xrp", Underlying::Xrp),
    ] {
        if lower.starts_with(prefix) {
            return Some(underlying);
        }
    }
    None
}

/// Round length from an UP/DOWN slug. Defaults to 15m - the common case and
/// the only duration the reference bot's auto-rotate uses.
pub fn duration_from_slug(slug: &str) -> u32 {
    let lower = slug.to_ascii_lowercase();
    if lower.contains("-5m-") { 5 } else { 15 }
}

fn parse_updown_market(row: &Value) -> Option<UpDownMarket> {
    let slug = row.get("slug").and_then(Value::as_str)?;
    // The slug convention is the only reliable marker for these markets.
    if !slug.to_ascii_lowercase().contains("updown") {
        return None;
    }
    if row.get("enableOrderBook").and_then(Value::as_bool) == Some(false) {
        return None;
    }
    let underlying = underlying_from_slug(slug)?;
    let condition_id = row.get("conditionId").and_then(Value::as_str)?.to_string();
    let token_ids =
        crate::exchanges::polymarket::decode_string_array_public(row.get("clobTokenIds"))?;
    if token_ids.len() != 2 {
        return None;
    }
    let labels = crate::exchanges::polymarket::decode_string_array_public(row.get("outcomes"))
        .unwrap_or_default();
    // Gamma lists outcomes in declaration order, which for these markets is
    // ["Up","Down"] - but don't assume it: match on the label when present so a
    // reordered payload can't invert every hedge.
    let (up_index, down_index) = match (
        labels.iter().position(|l| l.eq_ignore_ascii_case("up")),
        labels.iter().position(|l| l.eq_ignore_ascii_case("down")),
    ) {
        (Some(up), Some(down)) if up != down => (up, down),
        _ => (0, 1),
    };

    let end_time_ms = row
        .get("endDate")
        .and_then(Value::as_str)
        .and_then(|s| chrono::DateTime::parse_from_rfc3339(s).ok())
        .map(|dt| dt.timestamp_millis())
        .unwrap_or(0);

    Some(UpDownMarket {
        name: row
            .get("question")
            .and_then(Value::as_str)
            .unwrap_or(slug)
            .to_string(),
        slug: slug.to_string(),
        condition_id,
        up_token_id: token_ids.get(up_index)?.clone(),
        down_token_id: token_ids.get(down_index)?.clone(),
        underlying,
        duration_minutes: duration_from_slug(slug),
        end_time_ms,
        neg_risk: row.get("negRisk").and_then(Value::as_bool).unwrap_or(false),
    })
}

fn parse_position(row: &Value) -> Option<DataPosition> {
    Some(DataPosition {
        condition_id: string_field(row, "conditionId")?,
        asset: string_field(row, "asset").unwrap_or_default(),
        outcome: string_field(row, "outcome").unwrap_or_default(),
        size: decimal_field(row, "size").unwrap_or(Decimal::ZERO),
        avg_price: decimal_field(row, "avgPrice").unwrap_or(Decimal::ZERO),
        current_price: decimal_field(row, "curPrice").unwrap_or(Decimal::ZERO),
        cash_pnl: decimal_field(row, "cashPnl").unwrap_or(Decimal::ZERO),
        initial_value: decimal_field(row, "initialValue").unwrap_or(Decimal::ZERO),
        current_value: decimal_field(row, "currentValue").unwrap_or(Decimal::ZERO),
        redeemable: row
            .get("redeemable")
            .and_then(Value::as_bool)
            .unwrap_or(false),
        title: string_field(row, "title").unwrap_or_default(),
        slug: string_field(row, "slug").unwrap_or_default(),
    })
}

fn parse_leaderboard_entry(row: &Value, index: usize) -> Option<LeaderboardEntry> {
    // The API spells the wallet a few ways across versions.
    let address = ["proxyWallet", "address", "user", "wallet"]
        .iter()
        .find_map(|key| string_field(row, key))?;
    Some(LeaderboardEntry {
        address: address.to_ascii_lowercase(),
        name: string_field(row, "name").or_else(|| string_field(row, "pseudonym")),
        rank: row
            .get("rank")
            .and_then(Value::as_u64)
            .unwrap_or(index as u64 + 1) as u32,
        pnl: decimal_field(row, "pnl")
            .or_else(|| decimal_field(row, "profit"))
            .unwrap_or(Decimal::ZERO),
        volume: decimal_field(row, "volume")
            .or_else(|| decimal_field(row, "vol"))
            .unwrap_or(Decimal::ZERO),
        trade_count: row
            .get("traded")
            .or_else(|| row.get("tradeCount"))
            .or_else(|| row.get("trades"))
            .and_then(Value::as_u64)
            .unwrap_or(0) as u32,
    })
}

fn parse_trade(row: &Value) -> Option<DataTrade> {
    let trader = ["proxyWallet", "user", "maker", "taker", "address"]
        .iter()
        .find_map(|key| string_field(row, key))?;
    // The feed reports seconds; normalize to ms so every timestamp in the bot
    // is the same unit.
    let timestamp_ms = row
        .get("timestamp")
        .and_then(|v| {
            v.as_i64()
                .or_else(|| v.as_str().and_then(|s| s.parse::<i64>().ok()))
        })
        .map(|t| if t > 1_000_000_000_000 { t } else { t * 1000 })
        .unwrap_or(0);
    Some(DataTrade {
        trader: trader.to_ascii_lowercase(),
        condition_id: string_field(row, "conditionId").unwrap_or_default(),
        asset: string_field(row, "asset").unwrap_or_default(),
        outcome: string_field(row, "outcome").unwrap_or_default(),
        side: string_field(row, "side")
            .unwrap_or_default()
            .to_ascii_uppercase(),
        size: decimal_field(row, "size").unwrap_or(Decimal::ZERO),
        price: decimal_field(row, "price").unwrap_or(Decimal::ZERO),
        timestamp_ms,
        transaction_hash: string_field(row, "transactionHash"),
        slug: string_field(row, "slug"),
    })
}

fn string_field(node: &Value, key: &str) -> Option<String> {
    node.get(key).and_then(Value::as_str).map(str::to_string)
}

fn decimal_field(node: &Value, key: &str) -> Option<Decimal> {
    let value = node.get(key)?;
    value
        .as_str()
        .and_then(|s| s.parse::<Decimal>().ok())
        .or_else(|| value.as_f64().and_then(|f| Decimal::try_from(f).ok()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;
    use serde_json::json;

    #[test]
    fn parses_position_with_negative_pnl() {
        let row = json!({
            "conditionId": "0xabc",
            "asset": "12345",
            "outcome": "Yes",
            "size": "10.5",
            "avgPrice": 0.42,
            "curPrice": 0.30,
            "cashPnl": -1.26,
            "redeemable": false,
            "title": "Will X?",
            "slug": "will-x"
        });
        let p = parse_position(&row).expect("parses");
        assert_eq!(p.size, dec!(10.5));
        assert!(
            p.cash_pnl < Decimal::ZERO,
            "a losing position stays negative"
        );
    }

    #[test]
    fn leaderboard_falls_back_to_index_rank_and_alt_keys() {
        let row = json!({ "proxyWallet": "0xABCdef", "pnl": "1234.5", "volume": 9000 });
        let e = parse_leaderboard_entry(&row, 4).expect("parses");
        assert_eq!(e.address, "0xabcdef", "addresses normalize to lowercase");
        assert_eq!(e.rank, 5, "missing rank falls back to 1-based index");
        assert_eq!(e.pnl, dec!(1234.5));
    }

    #[test]
    fn trade_timestamp_normalizes_seconds_to_ms() {
        let secs = json!({ "proxyWallet": "0x1", "timestamp": 1_700_000_000, "side": "buy" });
        let ms = json!({ "proxyWallet": "0x1", "timestamp": 1_700_000_000_000i64, "side": "buy" });
        assert_eq!(parse_trade(&secs).unwrap().timestamp_ms, 1_700_000_000_000);
        assert_eq!(parse_trade(&ms).unwrap().timestamp_ms, 1_700_000_000_000);
        assert_eq!(parse_trade(&secs).unwrap().side, "BUY");
    }

    #[test]
    fn updown_market_parses_and_orders_tokens_by_label() {
        let row = json!({
            "slug": "eth-updown-15m-1767165300",
            "question": "ETH Up or Down?",
            "conditionId": "0xdead",
            "enableOrderBook": true,
            // deliberately Down-first to prove we don't trust positional order
            "clobTokenIds": "[\"111\",\"222\"]",
            "outcomes": "[\"Down\",\"Up\"]",
            "endDate": "2026-01-01T00:00:00Z"
        });
        let m = parse_updown_market(&row).expect("parses");
        assert_eq!(m.underlying, Underlying::Eth);
        assert_eq!(m.duration_minutes, 15);
        assert_eq!(m.up_token_id, "222", "UP token matched by label, not index");
        assert_eq!(m.down_token_id, "111");
        assert!(m.end_time_ms > 0);
    }

    #[test]
    fn non_updown_market_is_skipped() {
        let row = json!({
            "slug": "will-it-rain-tomorrow",
            "conditionId": "0xabc",
            "clobTokenIds": "[\"1\",\"2\"]"
        });
        assert!(parse_updown_market(&row).is_none());
    }

    #[test]
    fn slug_parsing_covers_duration_and_underlying() {
        assert_eq!(
            underlying_from_slug("btc-updown-5m-1"),
            Some(Underlying::Btc)
        );
        assert_eq!(duration_from_slug("btc-updown-5m-1"), 5);
        assert_eq!(duration_from_slug("btc-updown-15m-1"), 15);
        assert_eq!(underlying_from_slug("doge-updown-5m-1"), None);
    }

    #[test]
    fn leaderboard_period_parse_defaults_to_week() {
        assert_eq!(LeaderboardPeriod::parse("day").as_str(), "DAY");
        assert_eq!(LeaderboardPeriod::parse("garbage").as_str(), "WEEK");
    }
}
