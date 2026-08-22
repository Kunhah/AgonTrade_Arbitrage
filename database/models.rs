use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use uuid::Uuid;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StoredExchangeAccount {
    pub account_id: Uuid,
    pub user_id: String,
    pub label: String,
    pub exchange_type: String,
    pub api_key_encrypted: String,
    pub secret_key_encrypted: String,
    pub passphrase_encrypted: Option<String>,
    pub is_testnet: bool,
    pub onchain_json: Option<String>,
    pub metadata_json: String,
    pub created_at_ms: i64,
    pub updated_at_ms: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StoredArbitrageProfile {
    pub profile_id: Uuid,
    pub user_id: String,
    pub name: String,
    pub description: Option<String>,
    pub is_active: bool,
    pub symbols_json: String,
    pub exchanges_json: String,
    pub execution_json: String,
    pub scoring_json: String,
    pub metadata_json: String,
    pub created_at_ms: i64,
    pub updated_at_ms: i64,
}

/// Opportunity detected by the strategy. Append-only - one row per detection.
#[derive(Debug, Clone)]
pub struct OpportunityRecord {
    pub user_id: String,
    pub profile_id: Uuid,
    pub symbol: String,
    pub buy_exchange: String,
    pub sell_exchange: String,
    pub buy_price: Decimal,
    pub sell_price: Decimal,
    pub quantity: Decimal,
    pub gross_spread_bps: Decimal,
    pub net_edge_bps: Decimal,
    pub detected_at: DateTime<Utc>,
}

/// Executed trade attempt. Append-only - one row per execution outcome
/// (success, hedged failure, or hard failure).
#[derive(Debug, Clone)]
pub struct TradeRecord {
    pub user_id: String,
    pub profile_id: Uuid,
    pub opportunity_id: Option<i64>,
    pub symbol: String,
    pub buy_exchange: String,
    pub sell_exchange: String,
    pub buy_price: Decimal,
    pub sell_price: Decimal,
    pub buy_executed_price: Option<Decimal>,
    pub sell_executed_price: Option<Decimal>,
    pub quantity: Decimal,
    pub expected_edge_bps: Decimal,
    pub realized_edge_bps: Option<Decimal>,
    pub status: String,
    pub failure_reason: Option<String>,
    pub metadata: Value,
    pub detected_at: DateTime<Utc>,
}

/// Per-account auto-sweep configuration. Stored row in `auto_sweep_settings`.
#[derive(Debug, Clone)]
pub struct StoredAutoSweepSettings {
    pub account_id: Uuid,
    pub user_id: String,
    pub enabled: bool,
    pub target_stable: String,
    pub threshold_usd: Decimal,
    pub min_notional_usd: Decimal,
    /// `{asset_upper: amount}` - amounts the operator wants left on the
    /// exchange so active arbs aren't starved.
    pub min_reserves: Value,
    /// Array of asset tickers (uppercase) the sweep worker must skip.
    pub excluded_assets: Value,
    /// `{asset_upper: price}` - per-asset minimum sell price used as the
    /// break-even reference when no recorded cost basis exists for that
    /// asset (e.g. a deposited balance the bot never bought).
    pub min_sell_prices: Value,
    /// Extra margin (bps) required *above* pure break-even before a
    /// conversion fires, so the round-trip leaves a sliver of profit.
    pub breakeven_safety_bps: Decimal,
    /// Account's real taker fee (bps) for the break-even math. `None` falls
    /// back to the conservative per-venue published-rate default.
    pub taker_fee_bps_override: Option<Decimal>,
    /// Per-account sweep cadence in seconds (overrides the global tick).
    pub sweep_interval_secs: i64,
    /// Skip an asset whose newest held lot is younger than this many seconds,
    /// so the sweep doesn't race the deferred break-even resell. 0 = no wait.
    pub min_hold_age_secs: i64,
    /// "market" (taker, immediate) or "maker" (rest a post-only limit at
    /// break-even, defer if it doesn't fill within `maker_ttl_secs`).
    pub convert_style: String,
    /// How long (seconds) a resting maker order may sit before it's cancelled
    /// and the conversion deferred to a later tick.
    pub maker_ttl_secs: i64,
    pub updated_at_ms: i64,
}

impl Default for StoredAutoSweepSettings {
    fn default() -> Self {
        Self {
            account_id: Uuid::nil(),
            user_id: String::new(),
            enabled: false,
            target_stable: "USDT".to_string(),
            threshold_usd: Decimal::new(50, 0),
            min_notional_usd: Decimal::new(10, 0),
            min_reserves: Value::Object(Default::default()),
            excluded_assets: Value::Array(vec![]),
            min_sell_prices: Value::Object(Default::default()),
            breakeven_safety_bps: Decimal::ZERO,
            taker_fee_bps_override: None,
            sweep_interval_secs: 300,
            min_hold_age_secs: 0,
            convert_style: "market".to_string(),
            maker_ttl_secs: 5,
            updated_at_ms: 0,
        }
    }
}

/// One conversion attempt - either a manual user request or a row produced by
/// the auto-sweep worker. Append-only.
#[derive(Debug, Clone)]
pub struct ConversionRecord {
    pub user_id: String,
    pub account_id: Uuid,
    pub exchange: String,
    pub from_asset: String,
    pub to_asset: String,
    pub requested_amount: Decimal,
    pub executed_amount: Option<Decimal>,
    pub executed_price: Option<Decimal>,
    /// "manual" | "auto_sweep"
    pub source: String,
    /// "success" | "failed" | "skipped"
    pub status: String,
    pub failure_reason: Option<String>,
    pub metadata: Value,
}

pub fn now_ms() -> i64 {
    Utc::now().timestamp_millis()
}

pub fn normalize_json(value: Option<Value>) -> String {
    value
        .unwrap_or(Value::Object(Default::default()))
        .to_string()
}
