use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::{Context, Result};
use chrono::{DateTime, Utc};
use redis::AsyncCommands;
use redis::aio::ConnectionManager;
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::aggregator::NearMiss;
use crate::config::ExecutionStyle;
use crate::domain::{
    ArbOpportunity, Balance, ExchangeId, ExecutionFeedback, ExecutionStatus, Quote,
};

/// Live snapshot of one user's bot activity. Assembled on demand from
/// individual Redis keys; mirrors the shape the dashboard expects.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SnapshotEntry {
    pub mode: String,
    pub status: String,
    pub started_at: Option<DateTime<Utc>>,
    pub updated_at: DateTime<Utc>,
    pub quotes: Vec<QuoteEntry>,
    pub exchanges: Vec<ExchangeBalanceEntry>,
    pub opportunities: Vec<OpportunityEntry>,
    pub executions: Vec<ExecutionEntry>,
    pub totals: Totals,
    /// Lifetime counters keyed by profile_id (uuid string). Lets the dashboard
    /// show per-bot statistics that survive the 100-entry list cap.
    pub profile_totals: std::collections::HashMap<String, Totals>,
    pub logs: Vec<LogEntry>,
    /// Currently-held positions across all bots. Each entry includes the
    /// unrealized P&L the bot would realize if it sold at the venue's
    /// current bid right now - gives the operator a "money locked up
    /// in pending holds" view at a glance.
    #[serde(default)]
    pub held_positions: Vec<HeldPositionEntry>,
    /// Recent "near-misses": the closest the bot came to trading a pair on a
    /// tick where nothing cleared the gates. Sampled per-symbol so an idle
    /// stablecoin pair doesn't flood the list. Lets the operator debug *why*
    /// a pair isn't trading (spread too thin, below breakeven, never crosses).
    #[serde(default)]
    pub near_misses: Vec<NearMissEntry>,
    /// Each running bot's risk state keyed by profile_id: limits and how much
    /// of each is used, exposure by symbol and venue, routes cooling down,
    /// and any halt in force. Absent for a bot that hasn't published within
    /// [`RISK_SNAPSHOT_TTL_SECS`], so a stopped bot doesn't show a stale halt.
    #[serde(default)]
    pub risk: std::collections::HashMap<String, crate::risk::RiskSnapshot>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NearMissEntry {
    pub symbol: String,
    /// "taker" or "maker" - which execution path evaluated this miss, so the
    /// dashboard can show the mode (and thus which fees applied) per row.
    #[serde(default)]
    pub execution_style: String,
    pub buy_exchange: String,
    pub sell_exchange: String,
    pub buy_price: Decimal,
    pub sell_price: Decimal,
    pub gross_spread_bps: i64,
    pub buy_fee_bps: i64,
    pub sell_fee_bps: i64,
    pub net_edge_bps: i64,
    /// Configured min-edge - one input to the required-edge bar.
    #[serde(default)]
    pub min_edge_bps: i64,
    /// Raw per-leg slippage tolerance the breakeven cushion is built from.
    #[serde(default)]
    pub slippage_bps: i64,
    /// Breakeven cushion (multiplier x slippage; 0 when the gate is off).
    #[serde(default)]
    pub breakeven_bps: i64,
    /// The edge bar the net edge had to clear: max(min_edge, breakeven).
    pub required_edge_bps: i64,
    /// How far short the net edge fell of `required_edge_bps` (>= 0).
    pub short_by_bps: i64,
    /// Human-readable classification of the blocking gate.
    pub reason: String,
    pub detected_at: DateTime<Utc>,
    pub profile_id: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HeldPositionEntry {
    pub symbol: String,
    pub venue: String,
    pub quantity: Decimal,
    pub buy_executed_price: Decimal,
    pub breakeven_sell_price: Decimal,
    pub current_bid: Option<Decimal>,
    pub unrealized_pnl_quote: Option<Decimal>,
    pub profile_id: Option<String>,
    #[serde(default)]
    pub target_exit_price: Decimal,
    #[serde(default)]
    pub strategy: String,
    #[serde(default)]
    pub held_since_ms: i64,
    #[serde(default)]
    pub venue_fee_bps: Decimal,
    #[serde(default)]
    pub price_scale: u32,
    #[serde(default)]
    pub opportunity_db_id: Option<i64>,
    #[serde(default)]
    pub expected_edge_bps: Decimal,
    /// A post-only exit still working on the venue. Persisted so a restart can
    /// adopt the order: its inventory is locked in the order rather than free,
    /// so free-balance reconciliation alone would discard the position and
    /// leave the sell unattended.
    #[serde(default)]
    pub resting_exit_order_id: Option<String>,
    #[serde(default)]
    pub resting_exit_price: Option<Decimal>,
    #[serde(default)]
    pub resting_exit_quantity: Option<Decimal>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LogEntry {
    pub timestamp: DateTime<Utc>,
    pub level: String,
    pub message: String,
    pub profile_id: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct QuoteEntry {
    pub exchange: String,
    pub symbol: String,
    pub best_bid: Decimal,
    pub best_ask: Decimal,
    pub observed_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ExchangeBalanceEntry {
    pub exchange: String,
    pub balances: Vec<AssetBalanceEntry>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AssetBalanceEntry {
    pub asset: String,
    pub free: Decimal,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OpportunityEntry {
    pub symbol: String,
    pub buy_exchange: String,
    pub sell_exchange: String,
    pub buy_price: Decimal,
    pub sell_price: Decimal,
    pub quantity: Decimal,
    pub net_edge_bps: Decimal,
    pub detected_at: DateTime<Utc>,
    pub profile_id: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ExecutionEntry {
    pub symbol: String,
    pub buy_exchange: String,
    pub sell_exchange: String,
    pub status: String,
    pub realized_edge_bps: Option<Decimal>,
    /// Detected edge stored alongside the fill result so live consumers can
    /// show the route allocator's captured-edge quality.
    #[serde(default)]
    pub expected_edge_bps: Decimal,
    pub recorded_at: DateTime<Utc>,
    pub profile_id: Option<String>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct Totals {
    pub opportunities_detected: u64,
    pub execution_attempts: u64,
    pub execution_successes: u64,
    pub hedged_failures: u64,
    pub hard_failures: u64,
}

/// Async Redis client wrapper with the operations the bot performs on every
/// market event. Cloning is cheap - `ConnectionManager` is internally `Arc`-ed.
#[derive(Clone)]
pub struct RedisStateClient {
    conn: ConnectionManager,
    list_cap: isize,
    /// Latest quote per `user_id -> "exchange:symbol"`, waiting for the next
    /// flush. See [`RedisStateClient::record_quote`].
    quote_buffer: QuoteBuffer,
}

/// Pending quote snapshots, newest-wins per field.
type QuoteBuffer = Arc<Mutex<HashMap<String, HashMap<String, String>>>>;

/// How long a user's quote hash survives without a flush. Five flush-refreshed
/// minutes: long enough that a brief stall doesn't blank the dashboard, short
/// enough that a stopped bot's namespace clears itself out.
const QUOTE_TTL_DEFAULT: i64 = 60;

/// How often buffered quotes are written to Redis.
///
/// The quote hash is a *snapshot* the dashboard polls, not a feed anyone
/// replays, so writing it once per interval loses nothing a viewer could see -
/// each entry still carries its own `observed_at`. Writing it per tick cost two
/// round trips inside the market-event hot path, which on a 120-pair, 13-venue
/// bot meant thousands of commands a second into the same handful of keys:
/// measured at 6.7k ops/s with three bots running, about 40% of a core on the
/// Valkey side and the same again on the bot's, plus two round trips of added
/// latency before the strategy ever saw the tick.
const QUOTE_FLUSH_INTERVAL: Duration = Duration::from_millis(250);
const LIST_CAP_DEFAULT: isize = 100;
/// Near-misses are kept per-profile and at a higher cap than other lists: it's
/// a debugging surface the operator scrolls through to understand why a pair
/// isn't trading, so more history is useful and the volume is bounded by the
/// per-symbol record throttle anyway.
const NEAR_MISS_CAP: isize = 500;
/// The bot republishes its risk snapshot every couple of seconds; one that
/// hasn't for this long has stopped, and its last halt no longer applies.
const RISK_SNAPSHOT_TTL_SECS: u64 = 30;

/// Drain the quote buffer into Redis on a fixed interval.
///
/// One `HSET` carries every pair that changed since the last flush, and the
/// TTL is refreshed once per user per flush rather than once per tick. A failed
/// flush is logged and skipped: the next tick re-populates the buffer from live
/// quotes, so there is nothing worth retrying.
fn spawn_quote_flusher(conn: ConnectionManager, buffer: QuoteBuffer, ttl_secs: i64) {
    tokio::spawn(async move {
        let mut ticker = tokio::time::interval(QUOTE_FLUSH_INTERVAL);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            ticker.tick().await;
            let pending: Vec<(String, Vec<(String, String)>)> = {
                let mut guard = buffer
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                guard
                    .drain()
                    .map(|(user_id, fields)| (user_id, fields.into_iter().collect()))
                    .collect()
            };

            for (user_id, fields) in pending {
                if fields.is_empty() {
                    continue;
                }
                let key = format!("state:{user_id}:quotes");
                let mut conn = conn.clone();
                let flush = async {
                    // Explicit HSET rather than `hset_multiple`, which the
                    // client encodes as the deprecated HMSET.
                    let mut set = redis::cmd("HSET");
                    set.arg(&key);
                    for (field, value) in &fields {
                        set.arg(field).arg(value);
                    }
                    let _: () = set.query_async(&mut conn).await?;
                    // Refresh TTL so a stale per-user namespace cleans itself up.
                    let _: () = conn.expire(&key, ttl_secs).await?;
                    Ok::<(), redis::RedisError>(())
                };
                if let Err(error) = flush.await {
                    tracing::warn!(
                        %user_id,
                        pairs = fields.len(),
                        ?error,
                        "failed to flush quote snapshot to Redis; dashboard quotes will lag"
                    );
                }
            }
        }
    });
}

impl RedisStateClient {
    pub async fn from_env() -> Result<Self> {
        let url =
            std::env::var("REDIS_URL").context("REDIS_URL must be set for the bot to start")?;
        let client = redis::Client::open(url).context("invalid REDIS_URL")?;
        let conn = ConnectionManager::new(client)
            .await
            .context("failed to connect to Redis")?;
        let quote_buffer: QuoteBuffer = Arc::new(Mutex::new(HashMap::new()));
        spawn_quote_flusher(
            conn.clone(),
            Arc::clone(&quote_buffer),
            QUOTE_TTL_DEFAULT * 5,
        );
        Ok(Self {
            conn,
            list_cap: LIST_CAP_DEFAULT,
            quote_buffer,
        })
    }

    /// Buffer one quote for the dashboard snapshot.
    ///
    /// This runs on every market event, so it does no I/O: it overwrites the
    /// pending entry for this exchange/symbol and returns. The background
    /// flusher started in [`Self::from_env`] writes each user's accumulated
    /// quotes in a single `HSET` every [`QUOTE_FLUSH_INTERVAL`]. A tick that
    /// is superseded before the next flush is simply never written - the
    /// dashboard only ever renders the latest quote per pair anyway.
    pub async fn record_quote(&self, user_id: &str, quote: &Quote) -> Result<()> {
        let entry = QuoteEntry {
            exchange: quote.exchange.0.clone(),
            symbol: quote.symbol.0.clone(),
            best_bid: quote.best_bid,
            best_ask: quote.best_ask,
            observed_at: Utc::now(),
        };
        let field = format!("{}:{}", entry.exchange, entry.symbol);
        let encoded = serde_json::to_string(&entry)?;
        let mut buffer = self
            .quote_buffer
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        buffer
            .entry(user_id.to_string())
            .or_default()
            .insert(field, encoded);
        Ok(())
    }

    /// Replace the held-positions list for this user in Redis. Called
    /// periodically (every few seconds) from the main loop so the
    /// dashboard's snapshot always reflects current state without the
    /// bot needing to push individual updates.
    pub async fn record_held_positions(
        &self,
        user_id: &str,
        profile_id: &str,
        entries: Vec<HeldPositionEntry>,
    ) -> Result<()> {
        let mut conn = self.conn.clone();
        let key = format!("state:{user_id}:held");
        let encoded = serde_json::to_string(&entries)?;
        let _: () = conn
            .set(&key, &encoded)
            .await
            .context("redis set held_positions")?;
        let durable_key = format!("state:{user_id}:profile:{profile_id}:held");
        let _: () = conn
            .set(durable_key, &encoded)
            .await
            .context("redis set profile held_positions journal")?;
        Ok(())
    }

    /// Publish one bot's risk snapshot. Short-lived on purpose: see
    /// [`RISK_SNAPSHOT_TTL_SECS`].
    pub async fn record_risk(
        &self,
        user_id: &str,
        profile_id: &str,
        snapshot: &crate::risk::RiskSnapshot,
    ) -> Result<()> {
        let mut conn = self.conn.clone();
        let _: () = conn
            .set_ex(
                format!("state:{user_id}:profile:{profile_id}:risk"),
                serde_json::to_string(snapshot)?,
                RISK_SNAPSHOT_TTL_SECS,
            )
            .await
            .context("redis set risk snapshot")?;
        Ok(())
    }

    /// Load only one profile's durable held-position journal. The execution
    /// engine performs a second reconciliation against live balances before
    /// accepting any row.
    pub async fn load_held_positions(
        &self,
        user_id: &str,
        profile_id: &str,
    ) -> Result<Vec<HeldPositionEntry>> {
        let mut conn = self.conn.clone();
        let raw: Option<String> = conn
            .get(format!("state:{user_id}:profile:{profile_id}:held"))
            .await
            .context("redis get held_positions journal")?;
        let rows: Vec<HeldPositionEntry> = raw
            .and_then(|value| serde_json::from_str(&value).ok())
            .unwrap_or_default();
        Ok(rows
            .into_iter()
            .filter(|row| row.profile_id.as_deref() == Some(profile_id))
            .collect())
    }

    pub async fn record_balances(
        &self,
        user_id: &str,
        exchange: &ExchangeId,
        balances: Vec<Balance>,
    ) -> Result<()> {
        let mut conn = self.conn.clone();
        let entry = ExchangeBalanceEntry {
            exchange: exchange.0.clone(),
            balances: balances
                .into_iter()
                .map(|balance| AssetBalanceEntry {
                    asset: balance.asset,
                    free: balance.free,
                })
                .collect(),
        };
        let key = format!("state:{user_id}:balances");
        let _: () = conn
            .hset(&key, &exchange.0, serde_json::to_string(&entry)?)
            .await
            .context("redis hset balance")?;
        Ok(())
    }

    pub async fn record_opportunity(
        &self,
        user_id: &str,
        profile_id: Option<&str>,
        opportunity: &ArbOpportunity,
    ) -> Result<()> {
        let mut conn = self.conn.clone();
        let entry = OpportunityEntry {
            symbol: opportunity.symbol.0.clone(),
            buy_exchange: opportunity.buy_exchange.0.clone(),
            sell_exchange: opportunity.sell_exchange.0.clone(),
            buy_price: opportunity.buy_price,
            sell_price: opportunity.sell_price,
            quantity: opportunity.quantity,
            net_edge_bps: opportunity.net_edge_bps,
            detected_at: Utc::now(),
            profile_id: profile_id.map(|s| s.to_string()),
        };
        let key = format!("state:{user_id}:opps");
        let _: () = conn
            .lpush(&key, serde_json::to_string(&entry)?)
            .await
            .context("redis lpush opportunity")?;
        let _: () = conn
            .ltrim(&key, 0, self.list_cap - 1)
            .await
            .context("redis ltrim opportunities")?;
        let totals_key = format!("state:{user_id}:totals");
        let _: () = conn
            .hincr(&totals_key, "opportunities_detected", 1_i64)
            .await
            .context("redis hincr opportunities_detected")?;
        if let Some(profile_id) = profile_id {
            let profile_totals_key = format!("state:{user_id}:profile:{profile_id}:totals");
            let _: () = conn
                .hincr(&profile_totals_key, "opportunities_detected", 1_i64)
                .await
                .context("redis hincr profile opportunities_detected")?;
            let _: () = conn
                .sadd(format!("state:{user_id}:profiles"), profile_id)
                .await
                .context("redis sadd profile_index")?;
        }
        Ok(())
    }

    /// Push a near-miss to the user's capped near-miss list (newest first).
    /// Mirrors `record_opportunity` but without the lifetime counters - a
    /// near-miss is a diagnostic, not a detected opportunity.
    pub async fn record_near_miss(
        &self,
        user_id: &str,
        profile_id: Option<&str>,
        miss: &NearMiss,
    ) -> Result<()> {
        let mut conn = self.conn.clone();
        let entry = NearMissEntry {
            symbol: miss.symbol.0.clone(),
            execution_style: match miss.execution_style {
                ExecutionStyle::Taker => "taker".to_string(),
                ExecutionStyle::Maker => "maker".to_string(),
                ExecutionStyle::Triangular => "triangular".to_string(),
                ExecutionStyle::Carry => "carry".to_string(),
            },
            buy_exchange: miss.buy_exchange.0.clone(),
            sell_exchange: miss.sell_exchange.0.clone(),
            buy_price: miss.buy_price,
            sell_price: miss.sell_price,
            gross_spread_bps: miss.gross_spread_bps,
            buy_fee_bps: miss.buy_fee_bps,
            sell_fee_bps: miss.sell_fee_bps,
            net_edge_bps: miss.net_edge_bps,
            min_edge_bps: miss.min_edge_bps,
            slippage_bps: miss.slippage_bps,
            breakeven_bps: miss.breakeven_bps,
            required_edge_bps: miss.required_edge_bps,
            short_by_bps: miss.short_by_bps,
            reason: miss.reason.to_string(),
            detected_at: Utc::now(),
            profile_id: profile_id.map(|s| s.to_string()),
        };
        // Per-profile list so one bot's near-misses aren't crowded out of a shared
        // cap. Falls back to a user-level list when no profile is known. NEAR_MISS_CAP
        // is larger than the generic cap because the operator scrolls this.
        let key = match profile_id {
            Some(pid) => format!("state:{user_id}:profile:{pid}:nearmiss"),
            None => format!("state:{user_id}:nearmiss"),
        };
        let _: () = conn
            .lpush(&key, serde_json::to_string(&entry)?)
            .await
            .context("redis lpush near_miss")?;
        let _: () = conn
            .ltrim(&key, 0, NEAR_MISS_CAP - 1)
            .await
            .context("redis ltrim near_miss")?;
        // Ensure the profile is in the index even for a bot that only ever
        // near-misses (never emits an opportunity), so `read_snapshot` finds
        // its near-miss list.
        if let Some(pid) = profile_id {
            let _: () = conn
                .sadd(format!("state:{user_id}:profiles"), pid)
                .await
                .context("redis sadd profile_index (near_miss)")?;
        }
        Ok(())
    }

    pub async fn record_execution(
        &self,
        user_id: &str,
        profile_id: Option<&str>,
        feedback: &ExecutionFeedback,
    ) -> Result<()> {
        // A risk-gate refusal placed nothing. Listed as an execution it would
        // read as a failed trade in the dashboard's fill and failure rates; the
        // activity log and the risk snapshot carry it instead.
        if feedback
            .trade
            .failure_reason
            .as_deref()
            .is_some_and(crate::domain::is_risk_gate_rejection)
        {
            return Ok(());
        }
        let mut conn = self.conn.clone();
        let status_str = match feedback.status {
            ExecutionStatus::Success => "success",
            ExecutionStatus::BuyOnlyHedged => "buy_only_hedged",
            ExecutionStatus::SellOnlyHedged => "sell_only_hedged",
            ExecutionStatus::BuyOnlyHeld => "buy_only_held",
            ExecutionStatus::Skipped => "skipped",
            ExecutionStatus::Failed => "failed",
        };
        let entry = ExecutionEntry {
            symbol: feedback.path.symbol.0.clone(),
            buy_exchange: feedback.path.buy_exchange.0.clone(),
            sell_exchange: feedback.path.sell_exchange.0.clone(),
            status: status_str.to_string(),
            realized_edge_bps: feedback.realized_edge_bps,
            expected_edge_bps: feedback.trade.expected_edge_bps,
            recorded_at: Utc::now(),
            profile_id: profile_id.map(|s| s.to_string()),
        };
        let list_key = format!("state:{user_id}:execs");
        let _: () = conn
            .lpush(&list_key, serde_json::to_string(&entry)?)
            .await
            .context("redis lpush execution")?;
        let _: () = conn
            .ltrim(&list_key, 0, self.list_cap - 1)
            .await
            .context("redis ltrim executions")?;

        let totals_key = format!("state:{user_id}:totals");
        // Skipped (IOC didn't cross) and BuyOnlyHeld are not bot failures, see
        // OpportunityScorer::record. They get their own activity-log rows but don't
        // bump attempt/outcome counters.
        // Risk-gate refusals and wiring faults never reached a venue either.
        let counter = match feedback.status {
            _ if !crate::domain::is_market_evidence(feedback) => None,
            ExecutionStatus::Success => Some("execution_successes"),
            ExecutionStatus::BuyOnlyHedged | ExecutionStatus::SellOnlyHedged => {
                Some("hedged_failures")
            }
            ExecutionStatus::Failed => Some("hard_failures"),
            ExecutionStatus::Skipped | ExecutionStatus::BuyOnlyHeld => None,
        };
        if let Some(counter) = counter {
            let _: () = conn
                .hincr(&totals_key, "execution_attempts", 1_i64)
                .await
                .context("redis hincr execution_attempts")?;
            let _: () = conn
                .hincr(&totals_key, counter, 1_i64)
                .await
                .context("redis hincr execution outcome")?;
        }

        if let Some(profile_id) = profile_id {
            let profile_totals_key = format!("state:{user_id}:profile:{profile_id}:totals");
            if let Some(counter) = counter {
                let _: () = conn
                    .hincr(&profile_totals_key, "execution_attempts", 1_i64)
                    .await
                    .context("redis hincr profile execution_attempts")?;
                let _: () = conn
                    .hincr(&profile_totals_key, counter, 1_i64)
                    .await
                    .context("redis hincr profile execution outcome")?;
            }
            let _: () = conn
                .sadd(format!("state:{user_id}:profiles"), profile_id)
                .await
                .context("redis sadd profile_index")?;
        }
        Ok(())
    }

    pub async fn set_status(&self, user_id: &str, status: &str) -> Result<()> {
        let mut conn = self.conn.clone();
        let key = format!("state:{user_id}:status");
        let payload = json!({
            "status": status,
            "updated_at": Utc::now(),
        })
        .to_string();
        let _: () = conn.set(&key, payload).await.context("redis set status")?;
        Ok(())
    }

    /// Record the moment the bot started running for this user. Called once
    /// when the per-user runtime spins up so the dashboard can show a real
    /// "started" timestamp instead of a placeholder for externally-managed
    /// deployments.
    pub async fn set_started_at(&self, user_id: &str) -> Result<()> {
        let mut conn = self.conn.clone();
        let key = format!("state:{user_id}:started_at");
        let _: () = conn
            .set(&key, Utc::now().to_rfc3339())
            .await
            .context("redis set started_at")?;
        Ok(())
    }

    /// Drop the started_at marker on shutdown so the dashboard reflects that
    /// the bot is no longer running.
    pub async fn clear_started_at(&self, user_id: &str) -> Result<()> {
        let mut conn = self.conn.clone();
        let key = format!("state:{user_id}:started_at");
        let _: () = conn.del(&key).await.context("redis del started_at")?;
        Ok(())
    }

    /// Append a human-readable log line for this user. Capped to `list_cap`
    /// entries; the dashboard tails this list to show recent bot activity in
    /// production where the local log file isn't reachable.
    pub async fn record_log(
        &self,
        user_id: &str,
        profile_id: Option<&str>,
        level: &str,
        message: &str,
    ) -> Result<()> {
        let mut conn = self.conn.clone();
        let entry = LogEntry {
            timestamp: Utc::now(),
            level: level.to_string(),
            message: message.to_string(),
            profile_id: profile_id.map(|s| s.to_string()),
        };
        // Per-profile list, for the same reason near-misses got one: the
        // dashboard's activity log is scoped strictly to the selected bot and
        // drops untagged lines, so on a shared user-level list a chatty bot
        // silently evicts every other bot's history. The operator then sees an
        // empty log for a bot that is running and logging normally. Falls back
        // to the user-level list when no profile is known.
        let key = match profile_id {
            Some(pid) => format!("state:{user_id}:profile:{pid}:logs"),
            None => format!("state:{user_id}:logs"),
        };
        let _: () = conn
            .lpush(&key, serde_json::to_string(&entry)?)
            .await
            .context("redis lpush log")?;
        let _: () = conn
            .ltrim(&key, 0, self.list_cap - 1)
            .await
            .context("redis ltrim logs")?;
        if let Some(pid) = profile_id {
            let _: () = conn
                .sadd(format!("state:{user_id}:profiles"), pid)
                .await
                .context("redis sadd profile_index for log")?;
        }
        Ok(())
    }

    /// Persist the bot's mode label (e.g. "live" or "simulation") so the
    /// dashboard can render it accurately instead of guessing.
    pub async fn set_mode(&self, user_id: &str, mode: &str) -> Result<()> {
        let mut conn = self.conn.clone();
        let key = format!("state:{user_id}:mode");
        let _: () = conn.set(&key, mode).await.context("redis set mode")?;
        Ok(())
    }

    /// Assemble the snapshot for one user. Returns `None` if no state has
    /// ever been written for that user.
    ///
    /// `profile_filter` scopes the two per-profile scroll-back lists
    /// (near-misses and activity log) to a single bot. The dashboard shows one
    /// bot at a time and discards the rest client-side, so without it a user
    /// with five bots paid five near-miss histories a second to render one.
    /// It also repairs a real loss of information: the merged log list is
    /// truncated to `list_cap` *after* every profile is folded in, so one
    /// chatty bot could evict the selected bot's lines entirely before the
    /// panel ever saw them. Pass `None` for the whole-account view.
    pub async fn read_snapshot(
        &self,
        user_id: &str,
        profile_filter: Option<&str>,
    ) -> Result<Option<SnapshotEntry>> {
        let mut conn = self.conn.clone();

        // The dashboard polls this once a second per open session, so the cost
        // that matters is round trips, not per-command work: issued one at a
        // time these ten reads paid ten sequential network hops before the
        // first byte reached the browser. They have no data dependency on each
        // other, so they go out as a single pipeline; only the per-profile
        // reads below have to wait, because their keys are built from the
        // profile ids this batch returns.
        let (
            status_raw,
            mode_raw,
            started_raw,
            mut log_entries,
            quote_map,
            balance_map,
            opps,
            execs,
            mut near_miss_raw,
            totals_map,
            held_raw,
            profile_ids,
        ): (
            Option<String>,
            Option<String>,
            Option<String>,
            Vec<String>,
            std::collections::HashMap<String, String>,
            std::collections::HashMap<String, String>,
            Vec<String>,
            Vec<String>,
            Vec<String>,
            std::collections::HashMap<String, i64>,
            Option<String>,
            Vec<String>,
        ) = redis::pipe()
            .get(format!("state:{user_id}:status"))
            .get(format!("state:{user_id}:mode"))
            .get(format!("state:{user_id}:started_at"))
            // Start with the legacy user-level list (older entries / no-profile
            // writes); each profile's own list is folded in below, mirroring
            // near-misses.
            .lrange(format!("state:{user_id}:logs"), 0, self.list_cap - 1)
            .hgetall(format!("state:{user_id}:quotes"))
            .hgetall(format!("state:{user_id}:balances"))
            .lrange(format!("state:{user_id}:opps"), 0, self.list_cap - 1)
            .lrange(format!("state:{user_id}:execs"), 0, self.list_cap - 1)
            // Near-misses are stored per-profile (see `record_near_miss`). This
            // is the legacy user-level list (older entries / no-profile
            // writes); each profile's list is folded in below.
            .lrange(format!("state:{user_id}:nearmiss"), 0, NEAR_MISS_CAP - 1)
            .hgetall(format!("state:{user_id}:totals"))
            .get(format!("state:{user_id}:held"))
            .smembers(format!("state:{user_id}:profiles"))
            .query_async(&mut conn)
            .await
            .context("redis pipeline snapshot")?;

        let held_positions: Vec<HeldPositionEntry> = held_raw
            .and_then(|raw| serde_json::from_str(&raw).ok())
            .unwrap_or_default();

        // Three reads per profile, previously serialised into 3N round trips
        // for a user with N bots. Order is fixed (totals, near-misses, logs per
        // profile, in `profile_ids` order) so the replies can be walked back
        // out in the same shape.
        //
        // Totals are read for every profile whatever the filter: they are a
        // handful of counters each and the bot list renders all of them. Only
        // the two unbounded scroll-back lists are scoped.
        let mut risk: std::collections::HashMap<String, crate::risk::RiskSnapshot> =
            std::collections::HashMap::new();
        let mut profile_totals: std::collections::HashMap<String, Totals> =
            std::collections::HashMap::new();
        if !profile_ids.is_empty() {
            // A filter that matches no known bot would scope every scroll-back
            // list down to nothing and render as an empty dashboard - a silent,
            // and near-undiagnosable, failure if the caller's notion of a
            // profile id ever drifts from the one the bot journals under. Fall
            // back to the unfiltered read instead: a busier panel is a far
            // better failure than a blank one.
            let profile_filter =
                profile_filter.filter(|filter| profile_ids.iter().any(|known| known == filter));
            let wanted = |profile_id: &String| {
                profile_filter.is_none_or(|filter| filter == profile_id.as_str())
            };
            let mut profile_pipe = redis::pipe();
            for profile_id in &profile_ids {
                profile_pipe
                    .hgetall(format!("state:{user_id}:profile:{profile_id}:totals"))
                    // Small, and the bot list shows every bot's halt state.
                    .get(format!("state:{user_id}:profile:{profile_id}:risk"));
                if wanted(profile_id) {
                    profile_pipe
                        // Each bot keeps its own `NEAR_MISS_CAP` history, so a
                        // busy bot can't crowd another out.
                        .lrange(
                            format!("state:{user_id}:profile:{profile_id}:nearmiss"),
                            0,
                            NEAR_MISS_CAP - 1,
                        )
                        .lrange(
                            format!("state:{user_id}:profile:{profile_id}:logs"),
                            0,
                            self.list_cap - 1,
                        );
                }
            }
            let replies: Vec<redis::Value> = profile_pipe
                .query_async(&mut conn)
                .await
                .context("redis pipeline profile snapshot")?;

            // A filtered request queues two replies for most profiles and four
            // for the selected one, so the cursor advances by what was actually
            // asked for rather than a fixed stride.
            let mut cursor = 0usize;
            for profile_id in &profile_ids {
                let Some(totals_reply) = replies.get(cursor) else {
                    break;
                };
                cursor += 1;
                let map: std::collections::HashMap<String, i64> =
                    redis::FromRedisValue::from_redis_value(totals_reply)
                        .context("redis hgetall profile totals")?;
                profile_totals.insert(
                    profile_id.clone(),
                    Totals {
                        opportunities_detected: map
                            .get("opportunities_detected")
                            .copied()
                            .unwrap_or(0) as u64,
                        execution_attempts: map.get("execution_attempts").copied().unwrap_or(0)
                            as u64,
                        execution_successes: map.get("execution_successes").copied().unwrap_or(0)
                            as u64,
                        hedged_failures: map.get("hedged_failures").copied().unwrap_or(0) as u64,
                        hard_failures: map.get("hard_failures").copied().unwrap_or(0) as u64,
                    },
                );
                if let Some(reply) = replies.get(cursor) {
                    let raw: Option<String> =
                        redis::FromRedisValue::from_redis_value(reply).unwrap_or(None);
                    if let Some(snapshot) = raw.and_then(|raw| serde_json::from_str(&raw).ok()) {
                        risk.insert(profile_id.clone(), snapshot);
                    }
                }
                cursor += 1;
                if !wanted(profile_id) {
                    continue;
                }
                if let Some(reply) = replies.get(cursor) {
                    let profile_misses: Vec<String> =
                        redis::FromRedisValue::from_redis_value(reply)
                            .context("redis lrange profile nearmiss")?;
                    near_miss_raw.extend(profile_misses);
                }
                cursor += 1;
                if let Some(reply) = replies.get(cursor) {
                    let profile_logs: Vec<String> = redis::FromRedisValue::from_redis_value(reply)
                        .context("redis lrange profile logs")?;
                    log_entries.extend(profile_logs);
                }
                cursor += 1;
            }
        }

        if status_raw.is_none()
            && quote_map.is_empty()
            && balance_map.is_empty()
            && opps.is_empty()
            && execs.is_empty()
            && totals_map.is_empty()
            && started_raw.is_none()
            && log_entries.is_empty()
        {
            return Ok(None);
        }

        let (status_str, status_updated_at) = match status_raw {
            Some(raw) => match serde_json::from_str::<Value>(&raw) {
                Ok(value) => (
                    value
                        .get("status")
                        .and_then(Value::as_str)
                        .unwrap_or("unknown")
                        .to_string(),
                    value
                        .get("updated_at")
                        .and_then(Value::as_str)
                        .and_then(|s| DateTime::parse_from_rfc3339(s).ok())
                        .map(|dt| dt.with_timezone(&Utc))
                        .unwrap_or_else(Utc::now),
                ),
                Err(_) => ("running".to_string(), Utc::now()),
            },
            None => ("running".to_string(), Utc::now()),
        };

        let quotes: Vec<QuoteEntry> = quote_map
            .into_values()
            .filter_map(|raw| serde_json::from_str::<QuoteEntry>(&raw).ok())
            .collect();
        let exchanges: Vec<ExchangeBalanceEntry> = balance_map
            .into_values()
            .filter_map(|raw| serde_json::from_str::<ExchangeBalanceEntry>(&raw).ok())
            .collect();
        let opportunities: Vec<OpportunityEntry> = opps
            .into_iter()
            .filter_map(|raw| serde_json::from_str::<OpportunityEntry>(&raw).ok())
            .collect();
        let executions: Vec<ExecutionEntry> = execs
            .into_iter()
            .filter_map(|raw| serde_json::from_str::<ExecutionEntry>(&raw).ok())
            .collect();
        let near_misses: Vec<NearMissEntry> = near_miss_raw
            .into_iter()
            .filter_map(|raw| serde_json::from_str::<NearMissEntry>(&raw).ok())
            .collect();
        let mut logs: Vec<LogEntry> = log_entries
            .into_iter()
            .filter_map(|raw| serde_json::from_str::<LogEntry>(&raw).ok())
            .collect();
        // Each source list is newest-first on its own, but concatenating the
        // legacy user-level list with the per-profile ones does not preserve
        // that across the whole vector - and the dashboard reverses the array
        // wholesale to read chronologically. Restore the contract explicitly.
        logs.sort_by(|left, right| right.timestamp.cmp(&left.timestamp));
        logs.truncate(self.list_cap.max(0) as usize);
        let started_at = started_raw
            .and_then(|raw| DateTime::parse_from_rfc3339(&raw).ok())
            .map(|dt| dt.with_timezone(&Utc));

        // The dashboard's "updated at" should reflect the freshest signal we
        // have, not just the last status flip. Take the max of every dated
        // event so users see whether the feed is actually live.
        let latest_quote = quotes.iter().map(|q| q.observed_at).max();
        let latest_opp = opportunities.iter().map(|o| o.detected_at).max();
        let latest_exec = executions.iter().map(|e| e.recorded_at).max();
        let updated_at = [
            Some(status_updated_at),
            latest_quote,
            latest_opp,
            latest_exec,
        ]
        .into_iter()
        .flatten()
        .max()
        .unwrap_or(status_updated_at);

        Ok(Some(SnapshotEntry {
            // Mode is set explicitly by the bot at startup (`set_mode`). Fall
            // back to "live" for callers that haven't been migrated yet.
            mode: mode_raw.unwrap_or_else(|| "live".to_string()),
            status: status_str,
            started_at,
            updated_at,
            quotes,
            exchanges,
            opportunities,
            executions,
            logs,
            held_positions,
            near_misses,
            risk,
            profile_totals,
            totals: Totals {
                opportunities_detected: totals_map
                    .get("opportunities_detected")
                    .copied()
                    .unwrap_or(0) as u64,
                execution_attempts: totals_map.get("execution_attempts").copied().unwrap_or(0)
                    as u64,
                execution_successes: totals_map.get("execution_successes").copied().unwrap_or(0)
                    as u64,
                hedged_failures: totals_map.get("hedged_failures").copied().unwrap_or(0) as u64,
                hard_failures: totals_map.get("hard_failures").copied().unwrap_or(0) as u64,
            },
        }))
    }
}
