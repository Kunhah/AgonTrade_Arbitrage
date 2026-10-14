use std::collections::HashMap;
use std::sync::Mutex;
use std::time::{Duration, Instant};

use chrono::{DateTime, Datelike, NaiveDate, Utc};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use serde::{Deserialize, Serialize};

use crate::domain::{
    ArbOpportunity, ExchangeId, ExecutionFeedback, ExecutionStatus, PathKey, Symbol,
};

/// Pre-trade risk limits. A zero value means "no limit" for that field, so
/// an unconfigured profile keeps today's behavior. Limits are denominated in
/// the quote currency (typically USDT) - the controller treats `buy_price *
/// quantity` as the trade's USD-equivalent notional.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RiskConfig {
    /// Maximum notional per single arb pair attempt. 0 = no limit.
    #[serde(default)]
    pub max_trade_usd: Decimal,
    /// Stop placing new trades once today's realized losses (negative
    /// realized edge) reach this. 0 = no limit. Resets at UTC midnight.
    #[serde(default)]
    pub daily_loss_limit_usd: Decimal,
    /// Hard cap on cumulative notional held in a single symbol. 0 = no
    /// limit. Counts held inventory as well as in-flight trades.
    #[serde(default)]
    pub max_open_notional_usd_per_symbol: Decimal,
    /// Hard cap on gross notional across every symbol: in-flight trades plus
    /// held inventory. 0 = no limit. The per-symbol cap alone lets a bot with
    /// 100 pairs carry 100x that cap at once.
    #[serde(default)]
    pub max_total_open_notional_usd: Decimal,
    /// Cap on notional exposed to any one venue (both legs count against
    /// their venue, held inventory against the venue it sits on). 0 = no
    /// limit. This is counterparty risk: a venue that halts withdrawals takes
    /// everything parked on it, whatever the symbol mix.
    #[serde(default)]
    pub max_open_notional_usd_per_venue: Decimal,
    /// Halt new trades after this many losing outcomes in a row. 0 = off.
    /// A losing outcome is a settled trade (filled, hedged, or a held exit)
    /// with negative realized P&L; a winner resets the count, and misses that
    /// risked nothing (skips, pre-flight aborts, rejections) leave it alone.
    #[serde(default)]
    pub max_consecutive_losses: u32,
    /// How long the loss-streak halt lasts. 0 = until the UTC day rolls.
    #[serde(default)]
    pub loss_streak_cooldown_secs: u64,
    /// Halt new trades once today's realized P&L has fallen this far below
    /// today's high-water mark. 0 = off. The daily loss limit only fires once
    /// the day is net negative; this one also protects a day's gains from
    /// being handed back.
    #[serde(default)]
    pub max_intraday_drawdown_usd: Decimal,
    /// Pause a single route (symbol + buy venue + sell venue) for this long
    /// after it books a loss or legs out into a hedge. 0 = off. A route that
    /// just lost usually has a stale book or a slow venue behind it, and the
    /// next opportunity on it is the same trade again.
    #[serde(default)]
    pub route_cooldown_secs: u64,
    /// Operator kill-switch. When true, no new orders go out regardless of
    /// other limits.
    #[serde(default)]
    pub kill_switch: bool,
}

impl Default for RiskConfig {
    fn default() -> Self {
        Self {
            max_trade_usd: Decimal::ZERO,
            daily_loss_limit_usd: Decimal::ZERO,
            max_open_notional_usd_per_symbol: Decimal::ZERO,
            max_total_open_notional_usd: Decimal::ZERO,
            max_open_notional_usd_per_venue: Decimal::ZERO,
            max_consecutive_losses: 0,
            loss_streak_cooldown_secs: 0,
            max_intraday_drawdown_usd: Decimal::ZERO,
            route_cooldown_secs: 0,
            kill_switch: false,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum RiskRejection {
    KillSwitch,
    TradeNotionalExceedsLimit,
    DailyLossLimitReached,
    SymbolNotionalCapReached,
    TotalNotionalCapReached,
    VenueNotionalCapReached,
    LossStreakHalt,
    IntradayDrawdownHalt,
    RouteCooldown,
}

impl RiskRejection {
    pub fn as_str(&self) -> &'static str {
        match self {
            RiskRejection::KillSwitch => "kill_switch",
            RiskRejection::TradeNotionalExceedsLimit => "trade_notional_limit",
            RiskRejection::DailyLossLimitReached => "daily_loss_limit",
            RiskRejection::SymbolNotionalCapReached => "symbol_notional_cap",
            RiskRejection::TotalNotionalCapReached => "total_notional_cap",
            RiskRejection::VenueNotionalCapReached => "venue_notional_cap",
            RiskRejection::LossStreakHalt => "loss_streak_halt",
            RiskRejection::IntradayDrawdownHalt => "intraday_drawdown_halt",
            RiskRejection::RouteCooldown => "route_cooldown",
        }
    }

    /// Whether this rejection stops the whole bot rather than one trade or
    /// route. The dashboard shows these as a halt banner instead of a row.
    pub fn is_bot_wide(&self) -> bool {
        matches!(
            self,
            RiskRejection::KillSwitch
                | RiskRejection::DailyLossLimitReached
                | RiskRejection::LossStreakHalt
                | RiskRejection::IntradayDrawdownHalt
        )
    }
}

/// Notional sitting in held inventory (bought, not yet sold). The execution
/// engine owns the held queue, so it hands the controller a fresh tally on
/// each reservation; without it a bot running the hold strategy could carry
/// unlimited directional inventory while every cap reads zero.
#[derive(Debug, Clone, Default)]
pub struct HeldExposure {
    pub by_symbol: HashMap<Symbol, Decimal>,
    pub by_venue: HashMap<ExchangeId, Decimal>,
}

impl HeldExposure {
    pub fn add(&mut self, symbol: &Symbol, venue: &ExchangeId, notional: Decimal) {
        *self.by_symbol.entry(symbol.clone()).or_default() += notional;
        *self.by_venue.entry(venue.clone()).or_default() += notional;
    }

    pub fn total(&self) -> Decimal {
        self.by_symbol.values().copied().sum()
    }
}

#[derive(Debug)]
struct RiskState {
    /// UTC date the running loss applies to. When the wall clock crosses
    /// midnight UTC, the per-day counters below reset.
    pnl_anchor: NaiveDate,
    realized_pnl_today: Decimal,
    /// Today's high-water mark of `realized_pnl_today`, never below zero.
    peak_pnl_today: Decimal,
    /// Best-effort tally of in-flight notional per symbol (incremented at
    /// reservation, decremented when execution completes).
    open_notional: HashMap<Symbol, Decimal>,
    /// Same reservations, counted against each leg's venue.
    open_venue_notional: HashMap<ExchangeId, Decimal>,
    /// Held inventory as of the last reservation, kept for the snapshot.
    held: HeldExposure,
    consecutive_losses: u32,
    /// Set when the loss streak trips. `None` inside means "until the day
    /// rolls" (cooldown 0).
    streak_halt: Option<Option<Instant>>,
    route_cooldowns: HashMap<PathKey, Instant>,
    trades_today: u64,
    wins_today: u64,
    losses_today: u64,
    rejections_today: HashMap<RiskRejection, u64>,
    last_rejection: Option<(RiskRejection, DateTime<Utc>)>,
}

#[derive(Debug)]
pub struct RiskController {
    config: RiskConfig,
    state: Mutex<RiskState>,
}

impl RiskController {
    pub fn new(config: RiskConfig) -> Self {
        Self {
            config,
            state: Mutex::new(RiskState {
                pnl_anchor: Utc::now().date_naive(),
                realized_pnl_today: Decimal::ZERO,
                peak_pnl_today: Decimal::ZERO,
                open_notional: HashMap::new(),
                open_venue_notional: HashMap::new(),
                held: HeldExposure::default(),
                consecutive_losses: 0,
                streak_halt: None,
                route_cooldowns: HashMap::new(),
                trades_today: 0,
                wins_today: 0,
                losses_today: 0,
                rejections_today: HashMap::new(),
                last_rejection: None,
            }),
        }
    }

    pub fn config(&self) -> &RiskConfig {
        &self.config
    }

    /// Pre-trade check with no held inventory. See [`Self::try_reserve_with`].
    pub fn try_reserve(&self, opportunity: &ArbOpportunity) -> Result<Reservation, RiskRejection> {
        self.try_reserve_with(opportunity, HeldExposure::default())
    }

    /// Pre-trade check. Reserves the notional on success so concurrent
    /// callers see the updated `open_notional`. Caller is responsible for
    /// invoking `record_outcome` to release the reservation.
    pub fn try_reserve_with(
        &self,
        opportunity: &ArbOpportunity,
        held: HeldExposure,
    ) -> Result<Reservation, RiskRejection> {
        self.try_reserve_at(opportunity, held, Instant::now())
    }

    fn try_reserve_at(
        &self,
        opportunity: &ArbOpportunity,
        held: HeldExposure,
        now: Instant,
    ) -> Result<Reservation, RiskRejection> {
        let mut state = self.state.lock().expect("risk state mutex poisoned");
        roll_day_if_needed(&mut state);
        state.held = held;
        let verdict = self.check(&mut state, opportunity, now);
        match verdict {
            Ok(notional) => {
                *state
                    .open_notional
                    .entry(opportunity.symbol.clone())
                    .or_insert(Decimal::ZERO) += notional;
                for venue in leg_venues(opportunity) {
                    *state.open_venue_notional.entry(venue.clone()).or_default() += notional;
                }
                Ok(Reservation {
                    symbol: opportunity.symbol.clone(),
                    buy_exchange: opportunity.buy_exchange.clone(),
                    sell_exchange: opportunity.sell_exchange.clone(),
                    notional,
                })
            }
            Err(rejection) => {
                *state.rejections_today.entry(rejection).or_default() += 1;
                state.last_rejection = Some((rejection, Utc::now()));
                Err(rejection)
            }
        }
    }

    /// Every limit, cheapest and broadest first. Returns the trade's notional.
    fn check(
        &self,
        state: &mut RiskState,
        opportunity: &ArbOpportunity,
        now: Instant,
    ) -> Result<Decimal, RiskRejection> {
        let config = &self.config;
        if config.kill_switch {
            return Err(RiskRejection::KillSwitch);
        }

        let notional = trade_notional(opportunity);
        if is_set(config.max_trade_usd) && notional > config.max_trade_usd {
            return Err(RiskRejection::TradeNotionalExceedsLimit);
        }

        if is_set(config.daily_loss_limit_usd)
            && state.realized_pnl_today.is_sign_negative()
            && state.realized_pnl_today.abs() >= config.daily_loss_limit_usd
        {
            return Err(RiskRejection::DailyLossLimitReached);
        }

        if is_set(config.max_intraday_drawdown_usd)
            && state.peak_pnl_today - state.realized_pnl_today >= config.max_intraday_drawdown_usd
        {
            return Err(RiskRejection::IntradayDrawdownHalt);
        }

        match state.streak_halt {
            Some(None) => return Err(RiskRejection::LossStreakHalt),
            Some(Some(until)) if now < until => return Err(RiskRejection::LossStreakHalt),
            Some(Some(_)) => {
                // Cooldown served: give the bot a fresh streak rather than
                // re-halting on the very next loss.
                state.streak_halt = None;
                state.consecutive_losses = 0;
            }
            None => {}
        }

        let path = path_of(opportunity);
        match state.route_cooldowns.get(&path) {
            Some(until) if now < *until => return Err(RiskRejection::RouteCooldown),
            Some(_) => {
                state.route_cooldowns.remove(&path);
            }
            None => {}
        }

        if is_set(config.max_open_notional_usd_per_symbol) {
            let current = state
                .open_notional
                .get(&opportunity.symbol)
                .copied()
                .unwrap_or_default()
                + state
                    .held
                    .by_symbol
                    .get(&opportunity.symbol)
                    .copied()
                    .unwrap_or_default();
            if current + notional > config.max_open_notional_usd_per_symbol {
                return Err(RiskRejection::SymbolNotionalCapReached);
            }
        }

        if is_set(config.max_total_open_notional_usd) {
            let current =
                state.open_notional.values().copied().sum::<Decimal>() + state.held.total();
            if current + notional > config.max_total_open_notional_usd {
                return Err(RiskRejection::TotalNotionalCapReached);
            }
        }

        if is_set(config.max_open_notional_usd_per_venue) {
            for venue in leg_venues(opportunity) {
                let current = state
                    .open_venue_notional
                    .get(venue)
                    .copied()
                    .unwrap_or_default()
                    + state.held.by_venue.get(venue).copied().unwrap_or_default();
                if current + notional > config.max_open_notional_usd_per_venue {
                    return Err(RiskRejection::VenueNotionalCapReached);
                }
            }
        }

        Ok(notional)
    }

    /// Update PnL and release reserved notional once an execution settles.
    pub fn record_outcome(&self, reservation: Reservation, feedback: &ExecutionFeedback) {
        self.record_outcome_at(reservation, feedback, Instant::now());
    }

    fn record_outcome_at(
        &self,
        reservation: Reservation,
        feedback: &ExecutionFeedback,
        now: Instant,
    ) {
        let mut state = self.state.lock().expect("risk state mutex poisoned");
        roll_day_if_needed(&mut state);

        release(
            &mut state.open_notional,
            &reservation.symbol,
            reservation.notional,
        );
        let mut venues = vec![&reservation.buy_exchange];
        if reservation.sell_exchange != reservation.buy_exchange {
            venues.push(&reservation.sell_exchange);
        }
        for venue in venues {
            release(&mut state.open_venue_notional, venue, reservation.notional);
        }

        let realized = realized_usd(feedback, reservation.notional);
        let settled = matches!(
            feedback.status,
            ExecutionStatus::Success
                | ExecutionStatus::BuyOnlyHedged
                | ExecutionStatus::SellOnlyHedged
        );
        if settled {
            self.book(&mut state, realized, now);
        }

        // A route that legged out is suspect even when the hedge happened to
        // come back flat: the second leg missed, and the next attempt meets
        // the same book.
        let legged = matches!(
            feedback.status,
            ExecutionStatus::BuyOnlyHedged
                | ExecutionStatus::SellOnlyHedged
                | ExecutionStatus::BuyOnlyHeld
        );
        if self.config.route_cooldown_secs > 0 && (legged || (settled && realized < Decimal::ZERO))
        {
            let path = PathKey {
                symbol: reservation.symbol.clone(),
                buy_exchange: reservation.buy_exchange.clone(),
                sell_exchange: reservation.sell_exchange.clone(),
            };
            state.route_cooldowns.insert(
                path,
                now + Duration::from_secs(self.config.route_cooldown_secs),
            );
        }
    }

    /// Book P&L realized outside a reserved trade - a held position sold by
    /// the resell loop, including stop-loss and max-age exits. Without this
    /// the daily loss limit never saw the hold strategy's losses at all.
    pub fn record_realized(&self, pnl_usd: Decimal) {
        let mut state = self.state.lock().expect("risk state mutex poisoned");
        roll_day_if_needed(&mut state);
        self.book(&mut state, pnl_usd, Instant::now());
    }

    fn book(&self, state: &mut RiskState, pnl: Decimal, now: Instant) {
        state.realized_pnl_today += pnl;
        if state.realized_pnl_today > state.peak_pnl_today {
            state.peak_pnl_today = state.realized_pnl_today;
        }
        state.trades_today += 1;
        if pnl < Decimal::ZERO {
            state.losses_today += 1;
            state.consecutive_losses += 1;
            if self.config.max_consecutive_losses > 0
                && state.consecutive_losses >= self.config.max_consecutive_losses
                && state.streak_halt.is_none()
            {
                state.streak_halt = Some(
                    (self.config.loss_streak_cooldown_secs > 0)
                        .then(|| now + Duration::from_secs(self.config.loss_streak_cooldown_secs)),
                );
            }
        } else if pnl > Decimal::ZERO {
            state.wins_today += 1;
            state.consecutive_losses = 0;
        }
    }

    /// Point-in-time view of every limit and how close the bot is to it, for
    /// the dashboard. Cheap: one lock, no I/O.
    pub fn snapshot(&self) -> RiskSnapshot {
        let mut state = self.state.lock().expect("risk state mutex poisoned");
        roll_day_if_needed(&mut state);
        let now = Instant::now();
        let config = &self.config;

        let in_flight_total: Decimal = state.open_notional.values().copied().sum();
        let held_total = state.held.total();
        let drawdown = state.peak_pnl_today - state.realized_pnl_today;

        let mut by_symbol: HashMap<String, Decimal> = HashMap::new();
        for (symbol, value) in state
            .open_notional
            .iter()
            .chain(state.held.by_symbol.iter())
        {
            *by_symbol.entry(symbol.0.clone()).or_default() += *value;
        }
        let mut by_venue: HashMap<String, Decimal> = HashMap::new();
        for (venue, value) in state
            .open_venue_notional
            .iter()
            .chain(state.held.by_venue.iter())
        {
            *by_venue.entry(venue.0.clone()).or_default() += *value;
        }
        let largest = |map: &HashMap<String, Decimal>| {
            map.iter()
                .max_by(|a, b| a.1.cmp(b.1))
                .map(|(key, value)| (key.clone(), *value))
        };
        let top_symbol = largest(&by_symbol);
        let top_venue = largest(&by_venue);

        let streak_remaining = match state.streak_halt {
            Some(Some(until)) => Some(until.saturating_duration_since(now).as_secs()),
            _ => None,
        };
        let streak_active = match state.streak_halt {
            Some(None) => true,
            Some(Some(until)) => now < until,
            None => false,
        };

        let mut limits = vec![
            LimitUsage::usd(
                "daily_loss_limit",
                "Daily realized loss",
                (-state.realized_pnl_today).max(Decimal::ZERO),
                config.daily_loss_limit_usd,
                None,
            ),
            LimitUsage::usd(
                "intraday_drawdown",
                "Drawdown from today's peak",
                drawdown,
                config.max_intraday_drawdown_usd,
                None,
            ),
            LimitUsage::usd(
                "total_notional",
                "Gross open notional (in flight + held)",
                in_flight_total + held_total,
                config.max_total_open_notional_usd,
                None,
            ),
            LimitUsage::usd(
                "symbol_notional",
                "Largest single-symbol exposure",
                top_symbol.as_ref().map(|t| t.1).unwrap_or_default(),
                config.max_open_notional_usd_per_symbol,
                top_symbol.map(|t| t.0),
            ),
            LimitUsage::usd(
                "venue_notional",
                "Largest single-venue exposure",
                top_venue.as_ref().map(|t| t.1).unwrap_or_default(),
                config.max_open_notional_usd_per_venue,
                top_venue.map(|t| t.0),
            ),
            LimitUsage {
                key: "loss_streak".into(),
                label: "Consecutive losing trades".into(),
                used: Decimal::from(state.consecutive_losses),
                limit: Decimal::from(config.max_consecutive_losses),
                unit: "trades".into(),
                utilization_pct: utilization(
                    Decimal::from(state.consecutive_losses),
                    Decimal::from(config.max_consecutive_losses),
                ),
                detail: None,
            },
        ];
        limits.retain(|limit| limit.limit > Decimal::ZERO || limit.used > Decimal::ZERO);

        let halt = if config.kill_switch {
            Some(HaltStatus {
                reason: RiskRejection::KillSwitch.as_str().into(),
                resumes_in_secs: None,
            })
        } else if is_set(config.daily_loss_limit_usd)
            && state.realized_pnl_today.is_sign_negative()
            && state.realized_pnl_today.abs() >= config.daily_loss_limit_usd
        {
            Some(HaltStatus {
                reason: RiskRejection::DailyLossLimitReached.as_str().into(),
                resumes_in_secs: Some(secs_to_utc_midnight()),
            })
        } else if is_set(config.max_intraday_drawdown_usd)
            && drawdown >= config.max_intraday_drawdown_usd
        {
            Some(HaltStatus {
                reason: RiskRejection::IntradayDrawdownHalt.as_str().into(),
                resumes_in_secs: Some(secs_to_utc_midnight()),
            })
        } else if streak_active {
            Some(HaltStatus {
                reason: RiskRejection::LossStreakHalt.as_str().into(),
                resumes_in_secs: Some(streak_remaining.unwrap_or_else(secs_to_utc_midnight)),
            })
        } else {
            None
        };

        let mut cooling_routes: Vec<RouteCooldownEntry> = state
            .route_cooldowns
            .iter()
            .filter(|(_, until)| now < **until)
            .map(|(path, until)| RouteCooldownEntry {
                symbol: path.symbol.0.clone(),
                buy_exchange: path.buy_exchange.0.clone(),
                sell_exchange: path.sell_exchange.0.clone(),
                remaining_secs: until.saturating_duration_since(now).as_secs(),
            })
            .collect();
        cooling_routes.sort_by(|a, b| b.remaining_secs.cmp(&a.remaining_secs));

        let mut rejections_today: Vec<(String, u64)> = state
            .rejections_today
            .iter()
            .map(|(reason, count)| (reason.as_str().to_string(), *count))
            .collect();
        rejections_today.sort_by(|a, b| b.1.cmp(&a.1));

        let sorted = |map: HashMap<String, Decimal>| {
            let mut rows: Vec<ExposureEntry> = map
                .into_iter()
                .filter(|(_, value)| *value > Decimal::ZERO)
                .map(|(key, notional_usd)| ExposureEntry { key, notional_usd })
                .collect();
            rows.sort_by(|a, b| b.notional_usd.cmp(&a.notional_usd));
            rows
        };

        RiskSnapshot {
            generated_at: Utc::now(),
            halt,
            realized_pnl_today_usd: state.realized_pnl_today,
            peak_pnl_today_usd: state.peak_pnl_today,
            drawdown_from_peak_usd: drawdown,
            trades_today: state.trades_today,
            wins_today: state.wins_today,
            losses_today: state.losses_today,
            consecutive_losses: state.consecutive_losses,
            in_flight_notional_usd: in_flight_total,
            held_notional_usd: held_total,
            limits,
            exposure_by_symbol: sorted(by_symbol),
            exposure_by_venue: sorted(by_venue),
            cooling_routes,
            rejections_today,
            last_rejection: state
                .last_rejection
                .map(|(reason, at)| (reason.as_str().to_string(), at)),
            config: config.clone(),
        }
    }
}

/// Token returned by `try_reserve`. Holding it represents an in-flight
/// notional reservation which `record_outcome` releases.
#[derive(Debug, Clone)]
pub struct Reservation {
    symbol: Symbol,
    buy_exchange: ExchangeId,
    sell_exchange: ExchangeId,
    notional: Decimal,
}

/// What the dashboard shows for one bot's risk state.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RiskSnapshot {
    pub generated_at: DateTime<Utc>,
    /// Set when the whole bot is refusing new trades.
    pub halt: Option<HaltStatus>,
    pub realized_pnl_today_usd: Decimal,
    pub peak_pnl_today_usd: Decimal,
    pub drawdown_from_peak_usd: Decimal,
    pub trades_today: u64,
    pub wins_today: u64,
    pub losses_today: u64,
    pub consecutive_losses: u32,
    pub in_flight_notional_usd: Decimal,
    pub held_notional_usd: Decimal,
    /// Configured limits (and any unconfigured one already carrying load),
    /// each with how much of it is used.
    pub limits: Vec<LimitUsage>,
    pub exposure_by_symbol: Vec<ExposureEntry>,
    pub exposure_by_venue: Vec<ExposureEntry>,
    pub cooling_routes: Vec<RouteCooldownEntry>,
    /// Rejection reason -> count since UTC midnight, most frequent first.
    pub rejections_today: Vec<(String, u64)>,
    pub last_rejection: Option<(String, DateTime<Utc>)>,
    pub config: RiskConfig,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HaltStatus {
    pub reason: String,
    /// Seconds until trading resumes on its own. `None` = needs the operator.
    pub resumes_in_secs: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LimitUsage {
    pub key: String,
    pub label: String,
    pub used: Decimal,
    /// 0 = not configured.
    pub limit: Decimal,
    pub unit: String,
    /// `used / limit * 100`, `None` when the limit is off.
    pub utilization_pct: Option<Decimal>,
    /// What `used` refers to, e.g. the symbol or venue carrying the most.
    pub detail: Option<String>,
}

impl LimitUsage {
    fn usd(
        key: &'static str,
        label: &'static str,
        used: Decimal,
        limit: Decimal,
        detail: Option<String>,
    ) -> Self {
        Self {
            key: key.into(),
            label: label.into(),
            used,
            limit,
            unit: "usd".into(),
            utilization_pct: utilization(used, limit),
            detail,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ExposureEntry {
    pub key: String,
    pub notional_usd: Decimal,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RouteCooldownEntry {
    pub symbol: String,
    pub buy_exchange: String,
    pub sell_exchange: String,
    pub remaining_secs: u64,
}

fn utilization(used: Decimal, limit: Decimal) -> Option<Decimal> {
    is_set(limit).then(|| (used / limit * dec!(100)).round_dp(1))
}

fn secs_to_utc_midnight() -> u64 {
    let now = Utc::now();
    let tomorrow = (now.date_naive() + chrono::Days::new(1))
        .and_hms_opt(0, 0, 0)
        .expect("midnight is a valid time")
        .and_utc();
    (tomorrow - now).num_seconds().max(0) as u64
}

fn leg_venues(opportunity: &ArbOpportunity) -> Vec<&ExchangeId> {
    if opportunity.buy_exchange == opportunity.sell_exchange {
        vec![&opportunity.buy_exchange]
    } else {
        vec![&opportunity.buy_exchange, &opportunity.sell_exchange]
    }
}

fn path_of(opportunity: &ArbOpportunity) -> PathKey {
    PathKey {
        symbol: opportunity.symbol.clone(),
        buy_exchange: opportunity.buy_exchange.clone(),
        sell_exchange: opportunity.sell_exchange.clone(),
    }
}

fn release<K: std::hash::Hash + Eq>(map: &mut HashMap<K, Decimal>, key: &K, notional: Decimal) {
    if let Some(slot) = map.get_mut(key) {
        *slot -= notional;
        if *slot <= Decimal::ZERO {
            map.remove(key);
        }
    }
}

fn trade_notional(opportunity: &ArbOpportunity) -> Decimal {
    opportunity.buy_price * opportunity.quantity
}

fn realized_usd(feedback: &ExecutionFeedback, notional: Decimal) -> Decimal {
    let edge_bps = feedback.realized_edge_bps.unwrap_or_default();
    // Prefer the actually-filled notional (executed buy price x filled qty) over
    // the reserved notional: an IOC buy can partially fill, and applying the
    // per-unit edge to the full reserved size would overstate the P&L. Fall back
    // to the reservation when the executed price isn't known.
    let filled_notional = match feedback.trade.buy_executed_price {
        Some(price) if price > Decimal::ZERO && feedback.trade.quantity > Decimal::ZERO => {
            price * feedback.trade.quantity
        }
        _ => notional,
    };
    let pnl = (filled_notional * edge_bps) / dec!(10000);
    match feedback.status {
        ExecutionStatus::Success
        | ExecutionStatus::BuyOnlyHedged
        | ExecutionStatus::SellOnlyHedged => pnl,
        // For hard failures the realized edge was None; treat it as zero rather than an
        // unbounded loss, since the hedged/buy_only/sell_only outcomes carry the real
        // number. Skipped and BuyOnlyHeld are zero-PnL here too: held inventory's PnL is
        // booked through `record_realized` when the resell loop sells it.
        ExecutionStatus::Failed | ExecutionStatus::Skipped | ExecutionStatus::BuyOnlyHeld => {
            Decimal::ZERO
        }
    }
}

/// A limit is active when positive; zero or negative means "off".
fn is_set(value: Decimal) -> bool {
    value > Decimal::ZERO
}

fn roll_day_if_needed(state: &mut RiskState) {
    let today = Utc::now().date_naive();
    if today != state.pnl_anchor {
        state.pnl_anchor = today;
        state.realized_pnl_today = Decimal::ZERO;
        state.peak_pnl_today = Decimal::ZERO;
        state.trades_today = 0;
        state.wins_today = 0;
        state.losses_today = 0;
        state.rejections_today.clear();
        // A streak halt with no cooldown lasts "until the day rolls".
        if matches!(state.streak_halt, Some(None)) {
            state.streak_halt = None;
            state.consecutive_losses = 0;
        }
    }
}

/// Returns true when the current UTC date is `day`. Helper for tests/logs.
pub fn is_today(day: DateTime<Utc>) -> bool {
    let now = Utc::now();
    now.year() == day.year() && now.ordinal() == day.ordinal()
}

/// Helper used by the runtime to decide whether any non-testnet exchange
/// will see real orders. Live mode should be off whenever every leg is
/// testnet - but operators can also force it off via env to disable real
/// execution globally.
#[derive(Debug, Clone, Copy)]
pub enum LiveModeDecision {
    /// All legs are in sandbox/testnet, live-mode toggle has no effect.
    AllTestnet,
    /// Profile is live, env permits, real orders allowed.
    LiveAllowed,
    /// Profile asked for live but env kill-switch is set, or profile is
    /// paper-mode while at least one leg points at production. Block.
    Blocked(&'static str),
}

pub fn evaluate_live_mode(profile_live: bool, any_production_leg: bool) -> LiveModeDecision {
    let env_allows_live = matches!(
        std::env::var("ARB_ALLOW_LIVE_MODE").as_deref(),
        Ok("1") | Ok("true") | Ok("TRUE") | Ok("yes")
    );

    if !any_production_leg {
        return LiveModeDecision::AllTestnet;
    }

    if !profile_live {
        return LiveModeDecision::Blocked(
            "profile mode is 'simulation' but at least one exchange is configured against production credentials; switch the profile to live or move the exchange to testnet",
        );
    }

    if !env_allows_live {
        return LiveModeDecision::Blocked(
            "ARB_ALLOW_LIVE_MODE is not set; the operator has not enabled real-money execution on this host",
        );
    }

    LiveModeDecision::LiveAllowed
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::domain::TradeDetails;

    fn dummy_opportunity(symbol: &str, price: Decimal, qty: Decimal) -> ArbOpportunity {
        ArbOpportunity {
            symbol: Symbol::new(symbol),
            buy_exchange: ExchangeId::new("a"),
            sell_exchange: ExchangeId::new("b"),
            buy_price: price,
            sell_price: price + dec!(1),
            quantity: qty,
            gross_spread_bps: dec!(10),
            net_edge_bps: dec!(8),
            buy_fee_bps: dec!(1),
            sell_fee_bps: dec!(1),
            gas_cost_bps: Decimal::ZERO,
            slippage_tolerance_bps: dec!(0),
            max_quote_age: std::time::Duration::from_secs(1),
            price_scale: 2,
            detected_at: Instant::now(),
            db_id: None,
            plan: crate::domain::ExecutionPlan::Taker,
        }
    }

    fn dummy_feedback(status: ExecutionStatus, realized_bps: Option<Decimal>) -> ExecutionFeedback {
        ExecutionFeedback {
            path: PathKey {
                symbol: Symbol::new("X"),
                buy_exchange: ExchangeId::new("a"),
                sell_exchange: ExchangeId::new("b"),
            },
            status,
            realized_edge_bps: realized_bps,
            trade: TradeDetails {
                opportunity_id: None,
                buy_price: dec!(0),
                sell_price: dec!(0),
                buy_executed_price: None,
                sell_executed_price: None,
                quantity: dec!(0),
                expected_edge_bps: dec!(0),
                buy_fee_bps: dec!(0),
                sell_fee_bps: dec!(0),
                failure_reason: None,
            },
        }
    }

    #[test]
    fn rejects_when_kill_switch_set() {
        let controller = RiskController::new(RiskConfig {
            kill_switch: true,
            ..RiskConfig::default()
        });
        let opp = dummy_opportunity("X", dec!(100), dec!(1));
        assert_eq!(
            controller.try_reserve(&opp).unwrap_err(),
            RiskRejection::KillSwitch
        );
    }

    #[test]
    fn rejects_oversized_trade() {
        let controller = RiskController::new(RiskConfig {
            max_trade_usd: dec!(50),
            ..RiskConfig::default()
        });
        let opp = dummy_opportunity("X", dec!(100), dec!(1));
        assert_eq!(
            controller.try_reserve(&opp).unwrap_err(),
            RiskRejection::TradeNotionalExceedsLimit
        );
    }

    #[test]
    fn caps_per_symbol_open_notional() {
        let controller = RiskController::new(RiskConfig {
            max_open_notional_usd_per_symbol: dec!(150),
            ..RiskConfig::default()
        });
        let opp = dummy_opportunity("X", dec!(100), dec!(1));
        let _first = controller.try_reserve(&opp).expect("first ok");
        assert_eq!(
            controller.try_reserve(&opp).unwrap_err(),
            RiskRejection::SymbolNotionalCapReached
        );
    }

    #[test]
    fn daily_loss_limit_blocks_after_realized_loss() {
        let controller = RiskController::new(RiskConfig {
            daily_loss_limit_usd: dec!(5),
            ..RiskConfig::default()
        });
        let opp = dummy_opportunity("X", dec!(100), dec!(1));
        let reservation = controller.try_reserve(&opp).expect("first ok");
        // Realized -10 bps on $100 = -$0.10; loop until we cross -5.
        for _ in 0..60 {
            controller.record_outcome(
                reservation.clone(),
                &dummy_feedback(ExecutionStatus::BuyOnlyHedged, Some(dec!(-10))),
            );
        }
        assert_eq!(
            controller.try_reserve(&opp).unwrap_err(),
            RiskRejection::DailyLossLimitReached
        );
    }

    #[test]
    fn live_mode_blocks_when_env_unset() {
        // SAFETY: tests run single-threaded by default; this mutates env.
        unsafe { std::env::remove_var("ARB_ALLOW_LIVE_MODE") };
        let decision = evaluate_live_mode(true, true);
        assert!(matches!(decision, LiveModeDecision::Blocked(_)));
    }

    #[test]
    fn live_mode_allows_with_env_and_profile() {
        unsafe { std::env::set_var("ARB_ALLOW_LIVE_MODE", "true") };
        let decision = evaluate_live_mode(true, true);
        unsafe { std::env::remove_var("ARB_ALLOW_LIVE_MODE") };
        assert!(matches!(decision, LiveModeDecision::LiveAllowed));
    }

    fn opportunity_on(symbol: &str, buy: &str, sell: &str, notional: Decimal) -> ArbOpportunity {
        let mut opp = dummy_opportunity(symbol, notional, dec!(1));
        opp.buy_exchange = ExchangeId::new(buy);
        opp.sell_exchange = ExchangeId::new(sell);
        opp
    }

    fn settled(realized_bps: Decimal) -> ExecutionFeedback {
        dummy_feedback(ExecutionStatus::Success, Some(realized_bps))
    }

    #[test]
    fn caps_gross_notional_across_symbols() {
        let controller = RiskController::new(RiskConfig {
            max_total_open_notional_usd: dec!(250),
            ..RiskConfig::default()
        });
        let _a = controller
            .try_reserve(&dummy_opportunity("A", dec!(100), dec!(1)))
            .expect("a");
        let _b = controller
            .try_reserve(&dummy_opportunity("B", dec!(100), dec!(1)))
            .expect("b");
        assert_eq!(
            controller
                .try_reserve(&dummy_opportunity("C", dec!(100), dec!(1)))
                .unwrap_err(),
            RiskRejection::TotalNotionalCapReached
        );
    }

    #[test]
    fn held_inventory_counts_against_symbol_and_total_caps() {
        let controller = RiskController::new(RiskConfig {
            max_open_notional_usd_per_symbol: dec!(150),
            ..RiskConfig::default()
        });
        let mut held = HeldExposure::default();
        held.add(&Symbol::new("X"), &ExchangeId::new("a"), dec!(100));
        assert_eq!(
            controller
                .try_reserve_with(&dummy_opportunity("X", dec!(100), dec!(1)), held.clone())
                .unwrap_err(),
            RiskRejection::SymbolNotionalCapReached
        );
        // A different symbol is unaffected by X's inventory.
        assert!(
            controller
                .try_reserve_with(&dummy_opportunity("Y", dec!(100), dec!(1)), held)
                .is_ok()
        );
    }

    #[test]
    fn caps_exposure_per_venue_on_both_legs() {
        let controller = RiskController::new(RiskConfig {
            max_open_notional_usd_per_venue: dec!(150),
            ..RiskConfig::default()
        });
        let _first = controller
            .try_reserve(&opportunity_on("A", "x", "y", dec!(100)))
            .expect("first");
        // Different symbol, but the sell leg lands on `y` again.
        assert_eq!(
            controller
                .try_reserve(&opportunity_on("B", "z", "y", dec!(100)))
                .unwrap_err(),
            RiskRejection::VenueNotionalCapReached
        );
        assert!(
            controller
                .try_reserve(&opportunity_on("B", "z", "w", dec!(100)))
                .is_ok()
        );
    }

    #[test]
    fn venue_exposure_is_released_on_settlement() {
        let controller = RiskController::new(RiskConfig {
            max_open_notional_usd_per_venue: dec!(150),
            ..RiskConfig::default()
        });
        let opp = opportunity_on("A", "x", "y", dec!(100));
        let reservation = controller.try_reserve(&opp).expect("first");
        controller.record_outcome(reservation, &settled(dec!(5)));
        assert!(
            controller.try_reserve(&opp).is_ok(),
            "settled notional must be released"
        );
    }

    #[test]
    fn loss_streak_halts_then_resumes_after_cooldown() {
        let controller = RiskController::new(RiskConfig {
            max_consecutive_losses: 3,
            loss_streak_cooldown_secs: 60,
            ..RiskConfig::default()
        });
        let opp = dummy_opportunity("X", dec!(100), dec!(1));
        let start = Instant::now();
        for _ in 0..3 {
            let reservation = controller
                .try_reserve_at(&opp, HeldExposure::default(), start)
                .expect("ok");
            controller.record_outcome_at(reservation, &settled(dec!(-10)), start);
        }
        assert_eq!(
            controller
                .try_reserve_at(&opp, HeldExposure::default(), start)
                .unwrap_err(),
            RiskRejection::LossStreakHalt
        );
        assert!(controller.snapshot().halt.is_some());
        let later = start + Duration::from_secs(61);
        assert!(
            controller
                .try_reserve_at(&opp, HeldExposure::default(), later)
                .is_ok()
        );
    }

    #[test]
    fn a_win_resets_the_loss_streak() {
        let controller = RiskController::new(RiskConfig {
            max_consecutive_losses: 2,
            ..RiskConfig::default()
        });
        let opp = dummy_opportunity("X", dec!(100), dec!(1));
        for realized in [dec!(-10), dec!(5), dec!(-10)] {
            let reservation = controller.try_reserve(&opp).expect("ok");
            controller.record_outcome(reservation, &settled(realized));
        }
        assert!(controller.try_reserve(&opp).is_ok());
        assert_eq!(controller.snapshot().consecutive_losses, 1);
    }

    #[test]
    fn misses_do_not_count_as_losses() {
        let controller = RiskController::new(RiskConfig {
            max_consecutive_losses: 1,
            ..RiskConfig::default()
        });
        let opp = dummy_opportunity("X", dec!(100), dec!(1));
        for status in [ExecutionStatus::Skipped, ExecutionStatus::Failed] {
            let reservation = controller.try_reserve(&opp).expect("ok");
            controller.record_outcome(reservation, &dummy_feedback(status, None));
        }
        assert!(controller.try_reserve(&opp).is_ok());
    }

    #[test]
    fn drawdown_from_peak_halts_even_while_the_day_is_green() {
        let controller = RiskController::new(RiskConfig {
            max_intraday_drawdown_usd: dec!(3),
            ..RiskConfig::default()
        });
        controller.record_realized(dec!(10));
        controller.record_realized(dec!(-2));
        assert!(
            controller
                .try_reserve(&dummy_opportunity("X", dec!(100), dec!(1)))
                .is_ok()
        );
        controller.record_realized(dec!(-1.5));
        assert_eq!(
            controller
                .try_reserve(&dummy_opportunity("Y", dec!(100), dec!(1)))
                .unwrap_err(),
            RiskRejection::IntradayDrawdownHalt
        );
        let snap = controller.snapshot();
        assert_eq!(snap.realized_pnl_today_usd, dec!(6.5));
        assert_eq!(snap.peak_pnl_today_usd, dec!(10));
    }

    #[test]
    fn held_exit_losses_count_toward_the_daily_limit() {
        let controller = RiskController::new(RiskConfig {
            daily_loss_limit_usd: dec!(5),
            ..RiskConfig::default()
        });
        controller.record_realized(dec!(-6));
        assert_eq!(
            controller
                .try_reserve(&dummy_opportunity("X", dec!(100), dec!(1)))
                .unwrap_err(),
            RiskRejection::DailyLossLimitReached
        );
    }

    #[test]
    fn a_legged_route_cools_down_without_blocking_others() {
        let controller = RiskController::new(RiskConfig {
            route_cooldown_secs: 30,
            ..RiskConfig::default()
        });
        let route = opportunity_on("A", "x", "y", dec!(100));
        let start = Instant::now();
        let reservation = controller
            .try_reserve_at(&route, HeldExposure::default(), start)
            .expect("ok");
        controller.record_outcome_at(
            reservation,
            &dummy_feedback(ExecutionStatus::BuyOnlyHedged, Some(dec!(1))),
            start,
        );
        assert_eq!(
            controller
                .try_reserve_at(&route, HeldExposure::default(), start)
                .unwrap_err(),
            RiskRejection::RouteCooldown
        );
        let reverse = opportunity_on("A", "y", "x", dec!(100));
        assert!(
            controller
                .try_reserve_at(&reverse, HeldExposure::default(), start)
                .is_ok()
        );
        let later = start + Duration::from_secs(31);
        assert!(
            controller
                .try_reserve_at(&route, HeldExposure::default(), later)
                .is_ok()
        );
    }

    #[test]
    fn snapshot_reports_utilization_and_rejections() {
        let controller = RiskController::new(RiskConfig {
            max_total_open_notional_usd: dec!(200),
            ..RiskConfig::default()
        });
        let _held = controller
            .try_reserve(&dummy_opportunity("A", dec!(150), dec!(1)))
            .expect("ok");
        let _ = controller.try_reserve(&dummy_opportunity("B", dec!(100), dec!(1)));
        let snap = controller.snapshot();
        let total = snap
            .limits
            .iter()
            .find(|l| l.key == "total_notional")
            .expect("listed");
        assert_eq!(total.utilization_pct, Some(dec!(75.0)));
        assert_eq!(
            snap.rejections_today,
            vec![("total_notional_cap".to_string(), 1)]
        );
        assert!(
            snap.halt.is_none(),
            "a per-trade cap is not a bot-wide halt"
        );
        // Round-trips through JSON for the Redis publisher.
        let json = serde_json::to_string(&snap).expect("serialize");
        let _: RiskSnapshot = serde_json::from_str(&json).expect("deserialize");
    }

    #[test]
    fn unconfigured_limits_stay_out_of_the_snapshot() {
        let snap = RiskController::new(RiskConfig::default()).snapshot();
        assert!(snap.limits.is_empty());
    }

    #[test]
    fn old_profiles_without_the_new_fields_still_parse() {
        let parsed: RiskConfig =
            serde_json::from_str(r#"{"max_trade_usd":"50","kill_switch":false}"#).expect("parse");
        assert_eq!(parsed.max_trade_usd, dec!(50));
        assert_eq!(parsed.max_consecutive_losses, 0);
        assert!(parsed.max_total_open_notional_usd.is_zero());
    }
}
