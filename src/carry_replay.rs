//! Funding-carry replay: what a delta-neutral funding route would actually have
//! netted over its real funding history, under three exit rules, after every
//! fee.
//!
//! The screener ranks routes on a seven-day window. This answers the follow-up
//! a user should ask before opening one: *if I had run this route with the
//! carry manager's rules, what would I have kept?* AgonTrade's own audit
//! (docs/STRATEGIES_VS_BUY_AND_HOLD.md section 25) found the answer is decided
//! less by which route you pick than by **how often you exit and re-enter**:
//! a carry that left on every dip of funding below zero paid ~0.30% per round
//! trip about 170 times a year and lost money, while the same carry held
//! throughout earned a small, steady yield. So every replay runs the same
//! history three ways:
//!
//! * **manager** - the live carry manager's rules as configured today
//!   ([`crate::carry::CarryConfig`] / [`crate::carry_position::CarryManagerConfig`]
//!   defaults): enter when the latest funding APR, less the round-trip cost
//!   spread over a seven-day hold, clears 5%; exit when the latest rate is
//!   zero or below, falls under 2% APR, or the position is 30 days old.
//! * **trailing** - the same entry bar, but judged on the trailing seven-day
//!   average carry, and exit only when that average turns negative. This is
//!   the rule section 25.4 recommended *before* this replay existed; it is not
//!   fitted to anything here.
//! * **hold** - open at the start, never exit. The reference: what the route
//!   paid with no timing at all.
//!
//! # What is charged and what is not
//!
//! Charged: four taker fills (open and close on both legs) plus each leg's
//! spread, as `round_trip_cost_bps`, half on entry and half on exit. A
//! position still open at the end is closed there and pays its exit half, so
//! the three rules are compared on realised money.
//!
//! Not modelled: price drift between the legs (the basis), liquidation of the
//! short leg on a sharp move, borrow costs, and the gap between a venue's
//! predicted rate (what the live manager reads) and the settled rate (what
//! history records). The live manager also polls every minute; the replay
//! decides once per settlement. These are stated with every result.

use serde::Serialize;

/// Hours in the trailing window the `trailing` rule averages over.
pub const TRAILING_HOURS: f64 = 168.0;
const HOUR_MS: i64 = 3_600_000;
const DAY_MS: i64 = 86_400_000;

/// One settled funding payment, as a fraction of notional (0.0001 = 1 bp).
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Settlement {
    pub at_ms: i64,
    pub rate: f64,
}

/// The manager's thresholds, mirrored so the replay tests the rules that run.
#[derive(Debug, Clone, Copy)]
pub struct Rules {
    /// Entry bar: net APR (percent) after amortising the round-trip cost.
    pub min_net_apr_pct: f64,
    /// Hold horizon (days) the entry cost is amortised over.
    pub assumed_hold_days: f64,
    /// Manager exit: latest funding APR (percent) below this.
    pub exit_funding_apr_pct: f64,
    /// Manager exit: position age in days.
    pub max_hold_days: f64,
}

impl Default for Rules {
    fn default() -> Self {
        // Keep in step with CarryConfig::default and CarryManagerConfig::default.
        Self {
            min_net_apr_pct: 5.0,
            assumed_hold_days: 7.0,
            exit_funding_apr_pct: 2.0,
            max_hold_days: 30.0,
        }
    }
}

#[derive(Debug, Clone)]
pub struct ReplayInput {
    /// The short perp leg: collects its funding when the rate is positive.
    pub short: Vec<Settlement>,
    /// The long perp leg, or `None` when the long leg is spot (no funding).
    pub long: Option<Vec<Settlement>>,
    /// Open and close on both legs, spreads included, in bps of notional.
    pub round_trip_cost_bps: f64,
    /// Leverage on each perp leg; sets the margin counted as capital.
    pub leverage: f64,
    pub rules: Rules,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Policy {
    Manager,
    Trailing,
    Hold,
}

#[derive(Debug, Clone, Serialize)]
pub struct PolicyResult {
    pub policy: Policy,
    /// Net result over the window, percent of capital.
    pub net_pct: f64,
    /// `net_pct` scaled to a year (simple, not compounded).
    pub apr_pct: f64,
    /// Funding collected minus paid, percent of capital.
    pub funding_pct: f64,
    /// Fees and spreads paid, percent of capital.
    pub costs_pct: f64,
    pub entries: u32,
    /// Share of the window the position was open, percent.
    pub time_in_pct: f64,
    /// Largest peak-to-trough fall of the running result, percent of capital.
    pub max_drawdown_pct: f64,
}

#[derive(Debug, Clone, Serialize)]
pub struct ReplayReport {
    pub start_ms: i64,
    pub end_ms: i64,
    pub days: f64,
    pub short_interval_hours: f64,
    pub long_interval_hours: Option<f64>,
    pub settlements: usize,
    /// Capital per unit of notional: spot plus short margin, or both margins.
    pub capital_per_notional: f64,
    pub round_trip_cost_bps: f64,
    pub results: Vec<PolicyResult>,
}

/// Median gap between settlements, in hours; 8 when it cannot be read.
fn interval_hours(points: &[Settlement]) -> f64 {
    let mut gaps: Vec<i64> = points
        .windows(2)
        .map(|w| w[1].at_ms - w[0].at_ms)
        .filter(|g| *g > 0)
        .collect();
    if gaps.is_empty() {
        return 8.0;
    }
    gaps.sort_unstable();
    let median = gaps[gaps.len() / 2] as f64 / HOUR_MS as f64;
    // Venues jitter settlement stamps by milliseconds; snap to whole hours.
    median.round().max(1.0)
}

fn sorted(points: &[Settlement]) -> Vec<Settlement> {
    let mut v: Vec<Settlement> = points
        .iter()
        .copied()
        .filter(|p| p.rate.is_finite())
        .collect();
    v.sort_by_key(|p| p.at_ms);
    v.dedup_by_key(|p| p.at_ms);
    v
}

/// One settlement time with the cash it pays a held position, in bps of
/// notional, and the legs' latest per-hour rates after it.
struct Event {
    at_ms: i64,
    cash_bps: f64,
    latest_hourly_bps: f64,
}

struct Book {
    open: bool,
    opened_ms: i64,
    pnl_bps: f64,
    funding_bps: f64,
    costs_bps: f64,
    entries: u32,
    in_ms: i64,
    peak_bps: f64,
    max_dd_bps: f64,
}

impl Book {
    fn new() -> Self {
        Self {
            open: false,
            opened_ms: 0,
            pnl_bps: 0.0,
            funding_bps: 0.0,
            costs_bps: 0.0,
            entries: 0,
            in_ms: 0,
            peak_bps: 0.0,
            max_dd_bps: 0.0,
        }
    }

    fn mark(&mut self) {
        self.peak_bps = self.peak_bps.max(self.pnl_bps);
        self.max_dd_bps = self.max_dd_bps.max(self.peak_bps - self.pnl_bps);
    }

    fn pay(&mut self, bps: f64) {
        self.pnl_bps -= bps;
        self.costs_bps += bps;
        self.mark();
    }

    fn enter(&mut self, at_ms: i64, half_cost: f64) {
        self.open = true;
        self.opened_ms = at_ms;
        self.entries += 1;
        self.pay(half_cost);
    }

    fn exit(&mut self, at_ms: i64, half_cost: f64) {
        self.open = false;
        self.in_ms += at_ms - self.opened_ms;
        self.pay(half_cost);
    }

    fn collect(&mut self, cash_bps: f64) {
        if self.open {
            self.pnl_bps += cash_bps;
            self.funding_bps += cash_bps;
            self.mark();
        }
    }

    fn result(&self, policy: Policy, capital: f64, days: f64, span_ms: i64) -> PolicyResult {
        let pct = |bps: f64| bps / 100.0 / capital;
        let net = pct(self.pnl_bps);
        PolicyResult {
            policy,
            net_pct: round(net, 3),
            apr_pct: round(net * 365.0 / days, 2),
            funding_pct: round(pct(self.funding_bps), 3),
            costs_pct: round(pct(self.costs_bps), 3),
            entries: self.entries,
            time_in_pct: round(self.in_ms as f64 / span_ms as f64 * 100.0, 1),
            max_drawdown_pct: round(pct(self.max_dd_bps), 3),
        }
    }
}

fn round(v: f64, dp: i32) -> f64 {
    let m = 10f64.powi(dp);
    (v * m).round() / m
}

/// Replay one route. Errors when the legs share less than a trailing window
/// plus seven days of history.
pub fn replay(input: &ReplayInput) -> Result<ReplayReport, String> {
    let short = sorted(&input.short);
    let long = input.long.as_deref().map(sorted);
    let (Some(first_short), Some(last_short)) = (short.first(), short.last()) else {
        return Err("no funding history for the short leg".into());
    };
    let short_iv = interval_hours(&short);
    let long_iv = long.as_deref().map(interval_hours);

    let mut first = first_short.at_ms;
    let mut last = last_short.at_ms;
    if let Some(l) = long.as_deref() {
        let (Some(a), Some(b)) = (l.first(), l.last()) else {
            return Err("no funding history for the long leg".into());
        };
        first = first.max(a.at_ms);
        last = last.min(b.at_ms);
    }
    // The first week feeds the trailing average; every rule starts after it so
    // all three cover the same period.
    let start = first + TRAILING_HOURS as i64 * HOUR_MS;
    if last - start < 7 * DAY_MS {
        return Err(format!(
            "the legs share {:.1} days of funding history; the replay needs at least 14",
            (last - first).max(0) as f64 / DAY_MS as f64
        ));
    }

    // Merge both legs into settlement events with the cash a held position gets.
    let mut raw: Vec<(i64, f64, bool)> = short
        .iter()
        .filter(|p| p.at_ms >= first && p.at_ms <= last)
        .map(|p| (p.at_ms, p.rate, true))
        .collect();
    if let Some(l) = long.as_deref() {
        raw.extend(
            l.iter()
                .filter(|p| p.at_ms >= first && p.at_ms <= last)
                .map(|p| (p.at_ms, p.rate, false)),
        );
    }
    raw.sort_by_key(|r| r.0);

    let mut events: Vec<Event> = Vec::new();
    let (mut short_hourly, mut long_hourly) = (0.0, 0.0);
    for (at_ms, rate, is_short) in raw {
        let bps = rate * 10_000.0;
        let cash = if is_short {
            short_hourly = bps / short_iv;
            bps
        } else {
            long_hourly = bps / long_iv.unwrap_or(8.0);
            -bps
        };
        let latest = short_hourly - long_hourly;
        match events.last_mut() {
            Some(e) if e.at_ms == at_ms => {
                e.cash_bps += cash;
                e.latest_hourly_bps = latest;
            }
            _ => events.push(Event {
                at_ms,
                cash_bps: cash,
                latest_hourly_bps: latest,
            }),
        }
    }

    let rules = input.rules;
    let half = input.round_trip_cost_bps / 2.0;
    // Round-trip cost spread over the assumed hold, as an APR in percent.
    let cost_apr = input.round_trip_cost_bps / 100.0 * 365.0 / rules.assumed_hold_days;
    let apr = |hourly_bps: f64| hourly_bps * 8760.0 / 100.0;
    let capital = match long {
        None => 1.0 + 1.0 / input.leverage,
        Some(_) => 2.0 / input.leverage,
    };

    let mut manager = Book::new();
    let mut trailing = Book::new();
    let mut hold = Book::new();
    let window_ms = TRAILING_HOURS as i64 * HOUR_MS;
    let mut tail = 0usize;
    let mut window_cash = 0.0;
    let mut settlements = 0usize;

    for (i, e) in events.iter().enumerate() {
        window_cash += e.cash_bps;
        while events[tail].at_ms <= e.at_ms - window_ms {
            window_cash -= events[tail].cash_bps;
            tail += 1;
        }
        if e.at_ms < start {
            continue;
        }
        settlements += 1;
        // Cash first: a settlement pays whoever held through it.
        for book in [&mut manager, &mut trailing, &mut hold] {
            book.collect(e.cash_bps);
        }
        if i + 1 == events.len() {
            break;
        }
        // Then decide on what is now known.
        if !hold.open && hold.entries == 0 {
            hold.enter(e.at_ms, half);
        }

        let latest_apr = apr(e.latest_hourly_bps);
        if manager.open {
            let aged = (e.at_ms - manager.opened_ms) as f64 / DAY_MS as f64 >= rules.max_hold_days;
            if e.latest_hourly_bps <= 0.0 || latest_apr < rules.exit_funding_apr_pct || aged {
                manager.exit(e.at_ms, half);
            }
        }
        // The live manager re-scores every tick, so a closed slot can reopen
        // on the same reading.
        if !manager.open
            && e.latest_hourly_bps > 0.0
            && latest_apr - cost_apr >= rules.min_net_apr_pct
        {
            manager.enter(e.at_ms, half);
        }

        let trailing_apr = apr(window_cash / TRAILING_HOURS);
        if trailing.open && trailing_apr < 0.0 {
            trailing.exit(e.at_ms, half);
        } else if !trailing.open && trailing_apr - cost_apr >= rules.min_net_apr_pct {
            trailing.enter(e.at_ms, half);
        }
    }

    let end = events.last().map(|e| e.at_ms).unwrap_or(last);
    for book in [&mut manager, &mut trailing, &mut hold] {
        if book.open {
            book.exit(end, half);
        }
    }
    let span = (end - start).max(1);
    let days = span as f64 / DAY_MS as f64;
    Ok(ReplayReport {
        start_ms: start,
        end_ms: end,
        days: round(days, 1),
        short_interval_hours: short_iv,
        long_interval_hours: long_iv,
        settlements,
        capital_per_notional: round(capital, 3),
        round_trip_cost_bps: round(input.round_trip_cost_bps, 1),
        results: vec![
            manager.result(Policy::Manager, capital, days, span),
            trailing.result(Policy::Trailing, capital, days, span),
            hold.result(Policy::Hold, capital, days, span),
        ],
    })
}

/// Plain-language method note returned with every replay.
pub fn methodology() -> &'static str {
    "Each rule is replayed on the route's settled funding history, deciding once per settlement. \
     Manager: the carry manager's live rules (enter when the latest funding APR, less the round-trip \
     cost spread over 7 days, clears 5%; exit when the latest rate is zero or below, under 2% APR, or \
     30 days old). Trailing: the same entry bar on the trailing 7-day average; exit only when that \
     average turns negative. Hold: open at the start and never exit. The first 7 days of history only \
     feed the average, so all three cover the same period. Costs: four taker fills plus both legs' \
     spreads per round trip, half on entry and half on exit; an open position is closed at the end. \
     Capital is the spot leg plus margin on each perp leg at the chosen leverage. Not modelled: price \
     drift between the legs, liquidation of a perp leg, borrow costs, and the gap between the \
     predicted rate the live manager reads and the settled rate history records. Past funding is not \
     a forecast."
}

#[cfg(test)]
mod tests {
    use super::*;

    const H8: i64 = 8 * HOUR_MS;

    fn series(rates: &[f64], every_ms: i64) -> Vec<Settlement> {
        rates
            .iter()
            .enumerate()
            .map(|(i, r)| Settlement {
                at_ms: 1_700_000_000_000 + i as i64 * every_ms,
                rate: *r,
            })
            .collect()
    }

    fn input(short: Vec<Settlement>, long: Option<Vec<Settlement>>, cost: f64) -> ReplayInput {
        ReplayInput {
            short,
            long,
            round_trip_cost_bps: cost,
            leverage: 1.0,
            rules: Rules::default(),
        }
    }

    fn get(r: &ReplayReport, p: Policy) -> &PolicyResult {
        r.results.iter().find(|x| x.policy == p).unwrap()
    }

    #[test]
    fn steady_funding_hold_collects_it_less_one_round_trip() {
        // 1 bp every 8h for 60 days = ~11% APR on notional.
        let r = replay(&input(series(&[0.0001; 180], H8), None, 30.0)).unwrap();
        let hold = get(&r, Policy::Hold);
        assert_eq!(hold.entries, 1);
        // 159 settlements after the 7-day warm-up minus one 30 bp round trip,
        // on capital of 2x notional (spot + 1x margin).
        let settled = r.settlements as f64;
        let expected = (settled - 1.0) * 1.0 / 100.0 / 2.0 - 0.30 / 2.0;
        assert!(
            (hold.net_pct - expected).abs() < 0.01,
            "{} vs {expected}",
            hold.net_pct
        );
        assert_eq!(r.capital_per_notional, 2.0);
        assert_eq!(r.short_interval_hours, 8.0);
    }

    #[test]
    fn funding_that_flickers_around_zero_makes_the_manager_churn() {
        // High funding most of the time, briefly negative every other day.
        let rates: Vec<f64> = (0..270)
            .map(|i| if i % 6 == 5 { -0.00002 } else { 0.0003 })
            .collect();
        let r = replay(&input(series(&rates, H8), None, 30.0)).unwrap();
        let manager = get(&r, Policy::Manager);
        let trailing = get(&r, Policy::Trailing);
        let hold = get(&r, Policy::Hold);
        assert!(
            manager.entries > 30,
            "manager re-enters after every dip: {}",
            manager.entries
        );
        assert_eq!(
            trailing.entries, 1,
            "the weekly average never turns negative"
        );
        assert!(manager.costs_pct > 10.0 * hold.costs_pct);
        assert!(trailing.net_pct > manager.net_pct);
    }

    #[test]
    fn manager_round_trips_at_max_hold() {
        let r = replay(&input(series(&[0.0003; 300], H8), None, 20.0)).unwrap();
        let m = get(&r, Policy::Manager);
        // ~93 days after warm-up, a forced exit-and-reenter every 30 days.
        assert_eq!(m.entries, 4);
    }

    #[test]
    fn negative_funding_keeps_the_rules_out_but_hold_pays() {
        let r = replay(&input(series(&[-0.0001; 120], H8), None, 20.0)).unwrap();
        assert_eq!(get(&r, Policy::Manager).entries, 0);
        assert_eq!(get(&r, Policy::Trailing).entries, 0);
        let hold = get(&r, Policy::Hold);
        assert!(hold.net_pct < 0.0 && hold.funding_pct < 0.0);
        assert_eq!(get(&r, Policy::Manager).net_pct, 0.0);
    }

    #[test]
    fn perp_perp_nets_the_legs_per_hour_across_cadences() {
        // Short leg pays 8 bp / 8h; long leg pays 0.5 bp / 1h; net 0.5 bp/h.
        let short = series(&[0.0008; 90], H8);
        let long = series(&[0.00005; 720], HOUR_MS);
        let r = replay(&input(short, Some(long), 20.0)).unwrap();
        assert_eq!(r.long_interval_hours, Some(1.0));
        assert_eq!(r.capital_per_notional, 2.0);
        let hold = get(&r, Policy::Hold);
        // 0.5 bp/h over the window, on 2x notional, less one round trip.
        let hours = r.days * 24.0;
        let expected = (0.5 * hours - 20.0) / 100.0 / 2.0;
        assert!(
            (hold.net_pct - expected).abs() < 0.1,
            "{} vs {expected}",
            hold.net_pct
        );
    }

    #[test]
    fn too_little_shared_history_is_an_error() {
        assert!(replay(&input(series(&[0.0001; 30], H8), None, 20.0)).is_err());
        assert!(replay(&input(Vec::new(), None, 20.0)).is_err());
    }

    #[test]
    fn drawdown_counts_the_entry_cost_and_paid_funding() {
        let mut rates = vec![0.0003; 60];
        rates.extend(vec![-0.0005; 30]);
        rates.extend(vec![0.0003; 60]);
        let r = replay(&input(series(&rates, H8), None, 20.0)).unwrap();
        let hold = get(&r, Policy::Hold);
        // 30 settlements at -5 bp on 2x capital = 0.75%.
        assert!(hold.max_drawdown_pct >= 0.74, "{}", hold.max_drawdown_pct);
    }
}
