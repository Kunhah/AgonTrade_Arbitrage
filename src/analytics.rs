//! Performance-metrics computation for the arbitrage service.
//!
//! Combines two PnL sources into one account snapshot whose JSON shape mirrors
//! the trading-bot service's `PerformanceMetrics` (so the dashboard can render
//! and sum them uniformly):
//!
//! * **Instant spread trades** — realized `qty × (sell − buy)` per fill,
//!   pre-aggregated by month in SQL ([`crate::database::MonthlyTradeAgg`]).
//! * **Cash-and-carry positions** — realized funding (`accrued_funding_usd`),
//!   attributed to the month a position closed (or the current month while it
//!   is still open and accruing).
//!
//! The capital base (denominator for return %) is the peak capital actually
//! deployed: the max simultaneously-open carry notional (a sweep over
//! open/close events) or, failing that, the largest single trade notional.

use std::collections::BTreeMap;

use rust_decimal::Decimal;
use rust_decimal::prelude::ToPrimitive;
use serde_json::{Value, json};

use crate::database::{CarryPositionRow, MonthlyTradeAgg};

const MS_PER_DAY: i64 = 86_400_000;

fn f(d: Decimal) -> f64 {
    d.to_f64().unwrap_or(0.0)
}

fn month_key(ms: i64) -> String {
    use chrono::{TimeZone, Utc};
    Utc.timestamp_millis_opt(ms)
        .single()
        .map(|dt| dt.format("%Y-%m").to_string())
        .unwrap_or_default()
}

/// Peak simultaneously-open carry notional via a sweep over open/close events.
/// Open positions are treated as running to `now_ms`.
fn peak_open_notional(positions: &[CarryPositionRow], now_ms: i64) -> f64 {
    let mut events: Vec<(i64, f64)> = Vec::with_capacity(positions.len() * 2);
    for p in positions {
        let n = f(p.notional_usd);
        if n <= 0.0 {
            continue;
        }
        events.push((p.opened_at_ms, n));
        events.push((p.closed_at_ms.unwrap_or(now_ms), -n));
    }
    // Close (-) before open (+) at the same instant so back-to-back positions
    // don't double-count.
    events.sort_by(|a, b| a.0.cmp(&b.0).then(a.1.partial_cmp(&b.1).unwrap()));
    let mut running = 0.0_f64;
    let mut peak = 0.0_f64;
    for (_, delta) in events {
        running += delta;
        if running > peak {
            peak = running;
        }
    }
    peak
}

/// One combined per-month bucket (trades + carry).
#[derive(Default, Clone)]
struct Bucket {
    trades: u32,
    wins: u32,
    losses: u32,
    gross_profit: f64,
    gross_loss: f64,
    net: f64,
    volume: f64,
}

/// Build the account-wide metrics JSON for the arbitrage service.
pub fn compute_arb_metrics(
    monthly_trades: &[MonthlyTradeAgg],
    carry: &[CarryPositionRow],
    now_ms: i64,
) -> Value {
    let mut buckets: BTreeMap<String, Bucket> = BTreeMap::new();
    let mut best_trade = f64::MIN;
    let mut worst_trade = f64::MAX;
    let mut any = false;
    let mut max_trade_notional = 0.0_f64;

    // ---- Instant spread trades ----
    for m in monthly_trades {
        any = true;
        let b = buckets.entry(month_key(m.month_ms)).or_default();
        b.trades += m.trades.max(0) as u32;
        b.wins += m.wins.max(0) as u32;
        b.losses += m.losses.max(0) as u32;
        b.gross_profit += f(m.gross_profit);
        b.gross_loss += f(m.gross_loss);
        b.net += f(m.net);
        b.volume += f(m.volume);
        best_trade = best_trade.max(f(m.best));
        worst_trade = worst_trade.min(f(m.worst));
        max_trade_notional = max_trade_notional.max(f(m.max_notional));
    }

    // ---- Cash-and-carry funding ----
    for p in carry {
        any = true;
        let realized = f(p.accrued_funding_usd);
        // Attribute to close month, or current month while still open.
        let bucket_ms = p.closed_at_ms.unwrap_or(now_ms);
        let b = buckets.entry(month_key(bucket_ms)).or_default();
        b.trades += 1;
        b.net += realized;
        b.volume += f(p.notional_usd);
        if realized > 0.0 {
            b.wins += 1;
            b.gross_profit += realized;
        } else if realized < 0.0 {
            b.losses += 1;
            b.gross_loss += realized.abs();
        }
        best_trade = best_trade.max(realized);
        worst_trade = worst_trade.min(realized);
    }

    if !any {
        return empty_metrics();
    }

    // ---- Capital base ----
    let peak_carry = peak_open_notional(carry, now_ms);
    let capital_base = peak_carry.max(max_trade_notional);
    let capital_base = (capital_base > 0.0).then_some(capital_base);

    // ---- Roll up totals from the buckets ----
    let mut total_pnl = 0.0;
    let mut gross_profit = 0.0;
    let mut gross_loss = 0.0;
    let mut volume = 0.0;
    let (mut trades, mut wins, mut losses) = (0u32, 0u32, 0u32);
    for b in buckets.values() {
        total_pnl += b.net;
        gross_profit += b.gross_profit;
        gross_loss += b.gross_loss;
        volume += b.volume;
        trades += b.trades;
        wins += b.wins;
        losses += b.losses;
    }

    let win_rate = if trades > 0 {
        wins as f64 / trades as f64 * 100.0
    } else {
        0.0
    };
    let profit_factor = (gross_loss > 0.0).then(|| gross_profit / gross_loss);
    let average_win = (wins > 0)
        .then(|| gross_profit / wins as f64)
        .unwrap_or(0.0);
    let average_loss = (losses > 0)
        .then(|| gross_loss / losses as f64)
        .unwrap_or(0.0);
    let expectancy = (trades > 0)
        .then(|| total_pnl / trades as f64)
        .unwrap_or(0.0);
    let return_pct = capital_base.map(|cb| total_pnl / cb * 100.0);

    // Drawdown from the cumulative monthly-net curve.
    let mut equity = 0.0_f64;
    let mut peak_equity = 0.0_f64;
    let mut max_drawdown = 0.0_f64;
    for b in buckets.values() {
        equity += b.net;
        peak_equity = peak_equity.max(equity);
        max_drawdown = max_drawdown.max(peak_equity - equity);
    }
    let max_drawdown_pct = capital_base.map(|cb| max_drawdown / cb * 100.0);

    // Period breakdowns.
    let monthly: Vec<Value> = buckets
        .iter()
        .map(|(period, b)| {
            json!({
                "period": period,
                "realized_pnl": b.net,
                "trades": b.trades,
                "return_pct": capital_base.map(|cb| b.net / cb * 100.0),
            })
        })
        .collect();
    let mut annual_map: BTreeMap<String, (f64, u32)> = BTreeMap::new();
    for (period, b) in &buckets {
        let year = period.get(0..4).unwrap_or("").to_string();
        let e = annual_map.entry(year).or_insert((0.0, 0));
        e.0 += b.net;
        e.1 += b.trades;
    }
    let annual: Vec<Value> = annual_map
        .into_iter()
        .map(|(period, (pnl, t))| {
            json!({
                "period": period,
                "realized_pnl": pnl,
                "trades": t,
                "return_pct": capital_base.map(|cb| pnl / cb * 100.0),
            })
        })
        .collect();

    // First/last + annualized return from the month span.
    let first_month = buckets.keys().next().cloned();
    let last_month = buckets.keys().next_back().cloned();
    let active_days = match (monthly_trades.first(), monthly_trades.last()) {
        (Some(f), Some(l)) => ((l.month_ms - f.month_ms) / MS_PER_DAY).max(0) + 30,
        _ => 30,
    };
    let annualized_return_pct = return_pct.and_then(|r| {
        let years = active_days as f64 / 365.0;
        (years > 0.0).then(|| ((1.0 + r / 100.0).powf(1.0 / years) - 1.0) * 100.0)
    });

    json!({
        "total_realized_pnl": total_pnl,
        "gross_profit": gross_profit,
        "gross_loss": gross_loss,
        "total_fees": 0.0,
        "closed_trades": trades,
        "total_fills": trades,
        "winning_trades": wins,
        "losing_trades": losses,
        "win_rate": win_rate,
        "profit_factor": profit_factor,
        "average_win": average_win,
        "average_loss": average_loss,
        "expectancy": expectancy,
        "best_trade": if best_trade == f64::MIN { 0.0 } else { best_trade },
        "worst_trade": if worst_trade == f64::MAX { 0.0 } else { worst_trade },
        "max_drawdown": max_drawdown,
        "max_drawdown_pct": max_drawdown_pct,
        "sharpe_ratio": Value::Null,
        "sortino_ratio": Value::Null,
        "capital_base": capital_base,
        "return_pct": return_pct,
        "annualized_return_pct": annualized_return_pct,
        "active_days": active_days,
        "first_trade_at": first_month,
        "last_trade_at": last_month,
        "volume": volume,
        "monthly": monthly,
        "annual": annual,
    })
}

/// Zeroed snapshot, same shape, for an account with no arbitrage activity.
pub fn empty_metrics() -> Value {
    json!({
        "total_realized_pnl": 0.0,
        "gross_profit": 0.0,
        "gross_loss": 0.0,
        "total_fees": 0.0,
        "closed_trades": 0,
        "total_fills": 0,
        "winning_trades": 0,
        "losing_trades": 0,
        "win_rate": 0.0,
        "profit_factor": Value::Null,
        "average_win": 0.0,
        "average_loss": 0.0,
        "expectancy": 0.0,
        "best_trade": 0.0,
        "worst_trade": 0.0,
        "max_drawdown": 0.0,
        "max_drawdown_pct": Value::Null,
        "sharpe_ratio": Value::Null,
        "sortino_ratio": Value::Null,
        "capital_base": Value::Null,
        "return_pct": Value::Null,
        "annualized_return_pct": Value::Null,
        "active_days": 0,
        "first_trade_at": Value::Null,
        "last_trade_at": Value::Null,
        "volume": 0.0,
        "monthly": [],
        "annual": [],
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    fn agg(month_ms: i64, net: Decimal, notional: Decimal) -> MonthlyTradeAgg {
        let (wins, losses, gp, gl) = if net > dec!(0) {
            (1, 0, net, dec!(0))
        } else {
            (0, 1, dec!(0), -net)
        };
        MonthlyTradeAgg {
            month_ms,
            trades: 1,
            wins,
            losses,
            gross_profit: gp,
            gross_loss: gl,
            net,
            volume: notional,
            best: net,
            worst: net,
            max_notional: notional,
        }
    }

    fn carry(
        notional: Decimal,
        accrued: Decimal,
        opened: i64,
        closed: Option<i64>,
    ) -> CarryPositionRow {
        CarryPositionRow {
            carry_id: 1,
            profile_id: None,
            symbol: "BTCUSDT".into(),
            spot_exchange: "binance".into(),
            perp_exchange: "binance".into(),
            notional_usd: notional,
            quantity: dec!(1),
            spot_entry_price: dec!(100),
            perp_entry_price: dec!(100),
            leverage: 1,
            entry_funding_apr_pct: dec!(10),
            accrued_funding_usd: accrued,
            status: if closed.is_some() {
                "closed".into()
            } else {
                "open".into()
            },
            close_reason: None,
            opened_at_ms: opened,
            closed_at_ms: closed,
            updated_at_ms: opened,
        }
    }

    #[test]
    fn empty_when_no_activity() {
        let v = compute_arb_metrics(&[], &[], 0);
        assert_eq!(v["closed_trades"], 0);
        assert!(v["capital_base"].is_null());
    }

    #[test]
    fn trades_and_carry_combine() {
        let jan = 1_735_689_600_000; // 2025-01-01
        let trades = vec![agg(jan, dec!(100), dec!(1000))];
        // Realistic position: held for a day (close after open).
        let positions = vec![carry(dec!(2000), dec!(50), jan, Some(jan + 86_400_000))];
        let v = compute_arb_metrics(&trades, &positions, jan + 86_400_000);
        // 1 trade + 1 carry = 2 "trades", net 100 + 50 = 150.
        assert_eq!(v["closed_trades"], 2);
        assert!((v["total_realized_pnl"].as_f64().unwrap() - 150.0).abs() < 1e-9);
        // Capital base = peak carry notional 2000 (> trade notional 1000).
        assert!((v["capital_base"].as_f64().unwrap() - 2000.0).abs() < 1e-9);
        // 150 / 2000 * 100 = 7.5
        assert!((v["return_pct"].as_f64().unwrap() - 7.5).abs() < 1e-9);
        assert_eq!(v["winning_trades"], 2);
    }

    #[test]
    fn peak_notional_counts_concurrency() {
        // Two positions open at once → peak is their sum.
        let p = vec![
            carry(dec!(1000), dec!(0), 0, Some(100)),
            carry(dec!(1500), dec!(0), 50, Some(150)),
        ];
        assert!((peak_open_notional(&p, 200) - 2500.0).abs() < 1e-9);
        // Sequential (no overlap) → peak is the max single.
        let p2 = vec![
            carry(dec!(1000), dec!(0), 0, Some(100)),
            carry(dec!(1500), dec!(0), 100, Some(200)),
        ];
        assert!((peak_open_notional(&p2, 300) - 1500.0).abs() < 1e-9);
    }
}
