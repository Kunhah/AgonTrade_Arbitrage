//! P2P paper trading and replay backtesting.
//!
//! The P2P screener answers "which route clears fees right now". This module
//! answers the question that matters: "if I had taken it, what would I have
//! made?" - and the two differ, because a P2P trade is not instant.
//!
//! # The lifecycle being simulated
//!
//! 1. **Buy.** Taking an ad locks its price, so the buy fills at the ad's
//!    price at the moment the route was seen.
//! 2. **Wait for release.** The user pays by bank transfer and the seller
//!    releases the USDT; `pay_minutes` later it is in the buy venue's wallet.
//! 3. **Move.** A cross-venue route withdraws to the sell venue:
//!    `transfer_minutes` more, and the transfer fee comes out of the USDT.
//! 4. **Sell, at whatever the market pays then.**
//!    * Taker exit: the best usable bid on the sell venue *at the first scan
//!      after the coins arrive* - not the bid the screener showed. If no usable
//!      buyer appears within `sell_timeout_minutes`, the coins are sold to the
//!      best usable bid on any venue, paying one more transfer if needed.
//!    * Maker exit: an ad is listed at the sell venue's best ask at that moment.
//!      It counts as filled once it has been the best (no cheaper usable ad) for
//!      `maker_fill_minutes` in a row - a stand-in for buyers arriving, which
//!      public data cannot show. If it has not filled within
//!      `maker_timeout_minutes` it is cancelled and dumped to the best bid.
//!
//! Profit is measured in fiat: what came back out against what went in. Each
//! trade keeps the net the screener *advertised* beside the net it *realized*,
//! and the gap between them is the honest read on the strategy.
//!
//! # What it cannot simulate
//!
//! Counterparties who cancel or never release, bank holds, chargebacks,
//! frozen accounts, and the restrictions Bybit, Bitget and HTX do not publish.
//! Paper results are therefore an upper bound.
//!
//! The engine ([`step`]) is pure and deterministic over a sequence of
//! [`P2pCycle`]s, so the live runner and the backtester share it exactly.

use std::collections::BTreeMap;
use std::io::{BufRead, BufReader, Write};
use std::path::Path;
use std::sync::Arc;

use anyhow::{Context, Result};
use chrono::{DateTime, Duration, Utc};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use serde::{Deserialize, Serialize};
use tracing::{info, warn};
use uuid::Uuid;

use crate::p2p_screener::{
    P2pCycle, P2pScreener, P2pScreenerConfig, RouteKind, Side, VenueBook, best_quote,
    normalize_payment, plan_routes, usable_asks,
};

// ---------------------------------------------------------------------------
// Configuration.
// ---------------------------------------------------------------------------

/// One paper bot's rules. Every field has a default, so a partial form works.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(default)]
pub struct P2pPaperConfig {
    pub fiat: String,
    pub ticket_usdt: Decimal,
    /// Normalized payment method (`pix`); `None` accepts any.
    pub payment: Option<String>,
    pub open_only: bool,
    pub taker_routes: bool,
    pub maker_routes: bool,
    /// Venues the bot may use on either leg; empty means all.
    pub venues: Vec<String>,
    /// Advertised net a route needs before the bot takes it.
    pub min_net_bps: Decimal,
    pub max_open_trades: usize,
    pub pay_minutes: i64,
    pub transfer_minutes: i64,
    pub sell_timeout_minutes: i64,
    pub maker_fill_minutes: i64,
    pub maker_timeout_minutes: i64,
}

impl Default for P2pPaperConfig {
    fn default() -> Self {
        Self {
            fiat: "BRL".into(),
            ticket_usdt: dec!(200),
            payment: None,
            open_only: false,
            taker_routes: true,
            maker_routes: false,
            venues: Vec::new(),
            min_net_bps: dec!(20),
            max_open_trades: 1,
            pay_minutes: 15,
            transfer_minutes: 10,
            sell_timeout_minutes: 60,
            maker_fill_minutes: 10,
            maker_timeout_minutes: 60,
        }
    }
}

impl P2pPaperConfig {
    /// Clamp a user-supplied config into sane bounds.
    pub fn sanitized(mut self) -> Self {
        self.fiat = self.fiat.trim().to_ascii_uppercase();
        if self.fiat.len() != 3 || !self.fiat.chars().all(|c| c.is_ascii_alphabetic()) {
            self.fiat = Self::default().fiat;
        }
        self.ticket_usdt = self.ticket_usdt.clamp(dec!(10), dec!(100000));
        self.payment = self
            .payment
            .as_deref()
            .map(normalize_payment)
            .filter(|p| !p.is_empty() && p.len() <= 40);
        self.venues = self
            .venues
            .iter()
            .map(|v| v.trim().to_ascii_lowercase())
            .filter(|v| crate::p2p_venues::VENUES.contains(&v.as_str()))
            .collect();
        if !self.taker_routes && !self.maker_routes {
            self.taker_routes = true;
        }
        self.min_net_bps = self.min_net_bps.clamp(dec!(-1000), dec!(5000));
        self.max_open_trades = self.max_open_trades.clamp(1, 10);
        self.pay_minutes = self.pay_minutes.clamp(0, 240);
        self.transfer_minutes = self.transfer_minutes.clamp(0, 240);
        self.sell_timeout_minutes = self.sell_timeout_minutes.clamp(5, 1440);
        self.maker_fill_minutes = self.maker_fill_minutes.clamp(0, 240);
        self.maker_timeout_minutes = self.maker_timeout_minutes.clamp(5, 1440);
        self
    }

    fn allows(&self, venue: &str) -> bool {
        self.venues.is_empty() || self.venues.iter().any(|v| v == venue)
    }
}

// ---------------------------------------------------------------------------
// Trades.
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TradePhase {
    /// Paid; waiting for the seller to release (and, cross-venue, the move).
    Settling,
    /// Coins arrived; waiting for a usable buyer.
    Selling,
    /// Maker exit: our sell ad is listed.
    Listed,
    Closed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CloseReason {
    /// Taker exit sold on the planned venue.
    Sold,
    /// No usable buyer on the planned venue in time; sold elsewhere.
    SoldElsewhere,
    MakerFilled,
    /// Maker ad never filled; dumped to the best bid.
    MakerTimeout,
    /// The sell venue had too few competing ads to list into; sold as taker.
    MakerSkippedThinBook,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct PaperTrade {
    pub trade_id: Uuid,
    pub kind: RouteKind,
    pub fiat: String,
    pub ticket_usdt: Decimal,
    pub buy_venue: String,
    pub buy_merchant: String,
    pub buy_price: Decimal,
    /// The venue the route planned to sell on.
    pub sell_venue: String,
    /// What the screener advertised when the trade was taken.
    pub expected_sell_price: Decimal,
    pub expected_net_bps: Decimal,
    pub opened_at: DateTime<Utc>,
    pub usdt_ready_at: DateTime<Utc>,
    pub phase: TradePhase,
    /// USDT still held after transfers.
    pub usdt_held: Decimal,
    pub listed_price: Option<Decimal>,
    pub listed_at: Option<DateTime<Utc>>,
    pub best_since: Option<DateTime<Utc>>,
    /// Where it actually sold, which can differ from `sell_venue`.
    pub sold_venue: Option<String>,
    pub sell_price: Option<Decimal>,
    pub sell_merchant: Option<String>,
    pub closed_at: Option<DateTime<Utc>>,
    pub close_reason: Option<CloseReason>,
    pub pnl_fiat: Option<Decimal>,
    pub realized_net_bps: Option<Decimal>,
    pub notes: Vec<String>,
}

impl PaperTrade {
    pub fn is_open(&self) -> bool {
        self.phase != TradePhase::Closed
    }

    fn fiat_in(&self) -> Decimal {
        self.ticket_usdt * self.buy_price
    }

    fn close(
        &mut self,
        at: DateTime<Utc>,
        venue: &str,
        price: Decimal,
        merchant: Option<String>,
        fee_bps: Decimal,
        reason: CloseReason,
    ) {
        let fiat_out = self.usdt_held * price * (Decimal::ONE - fee_bps / dec!(10000));
        let pnl = fiat_out - self.fiat_in();
        self.sold_venue = Some(venue.to_string());
        self.sell_price = Some(price);
        self.sell_merchant = merchant;
        self.closed_at = Some(at);
        self.close_reason = Some(reason);
        self.pnl_fiat = Some(pnl.round_dp(2));
        self.realized_net_bps = Some(if self.fiat_in() > Decimal::ZERO {
            (pnl / self.fiat_in() * dec!(10000)).round_dp(1)
        } else {
            Decimal::ZERO
        });
        self.phase = TradePhase::Closed;
    }
}

fn minutes(n: i64) -> Duration {
    Duration::minutes(n)
}

// ---------------------------------------------------------------------------
// Engine.
// ---------------------------------------------------------------------------

/// Advance every open trade to `cycle` and, capacity permitting, open one new
/// trade. Returns every trade whose state changed (opened, progressed or
/// closed) so the caller can persist exactly those.
pub fn step(
    bot: &P2pPaperConfig,
    screener: &P2pScreenerConfig,
    cycle: &P2pCycle,
    open: &mut Vec<PaperTrade>,
) -> Vec<PaperTrade> {
    let Some(at) = cycle.screened_at else {
        return Vec::new();
    };
    let Some(books) = cycle.books.get(&bot.fiat) else {
        return Vec::new();
    };
    let mut changed = Vec::new();
    for trade in open.iter_mut() {
        let before = trade.clone();
        advance(trade, at, books, bot, screener);
        if *trade != before {
            changed.push(trade.clone());
        }
    }
    open.retain(PaperTrade::is_open);

    if open.len() < bot.max_open_trades
        && let Some(trade) = open_trade(at, books, bot, screener, open)
    {
        open.push(trade.clone());
        changed.push(trade);
    }
    changed
}

fn open_trade(
    at: DateTime<Utc>,
    books: &[VenueBook],
    bot: &P2pPaperConfig,
    screener: &P2pScreenerConfig,
    open: &[PaperTrade],
) -> Option<PaperTrade> {
    let route = plan_routes(
        books,
        screener,
        bot.ticket_usdt,
        bot.payment.as_deref(),
        bot.open_only,
    )
    .into_iter()
    .filter(|r| r.reject_reason.is_none() && r.net_bps >= bot.min_net_bps)
    .filter(|r| match r.kind {
        RouteKind::TakerTaker => bot.taker_routes,
        RouteKind::TakerMaker => bot.maker_routes,
    })
    .filter(|r| bot.allows(&r.buy_venue) && bot.allows(&r.sell_venue))
    // One position per route at a time: a second copy would buy the same
    // ad the first already took.
    .find(|r| {
        !open
            .iter()
            .any(|t| t.kind == r.kind && t.buy_venue == r.buy_venue && t.sell_venue == r.sell_venue)
    })?;
    let cross = route.buy_venue != route.sell_venue;
    let ready = at
        + minutes(bot.pay_minutes)
        + if cross {
            minutes(bot.transfer_minutes)
        } else {
            Duration::zero()
        };
    let usdt_held = bot.ticket_usdt
        - if cross {
            screener.transfer_fee_usdt
        } else {
            Decimal::ZERO
        };
    Some(PaperTrade {
        trade_id: Uuid::new_v4(),
        kind: route.kind,
        fiat: bot.fiat.clone(),
        ticket_usdt: bot.ticket_usdt,
        buy_venue: route.buy_venue,
        buy_merchant: route.buy_merchant,
        buy_price: route.buy_price,
        sell_venue: route.sell_venue,
        expected_sell_price: route.sell_price,
        expected_net_bps: route.net_bps,
        opened_at: at,
        usdt_ready_at: ready,
        phase: TradePhase::Settling,
        usdt_held,
        listed_price: None,
        listed_at: None,
        best_since: None,
        sold_venue: None,
        sell_price: None,
        sell_merchant: None,
        closed_at: None,
        close_reason: None,
        pnl_fiat: None,
        realized_net_bps: None,
        notes: route.restrictions,
    })
}

fn advance(
    trade: &mut PaperTrade,
    at: DateTime<Utc>,
    books: &[VenueBook],
    bot: &P2pPaperConfig,
    screener: &P2pScreenerConfig,
) {
    if trade.phase == TradePhase::Closed || at < trade.usdt_ready_at {
        return;
    }
    let quote = |venue: &str, side: Side| {
        best_quote(
            books,
            screener,
            trade.ticket_usdt,
            bot.payment.as_deref(),
            bot.open_only,
            venue,
            side,
        )
    };
    let sell_venue = trade.sell_venue.clone();

    match trade.kind {
        RouteKind::TakerTaker => {
            trade.phase = TradePhase::Selling;
            if let Some(bid) = quote(&sell_venue, Side::Bid) {
                trade.close(
                    at,
                    &sell_venue,
                    bid.price,
                    Some(bid.merchant),
                    Decimal::ZERO,
                    CloseReason::Sold,
                );
            } else if at >= trade.usdt_ready_at + minutes(bot.sell_timeout_minutes) {
                sell_anywhere(trade, at, books, bot, screener, CloseReason::SoldElsewhere);
            }
        }
        RouteKind::TakerMaker => {
            if trade.listed_price.is_none() {
                let competitors = usable_asks(
                    books,
                    screener,
                    trade.ticket_usdt,
                    bot.payment.as_deref(),
                    bot.open_only,
                    &sell_venue,
                );
                match quote(&sell_venue, Side::Ask) {
                    Some(ask) if competitors >= screener.min_maker_competitors => {
                        trade.phase = TradePhase::Listed;
                        trade.listed_price = Some(ask.price);
                        trade.listed_at = Some(at);
                        trade.best_since = Some(at);
                    }
                    _ => {
                        trade.phase = TradePhase::Selling;
                        trade
                            .notes
                            .push("sell book too thin to list into on arrival".into());
                        if let Some(bid) = quote(&sell_venue, Side::Bid) {
                            trade.close(
                                at,
                                &sell_venue,
                                bid.price,
                                Some(bid.merchant),
                                Decimal::ZERO,
                                CloseReason::MakerSkippedThinBook,
                            );
                        } else {
                            sell_anywhere(
                                trade,
                                at,
                                books,
                                bot,
                                screener,
                                CloseReason::MakerSkippedThinBook,
                            );
                        }
                    }
                }
                return;
            }
            let listed = trade.listed_price.unwrap_or_default();
            // Our ad is the best on the book while nobody usable undercuts it.
            let undercut = quote(&sell_venue, Side::Ask).is_some_and(|a| a.price < listed);
            if undercut {
                trade.best_since = None;
            } else if trade.best_since.is_none() {
                trade.best_since = Some(at);
            }
            if let Some(since) = trade.best_since
                && at - since >= minutes(bot.maker_fill_minutes)
            {
                trade.close(
                    at,
                    &sell_venue,
                    listed,
                    None,
                    screener.maker_fee_bps,
                    CloseReason::MakerFilled,
                );
                return;
            }
            let listed_at = trade.listed_at.unwrap_or(at);
            if at >= listed_at + minutes(bot.maker_timeout_minutes) {
                trade
                    .notes
                    .push("listed ad never filled; dumped to the best bid".into());
                if let Some(bid) = quote(&sell_venue, Side::Bid) {
                    trade.close(
                        at,
                        &sell_venue,
                        bid.price,
                        Some(bid.merchant),
                        Decimal::ZERO,
                        CloseReason::MakerTimeout,
                    );
                } else {
                    sell_anywhere(trade, at, books, bot, screener, CloseReason::MakerTimeout);
                }
            }
        }
    }
}

/// Sell to the best usable bid on any allowed venue, paying a transfer to get
/// there. Leaves the trade open if no venue has a usable buyer at all.
fn sell_anywhere(
    trade: &mut PaperTrade,
    at: DateTime<Utc>,
    books: &[VenueBook],
    bot: &P2pPaperConfig,
    screener: &P2pScreenerConfig,
    reason: CloseReason,
) {
    let held_on = trade.sell_venue.clone();
    let best = books
        .iter()
        .filter(|b| bot.allows(&b.venue))
        .filter_map(|b| {
            let bid = best_quote(
                books,
                screener,
                trade.ticket_usdt,
                bot.payment.as_deref(),
                bot.open_only,
                &b.venue,
                Side::Bid,
            )?;
            // Another move costs another withdrawal; compare after it.
            let held = if b.venue == held_on {
                trade.usdt_held
            } else {
                trade.usdt_held - screener.transfer_fee_usdt
            };
            Some((held * bid.price, held, b.venue.clone(), bid))
        })
        .max_by_key(|(proceeds, ..)| *proceeds);
    match best {
        Some((_, held, venue, bid)) => {
            if venue != held_on {
                trade
                    .notes
                    .push(format!("moved to {venue} to find a buyer"));
            }
            trade.usdt_held = held;
            trade.close(
                at,
                &venue,
                bid.price,
                Some(bid.merchant),
                Decimal::ZERO,
                reason,
            );
        }
        None => {
            if !trade.notes.iter().any(|n| n.starts_with("no usable buyer")) {
                trade.notes.push("no usable buyer on any venue yet".into());
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Summary.
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct PaperSummary {
    pub trades_closed: usize,
    pub trades_open: usize,
    pub wins: usize,
    pub losses: usize,
    pub total_pnl_fiat: Decimal,
    pub avg_expected_net_bps: Option<Decimal>,
    pub avg_realized_net_bps: Option<Decimal>,
    /// Realized minus expected, averaged: how much the screener overstates.
    pub avg_slippage_bps: Option<Decimal>,
    pub by_reason: BTreeMap<String, usize>,
    /// Closed trades per route (`kind buy->sell`) with their total P&L.
    pub by_route: BTreeMap<String, (usize, Decimal)>,
}

pub fn summarize(trades: &[PaperTrade]) -> PaperSummary {
    let mut s = PaperSummary::default();
    let closed: Vec<&PaperTrade> = trades.iter().filter(|t| !t.is_open()).collect();
    s.trades_open = trades.len() - closed.len();
    s.trades_closed = closed.len();
    let mut expected = Decimal::ZERO;
    let mut realized = Decimal::ZERO;
    for t in &closed {
        let pnl = t.pnl_fiat.unwrap_or_default();
        s.total_pnl_fiat += pnl;
        if pnl > Decimal::ZERO {
            s.wins += 1;
        } else {
            s.losses += 1;
        }
        expected += t.expected_net_bps;
        realized += t.realized_net_bps.unwrap_or_default();
        if let Some(reason) = t.close_reason {
            let key = serde_json::to_value(reason)
                .ok()
                .and_then(|v| v.as_str().map(String::from))
                .unwrap_or_default();
            *s.by_reason.entry(key).or_default() += 1;
        }
        let route = format!(
            "{} {}->{}",
            if t.kind == RouteKind::TakerTaker {
                "taker"
            } else {
                "maker"
            },
            t.buy_venue,
            t.sell_venue
        );
        let entry = s.by_route.entry(route).or_insert((0, Decimal::ZERO));
        entry.0 += 1;
        entry.1 += pnl;
    }
    if !closed.is_empty() {
        let n = Decimal::from(closed.len());
        s.avg_expected_net_bps = Some((expected / n).round_dp(1));
        s.avg_realized_net_bps = Some((realized / n).round_dp(1));
        s.avg_slippage_bps = Some(((realized - expected) / n).round_dp(1));
    }
    s.total_pnl_fiat = s.total_pnl_fiat.round_dp(2);
    s
}

// ---------------------------------------------------------------------------
// Recording and backtesting.
// ---------------------------------------------------------------------------

/// Append one cycle as a JSON line. A `.gz` path gets one gzip member per
/// line, which concatenates into a valid multi-member file.
pub fn append_cycle(path: &str, cycle: &P2pCycle) -> Result<()> {
    let line = serde_json::to_string(cycle)? + "\n";
    let file = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
        .with_context(|| format!("cannot open {path}"))?;
    if path.ends_with(".gz") {
        let mut gz = flate2::write::GzEncoder::new(file, flate2::Compression::default());
        gz.write_all(line.as_bytes())?;
        gz.finish()?;
    } else {
        let mut file = file;
        file.write_all(line.as_bytes())?;
    }
    Ok(())
}

/// Read a recording, oldest first. Unparseable lines are skipped and counted.
pub fn read_cycles(path: &Path) -> Result<(Vec<P2pCycle>, usize)> {
    let file =
        std::fs::File::open(path).with_context(|| format!("cannot open {}", path.display()))?;
    let reader: Box<dyn BufRead> = if path.extension().is_some_and(|e| e == "gz") {
        Box::new(BufReader::new(flate2::read::MultiGzDecoder::new(file)))
    } else {
        Box::new(BufReader::new(file))
    };
    let mut cycles = Vec::new();
    let mut skipped = 0;
    for line in reader.lines() {
        let line = line?;
        if line.trim().is_empty() {
            continue;
        }
        match serde_json::from_str::<P2pCycle>(&line) {
            Ok(cycle) if cycle.screened_at.is_some() => cycles.push(cycle),
            _ => skipped += 1,
        }
    }
    cycles.sort_by_key(|c| c.screened_at);
    Ok((cycles, skipped))
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BacktestReport {
    pub config: P2pPaperConfig,
    pub cycles: usize,
    pub skipped_lines: usize,
    pub from: Option<DateTime<Utc>>,
    pub to: Option<DateTime<Utc>>,
    pub summary: PaperSummary,
    pub trades: Vec<PaperTrade>,
}

/// Replay `cycles` through the engine with one bot's rules.
pub fn backtest(
    bot: &P2pPaperConfig,
    screener: &P2pScreenerConfig,
    cycles: &[P2pCycle],
    skipped_lines: usize,
) -> BacktestReport {
    let mut open: Vec<PaperTrade> = Vec::new();
    let mut all: BTreeMap<Uuid, PaperTrade> = BTreeMap::new();
    for cycle in cycles {
        for trade in step(bot, screener, cycle, &mut open) {
            all.insert(trade.trade_id, trade);
        }
    }
    let mut trades: Vec<PaperTrade> = all.into_values().collect();
    trades.sort_by_key(|t| t.opened_at);
    BacktestReport {
        config: bot.clone(),
        cycles: cycles.len(),
        skipped_lines,
        from: cycles.first().and_then(|c| c.screened_at),
        to: cycles.last().and_then(|c| c.screened_at),
        summary: summarize(&trades),
        trades,
    }
}

/// `ARB_RUN_MODE=backtest-p2p`: replay `P2P_BACKTEST_IN` with the bot rules in
/// `P2P_BACKTEST_CONFIG` (JSON, any subset of [`P2pPaperConfig`]), print the
/// report, and write it to `P2P_BACKTEST_OUT` if set.
pub fn run_backtest_from_env() -> Result<()> {
    let input = std::env::var("P2P_BACKTEST_IN")
        .context("P2P_BACKTEST_IN must point at a recording made with P2P_RECORD_OUT")?;
    let bot: P2pPaperConfig = match std::env::var("P2P_BACKTEST_CONFIG") {
        Ok(raw) if !raw.trim().is_empty() => {
            serde_json::from_str(&raw).context("P2P_BACKTEST_CONFIG is not valid JSON")?
        }
        _ => P2pPaperConfig::default(),
    };
    let bot = bot.sanitized();
    let (cycles, skipped) = read_cycles(Path::new(&input))?;
    let report = backtest(&bot, &P2pScreenerConfig::from_env(), &cycles, skipped);
    let json = serde_json::to_string_pretty(&report)?;
    if let Ok(out) = std::env::var("P2P_BACKTEST_OUT") {
        std::fs::write(&out, &json).with_context(|| format!("cannot write {out}"))?;
    }
    println!("{json}");
    Ok(())
}

// ---------------------------------------------------------------------------
// Live paper bots.
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct P2pPaperBot {
    pub bot_id: Uuid,
    pub user_id: String,
    pub name: String,
    pub is_active: bool,
    pub config: P2pPaperConfig,
    pub created_at_ms: i64,
    pub updated_at_ms: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct P2pPaperBotRequest {
    #[serde(default)]
    pub bot_id: Option<Uuid>,
    pub name: String,
    #[serde(default)]
    pub is_active: bool,
    #[serde(default)]
    pub config: P2pPaperConfig,
}

/// `P2P_PAPER_BOTS_ENABLED`, on by default: paper bots only simulate, and an
/// inactive bot costs one query per scan.
pub fn paper_bots_enabled() -> bool {
    std::env::var("P2P_PAPER_BOTS_ENABLED")
        .map(|v| {
            !matches!(
                v.trim().to_ascii_lowercase().as_str(),
                "0" | "false" | "no" | "off"
            )
        })
        .unwrap_or(true)
}

/// Advisory-lock key owning the paper runner, separate from the trading
/// leader's so paper bots run whether or not live trading is enabled.
pub const PAPER_LOCK_KEY: i64 = 0x5032_5050_6170_6572_i64;

/// Feed every cycle the screener completes to every active paper bot.
///
/// Runs on every replica but acts only while holding [`PAPER_LOCK_KEY`]:
/// two replicas stepping the same bot would double every trade. A replica
/// without the lock retries on each cycle, so a standby takes over within one
/// scan of the holder dying.
pub fn spawn_paper_runner(pg: crate::database::PgClient, screener: P2pScreener) {
    if !screener.config().enabled {
        warn!("p2p paper bots need the p2p screener on this replica (P2P_SCREENER_ENABLED)");
        return;
    }
    let mut cycles = screener.subscribe();
    let config = screener.config().clone();
    tokio::spawn(async move {
        let mut lock: Option<crate::database::LeaderHandle> = None;
        while cycles.changed().await.is_ok() {
            let cycle: Arc<P2pCycle> = cycles.borrow_and_update().clone();
            if let Some(handle) = lock.as_mut()
                && let Err(error) = handle.ping().await
            {
                warn!(?error, "lost the p2p paper lock; standing by");
                lock = None;
            }
            if lock.is_none() {
                match pg.try_become_leader(PAPER_LOCK_KEY).await {
                    Ok(Some(handle)) => {
                        info!("p2p paper runner holds the lock");
                        lock = Some(handle);
                    }
                    Ok(None) => continue,
                    Err(error) => {
                        warn!(?error, "p2p paper lock unavailable");
                        continue;
                    }
                }
            }
            if let Err(error) = run_bots_once(&pg, &config, &cycle).await {
                warn!(?error, "p2p paper cycle failed");
            }
        }
    });
}

async fn run_bots_once(
    pg: &crate::database::PgClient,
    screener: &P2pScreenerConfig,
    cycle: &P2pCycle,
) -> Result<()> {
    for bot in pg.active_p2p_paper_bots().await? {
        let mut open = pg.open_p2p_paper_trades(bot.bot_id).await?;
        for trade in step(&bot.config, screener, cycle, &mut open) {
            pg.upsert_p2p_paper_trade(bot.bot_id, &bot.user_id, &trade)
                .await?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::p2p_screener::P2pAd;

    fn ad(venue: &str, side: Side, price: Decimal) -> P2pAd {
        P2pAd {
            venue: venue.into(),
            side,
            price,
            available_usdt: dec!(10000),
            min_fiat: dec!(10),
            max_fiat: dec!(10000000),
            payment_methods: vec!["Pix".into()],
            merchant: format!("{venue}-{price}"),
            orders: 500,
            completion_rate: dec!(0.99),
            restrictions: Vec::new(),
        }
    }

    fn book(venue: &str, asks: &[Decimal], bids: &[Decimal]) -> VenueBook {
        VenueBook {
            venue: venue.into(),
            ok: true,
            detail: None,
            note: None,
            asks: asks.iter().map(|p| ad(venue, Side::Ask, *p)).collect(),
            bids: bids.iter().map(|p| ad(venue, Side::Bid, *p)).collect(),
        }
    }

    fn cycle(minute: i64, books: Vec<VenueBook>) -> P2pCycle {
        P2pCycle {
            screened_at: Some(
                DateTime::<Utc>::from_timestamp(1_800_000_000, 0).unwrap() + minutes(minute),
            ),
            books: BTreeMap::from([("BRL".to_string(), books)]),
        }
    }

    /// Okx sells at 5.00, bybit buys at 5.10: a 2% cross-venue route.
    fn wide(bybit_bid: Decimal) -> Vec<VenueBook> {
        vec![
            book("okx", &[dec!(5.00), dec!(5.01), dec!(5.02)], &[dec!(4.98)]),
            book(
                "bybit",
                &[dec!(5.12), dec!(5.13), dec!(5.14)],
                &[bybit_bid, dec!(5.00)],
            ),
        ]
    }

    fn bot() -> P2pPaperConfig {
        P2pPaperConfig {
            venues: vec!["okx".into(), "bybit".into()],
            ..Default::default()
        }
    }

    #[test]
    fn taker_trade_sells_at_the_price_when_coins_arrive_not_when_seen() {
        let screener = P2pScreenerConfig::default();
        let bot = bot();
        let mut open = Vec::new();
        let opened = step(&bot, &screener, &cycle(0, wide(dec!(5.10))), &mut open);
        assert_eq!(opened.len(), 1);
        let t = &opened[0];
        assert_eq!(
            (t.buy_venue.as_str(), t.sell_venue.as_str()),
            ("okx", "bybit")
        );
        assert_eq!(t.buy_price, dec!(5.00));
        assert_eq!(t.usdt_held, dec!(199), "transfer fee taken");
        assert_eq!(t.usdt_ready_at - t.opened_at, minutes(25));

        // Still settling at minute 10, even though the route got better.
        assert!(step(&bot, &screener, &cycle(10, wide(dec!(5.20))), &mut open).is_empty());
        // By minute 25 the bid has fallen to 5.05.
        let closed = step(&bot, &screener, &cycle(25, wide(dec!(5.05))), &mut open);
        let t = closed.iter().find(|t| !t.is_open()).expect("closed");
        assert_eq!(t.sell_price, Some(dec!(5.05)));
        assert_eq!(t.close_reason, Some(CloseReason::Sold));
        // 199 * 5.05 - 200 * 5.00 = 4.95 BRL.
        assert_eq!(t.pnl_fiat, Some(dec!(4.95)));
        assert!(t.realized_net_bps.unwrap() < t.expected_net_bps);
    }

    #[test]
    fn route_that_closes_in_transit_loses_money() {
        let screener = P2pScreenerConfig::default();
        let mut open = Vec::new();
        step(&bot(), &screener, &cycle(0, wide(dec!(5.10))), &mut open);
        // Bybit's best usable bid is now below what was paid.
        let closed = step(&bot(), &screener, &cycle(30, wide(dec!(4.99))), &mut open);
        let t = closed.iter().find(|t| !t.is_open()).unwrap();
        assert!(t.pnl_fiat.unwrap() < Decimal::ZERO);
    }

    #[test]
    fn no_buyer_on_the_sell_venue_reroutes_after_timeout() {
        let screener = P2pScreenerConfig::default();
        let bot = bot();
        let mut open = Vec::new();
        step(&bot, &screener, &cycle(0, wide(dec!(5.10))), &mut open);
        let no_bybit_bids = || {
            vec![
                book("okx", &[dec!(5.00), dec!(5.01), dec!(5.02)], &[dec!(5.03)]),
                book("bybit", &[dec!(5.12), dec!(5.13), dec!(5.14)], &[]),
            ]
        };
        // Arrived at 25 with nobody buying; still waiting at 60.
        step(&bot, &screener, &cycle(25, no_bybit_bids()), &mut open);
        step(&bot, &screener, &cycle(60, no_bybit_bids()), &mut open);
        assert!(open.iter().any(|t| t.phase == TradePhase::Selling));
        let closed = step(&bot, &screener, &cycle(86, no_bybit_bids()), &mut open);
        let t = closed.iter().find(|t| !t.is_open()).unwrap();
        assert_eq!(t.close_reason, Some(CloseReason::SoldElsewhere));
        assert_eq!(t.sold_venue.as_deref(), Some("okx"));
        assert_eq!(t.usdt_held, dec!(198), "a second transfer fee");
    }

    #[test]
    fn maker_fills_after_being_best_long_enough_and_pays_the_fee() {
        let screener = P2pScreenerConfig::default();
        let bot = P2pPaperConfig {
            taker_routes: false,
            maker_routes: true,
            ..bot()
        };
        let mut open = Vec::new();
        let opened = step(&bot, &screener, &cycle(0, wide(dec!(5.00))), &mut open);
        assert_eq!(opened[0].kind, RouteKind::TakerMaker);
        assert_eq!(opened[0].sell_venue, "bybit");
        let listed = step(&bot, &screener, &cycle(25, wide(dec!(5.00))), &mut open);
        assert_eq!(
            listed
                .iter()
                .find(|t| t.trade_id == opened[0].trade_id)
                .unwrap()
                .listed_price,
            Some(dec!(5.12))
        );
        let closed = step(&bot, &screener, &cycle(35, wide(dec!(5.00))), &mut open);
        let t = closed.iter().find(|t| !t.is_open()).unwrap();
        assert_eq!(t.close_reason, Some(CloseReason::MakerFilled));
        // 199 * 5.12 * (1 - 0.002) - 1000.
        assert_eq!(t.pnl_fiat, Some(dec!(16.84)));
    }

    #[test]
    fn undercut_maker_times_out_and_dumps() {
        let screener = P2pScreenerConfig::default();
        let bot = P2pPaperConfig {
            taker_routes: false,
            maker_routes: true,
            ..bot()
        };
        let mut open = Vec::new();
        step(&bot, &screener, &cycle(0, wide(dec!(5.00))), &mut open);
        step(&bot, &screener, &cycle(25, wide(dec!(5.00))), &mut open);
        let undercut = || {
            vec![
                book("okx", &[dec!(5.00), dec!(5.01), dec!(5.02)], &[dec!(4.98)]),
                book(
                    "bybit",
                    &[dec!(5.06), dec!(5.07), dec!(5.08)],
                    &[dec!(5.02)],
                ),
            ]
        };
        for minute in [30, 50, 70] {
            step(&bot, &screener, &cycle(minute, undercut()), &mut open);
        }
        let closed = step(&bot, &screener, &cycle(86, undercut()), &mut open);
        let t = closed.iter().find(|t| !t.is_open()).unwrap();
        assert_eq!(t.close_reason, Some(CloseReason::MakerTimeout));
        assert_eq!(t.sell_price, Some(dec!(5.02)));
    }

    #[test]
    fn one_position_per_route_and_capacity_respected() {
        let screener = P2pScreenerConfig::default();
        let bot = P2pPaperConfig {
            max_open_trades: 3,
            ..bot()
        };
        let mut open = Vec::new();
        step(&bot, &screener, &cycle(0, wide(dec!(5.10))), &mut open);
        step(&bot, &screener, &cycle(1, wide(dec!(5.10))), &mut open);
        // okx->bybit is already held and every other route loses money, so
        // spare capacity alone must not open a duplicate.
        assert_eq!(open.len(), 1);
    }

    #[test]
    fn summary_compares_expected_with_realized() {
        let screener = P2pScreenerConfig::default();
        let cycles = vec![
            cycle(0, wide(dec!(5.10))),
            cycle(25, wide(dec!(5.05))),
            cycle(26, wide(dec!(5.10))),
            cycle(51, wide(dec!(4.99))),
        ];
        let report = backtest(&bot(), &screener, &cycles, 0);
        assert_eq!(report.summary.trades_closed, 2);
        assert_eq!(report.summary.wins, 1);
        assert_eq!(report.summary.losses, 1);
        assert!(report.summary.avg_slippage_bps.unwrap() < Decimal::ZERO);
        assert_eq!(report.summary.by_reason.get("sold"), Some(&2));
    }

    #[test]
    fn recording_round_trips_plain_and_gzip() {
        let dir = std::env::temp_dir().join(format!("p2p-rec-{}", Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        for name in ["rec.jsonl", "rec.jsonl.gz"] {
            let path = dir.join(name);
            let p = path.to_str().unwrap();
            append_cycle(p, &cycle(1, wide(dec!(5.1)))).unwrap();
            append_cycle(p, &cycle(0, wide(dec!(5.1)))).unwrap();
            let (cycles, skipped) = read_cycles(&path).unwrap();
            assert_eq!((cycles.len(), skipped), (2, 0));
            assert!(
                cycles[0].screened_at < cycles[1].screened_at,
                "sorted on read"
            );
        }
        std::fs::remove_dir_all(dir).ok();
    }

    #[test]
    fn config_is_sanitized() {
        let c = P2pPaperConfig {
            fiat: "brl ".into(),
            ticket_usdt: dec!(1),
            payment: Some("PIX".into()),
            venues: vec!["OKX".into(), "nowhere".into()],
            taker_routes: false,
            maker_routes: false,
            max_open_trades: 99,
            ..Default::default()
        }
        .sanitized();
        assert_eq!(c.fiat, "BRL");
        assert_eq!(c.ticket_usdt, dec!(10));
        assert_eq!(c.payment.as_deref(), Some("pix"));
        assert_eq!(c.venues, vec!["okx"]);
        assert!(c.taker_routes);
        assert_eq!(c.max_open_trades, 10);
    }
}
