//! P2P (peer-to-peer fiat <-> USDT) arbitrage scanner.
//!
//! Reads the public P2P ad books of seven venues (see
//! [`crate::p2p_venues::VENUES`]) for a list of fiat currencies and ranks the
//! routes between them: buy USDT from one advertiser, sell it to another.
//! Public data only - no credentials, no database - and signals only: a P2P
//! trade settles by a bank transfer between two people, which no bot can
//! place on the user's behalf.
//!
//! # Vocabulary
//!
//! Every venue names sides from a different point of view. Everything here is
//! from the user's side of the table:
//!
//! * **ask** - an advertiser selling USDT; the price the user *pays* to buy.
//! * **bid** - an advertiser buying USDT; the price the user *receives*.
//!
//! # What this layer must get right
//!
//! **Junk ads.** The cheapest ask on a book is routinely a 2-USDT ad from an
//! account with two lifetime orders, priced 20% under market. Ads are
//! qualified on the advertiser's completion rate and order count before any
//! price is read.
//!
//! **Outliers.** Reputable advertisers also post ads far off market that only
//! a narrow set of takers can accept: a live MEXC ARS book showed sell ads at
//! 1478 and buy ads at 1800 against a market near 1604, which reads as a 21%
//! same-venue arbitrage. Any ad further than `max_outlier_bps` from the
//! cross-venue median for its fiat is excluded and counted.
//!
//! **Restrictions.** Where a venue publishes who may take an ad (account age,
//! completed orders, KYC country), the terms are carried on the ad and shown
//! on every route that uses it; `open_only` drops those ads entirely.
//!
//! **Ticket size.** A P2P ad is one counterparty with a minimum and maximum
//! order in fiat and a finite balance, so every view is computed for an
//! explicit ticket and an ad that cannot fill it is skipped.
//!
//! **What "profit" costs.** Moving USDT between venues is an on-chain
//! withdrawal with a fee, and the taker-to-maker route pays a maker fee and
//! only earns if the ad fills before the market moves. Both are charged.

use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::sync::Arc;
use std::time::{Duration, Instant};

use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::sync::{RwLock, Semaphore};
use tokio::task::JoinSet;
use tokio::time::MissedTickBehavior;
use tracing::{info, warn};

use crate::exchanges::http_client::{json_decimal, json_or_status};
use crate::p2p_venues::{VENUES, VenueClients, unpublished_side};

/// The asset every book is read for. USDT is where P2P volume actually is.
pub const ASSET: &str = "USDT";

/// Qualified ads per side per venue shipped to the UI as the visible book.
const BOOK_PREVIEW: usize = 5;

/// History points returned with a view. The tracker keeps a day at the scan
/// interval; the view thins it to this many so the payload stays small.
const HISTORY_POINTS: usize = 288;

/// User-side direction of an ad.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Side {
    /// Advertiser sells USDT - the user buys here.
    Ask,
    /// Advertiser buys USDT - the user sells here.
    Bid,
}

/// One advertisement, normalized across venues.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct P2pAd {
    pub venue: String,
    pub side: Side,
    /// Fiat per USDT.
    pub price: Decimal,
    /// USDT the advertiser still has on offer (asks) or still wants (bids).
    pub available_usdt: Decimal,
    /// Per-order limits, in fiat.
    pub min_fiat: Decimal,
    pub max_fiat: Decimal,
    pub payment_methods: Vec<String>,
    pub merchant: String,
    /// The venue's recent (usually 30-day) or lifetime completed-order count.
    pub orders: u64,
    /// 0..=1.
    pub completion_rate: Decimal,
    /// Who may take this ad, in plain words. Empty when the venue publishes
    /// no terms or the ad has none.
    #[serde(default)]
    pub restrictions: Vec<String>,
}

impl P2pAd {
    fn reputable(&self, config: &P2pScreenerConfig) -> bool {
        self.completion_rate >= config.min_completion_rate && self.orders >= config.min_orders
    }

    /// Whether one order of `ticket_usdt` fits inside this ad's limits.
    fn fits_ticket(&self, ticket_usdt: Decimal) -> bool {
        let ticket_fiat = ticket_usdt * self.price;
        self.available_usdt >= ticket_usdt
            && ticket_fiat >= self.min_fiat
            && (self.max_fiat <= Decimal::ZERO || ticket_fiat <= self.max_fiat)
    }

    fn accepts_payment(&self, payment: Option<&str>) -> bool {
        match payment {
            None => true,
            Some(wanted) => self
                .payment_methods
                .iter()
                .any(|method| normalize_payment(method).contains(wanted)),
        }
    }
}

/// Lowercase alphanumerics only, so `PIX`, `Pix` and `pix` - or `Bank
/// Transfer` and `BankTransfer` - compare equal across venues.
pub fn normalize_payment(raw: &str) -> String {
    raw.chars()
        .filter(char::is_ascii_alphanumeric)
        .map(|c| c.to_ascii_lowercase())
        .collect()
}

/// Both sides of one venue's book for one fiat, as fetched.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VenueBook {
    pub venue: String,
    pub ok: bool,
    pub detail: Option<String>,
    /// A known gap that is not an error, e.g. a side the venue keeps private.
    #[serde(default)]
    pub note: Option<String>,
    pub asks: Vec<P2pAd>,
    pub bids: Vec<P2pAd>,
}

/// One scan of every venue for every fiat. Broadcast to paper bots after each
/// cycle and, when recording is on, written as one JSON line so the backtester
/// can replay it.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct P2pCycle {
    pub screened_at: Option<DateTime<Utc>>,
    /// fiat -> one book per venue.
    pub books: BTreeMap<String, Vec<VenueBook>>,
}

#[derive(Debug, Clone)]
pub struct P2pScreenerConfig {
    pub enabled: bool,
    pub interval: Duration,
    pub fiats: Vec<String>,
    pub default_ticket_usdt: Decimal,
    pub min_completion_rate: Decimal,
    pub min_orders: u64,
    /// Ads further than this from the fiat's cross-venue median are excluded.
    pub max_outlier_bps: Decimal,
    /// Flat cost of moving USDT between venues, charged once per cross-venue
    /// route. A cheap-network withdrawal is about 1 USDT.
    pub transfer_fee_usdt: Decimal,
    /// Fee charged on a filled maker ad. Venues vary it by fiat and merchant
    /// tier; this is a deliberately conservative flat assumption.
    pub maker_fee_bps: Decimal,
    /// Routes netting less than this are listed as rejected, not candidates.
    pub min_net_bps: Decimal,
    /// Usable sell ads a venue needs before a maker exit there is scored.
    pub min_maker_competitors: usize,
    pub max_routes: usize,
    pub concurrency: usize,
    /// Official FX reference (rates per USD). Empty disables the premium.
    pub fx_url: String,
    pub fx_refresh: Duration,
}

impl Default for P2pScreenerConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            interval: Duration::from_secs(60),
            fiats: [
                "BRL", "ARS", "VES", "COP", "MXN", "PEN", "CLP", "BOB", "EUR", "USD",
            ]
            .map(String::from)
            .to_vec(),
            default_ticket_usdt: dec!(200),
            min_completion_rate: dec!(0.90),
            min_orders: 20,
            max_outlier_bps: dec!(300),
            transfer_fee_usdt: dec!(1),
            maker_fee_bps: dec!(20),
            min_net_bps: dec!(10),
            min_maker_competitors: 3,
            max_routes: 25,
            concurrency: 6,
            fx_url: "https://open.er-api.com/v6/latest/USD".to_string(),
            fx_refresh: Duration::from_secs(3600),
        }
    }
}

impl P2pScreenerConfig {
    pub fn from_env() -> Self {
        let base = Self::default();
        let fiats = std::env::var("P2P_SCREENER_FIATS")
            .ok()
            .map(|raw| {
                raw.split(',')
                    .map(|f| f.trim().to_ascii_uppercase())
                    .filter(|f| f.len() == 3 && f.chars().all(|c| c.is_ascii_alphabetic()))
                    .collect::<Vec<_>>()
            })
            .filter(|list| !list.is_empty())
            .unwrap_or(base.fiats);
        Self {
            enabled: bool_env("P2P_SCREENER_ENABLED", base.enabled),
            interval: Duration::from_secs(
                u64_env("P2P_SCREENER_INTERVAL_SECS", base.interval.as_secs()).clamp(30, 3600),
            ),
            fiats,
            default_ticket_usdt: decimal_env("P2P_SCREENER_TICKET_USDT", base.default_ticket_usdt),
            min_completion_rate: decimal_env(
                "P2P_SCREENER_MIN_COMPLETION",
                base.min_completion_rate,
            ),
            min_orders: u64_env("P2P_SCREENER_MIN_ORDERS", base.min_orders),
            max_outlier_bps: decimal_env("P2P_SCREENER_MAX_OUTLIER_BPS", base.max_outlier_bps),
            transfer_fee_usdt: decimal_env("P2P_TRANSFER_FEE_USDT", base.transfer_fee_usdt),
            maker_fee_bps: decimal_env("P2P_MAKER_FEE_BPS", base.maker_fee_bps),
            min_net_bps: decimal_env("P2P_SCREENER_MIN_NET_BPS", base.min_net_bps),
            min_maker_competitors: u64_env(
                "P2P_SCREENER_MIN_MAKER_COMPETITORS",
                base.min_maker_competitors as u64,
            ) as usize,
            max_routes: base.max_routes,
            concurrency: (u64_env("P2P_SCREENER_CONCURRENCY", base.concurrency as u64) as usize)
                .clamp(1, 16),
            fx_url: std::env::var("P2P_FX_URL").unwrap_or(base.fx_url),
            fx_refresh: base.fx_refresh,
        }
    }
}

fn bool_env(key: &str, fallback: bool) -> bool {
    std::env::var(key)
        .ok()
        .map(|value| {
            !matches!(
                value.trim().to_ascii_lowercase().as_str(),
                "0" | "false" | "no" | "off"
            )
        })
        .unwrap_or(fallback)
}

fn u64_env(key: &str, fallback: u64) -> u64 {
    std::env::var(key)
        .ok()
        .and_then(|value| value.trim().parse().ok())
        .unwrap_or(fallback)
}

fn decimal_env(key: &str, fallback: Decimal) -> Decimal {
    std::env::var(key)
        .ok()
        .and_then(|value| value.trim().parse().ok())
        .unwrap_or(fallback)
}

// ---------------------------------------------------------------------------
// Qualification.
// ---------------------------------------------------------------------------

/// Everything that decides whether one ad may set a price, for one fiat.
struct Gate<'a> {
    config: &'a P2pScreenerConfig,
    ticket: Decimal,
    payment: Option<&'a str>,
    open_only: bool,
    /// Cross-venue median of reputable ads; `None` when too few to trust.
    reference: Option<Decimal>,
}

/// Why an ad was not used, for the exclusion counters.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Exclusion {
    Junk,
    Outlier,
    Restricted,
    Ticket,
    Payment,
}

impl Gate<'_> {
    fn exclusion(&self, ad: &P2pAd) -> Option<Exclusion> {
        if !ad.reputable(self.config) {
            return Some(Exclusion::Junk);
        }
        if let Some(reference) = self.reference
            && bps((ad.price - reference).abs(), reference) > self.config.max_outlier_bps
        {
            return Some(Exclusion::Outlier);
        }
        if self.open_only && !ad.restrictions.is_empty() {
            return Some(Exclusion::Restricted);
        }
        if !ad.fits_ticket(self.ticket) {
            return Some(Exclusion::Ticket);
        }
        if !ad.accepts_payment(self.payment) {
            return Some(Exclusion::Payment);
        }
        None
    }

    fn admits(&self, ad: &P2pAd) -> bool {
        self.exclusion(ad).is_none()
    }

    fn qualified<'b>(&self, ads: &'b [P2pAd]) -> Vec<&'b P2pAd> {
        ads.iter().filter(|ad| self.admits(ad)).collect()
    }

    fn best_ask<'b>(&self, book: &'b VenueBook) -> Option<&'b P2pAd> {
        self.qualified(&book.asks)
            .into_iter()
            .min_by_key(|a| a.price)
    }

    fn best_bid<'b>(&self, book: &'b VenueBook) -> Option<&'b P2pAd> {
        self.qualified(&book.bids)
            .into_iter()
            .max_by_key(|b| b.price)
    }
}

/// Median price of the reputable ads on every venue, both sides. Needs a
/// handful of ads; a two-ad "median" would let one outlier vouch for another.
fn reference_price(books: &[VenueBook], config: &P2pScreenerConfig) -> Option<Decimal> {
    let mut prices: Vec<Decimal> = books
        .iter()
        .filter(|b| b.ok)
        .flat_map(|b| b.asks.iter().chain(&b.bids))
        .filter(|ad| ad.reputable(config))
        .map(|ad| ad.price)
        .collect();
    if prices.len() < 5 {
        return None;
    }
    prices.sort();
    let mid = prices.len() / 2;
    Some(if prices.len().is_multiple_of(2) {
        (prices[mid - 1] + prices[mid]) / Decimal::TWO
    } else {
        prices[mid]
    })
}

fn bps(numerator: Decimal, denominator: Decimal) -> Decimal {
    if denominator <= Decimal::ZERO {
        Decimal::ZERO
    } else {
        numerator / denominator * dec!(10000)
    }
}

// ---------------------------------------------------------------------------
// Routes.
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RouteKind {
    /// Take the best ask on one venue, take the best bid on another (or the
    /// same). Both prices exist now; the risk is that an ad is pulled or
    /// repriced during the 10-30 minutes a bank transfer takes.
    TakerTaker,
    /// Take the best ask on one venue, then list your own sell ad on the
    /// other just under its best ask. Wider, but only earns if a buyer takes
    /// the ad before the market moves.
    TakerMaker,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct P2pRoute {
    pub rank: usize,
    pub kind: RouteKind,
    pub buy_venue: String,
    pub sell_venue: String,
    pub buy_price: Decimal,
    pub sell_price: Decimal,
    pub buy_merchant: String,
    /// Empty for a maker exit: the counterparty is whoever takes the ad.
    pub sell_merchant: String,
    pub gross_bps: Decimal,
    pub transfer_cost_bps: Decimal,
    pub fee_bps: Decimal,
    pub net_bps: Decimal,
    /// Net profit on one ticket, in fiat.
    pub net_profit_fiat: Decimal,
    /// Terms on either ad that limit who may take it.
    pub restrictions: Vec<String>,
    /// When this route last started clearing the threshold at the default
    /// ticket. `None` when it is not currently open there.
    pub open_since: Option<DateTime<Utc>>,
    /// Minutes between `open_since` and the scan that produced this view.
    pub open_minutes: Option<i64>,
    pub reject_reason: Option<String>,
}

fn route_key(fiat: &str, kind: RouteKind, buy: &str, sell: &str) -> String {
    format!("{fiat}:{kind:?}:{buy}:{sell}")
}

/// Every buy-venue x sell-venue route for one fiat, best net first.
fn score_routes(books: &[VenueBook], gate: &Gate) -> Vec<P2pRoute> {
    let config = gate.config;
    let ticket = gate.ticket;
    // (book, best ask, best bid, usable asks) - the last is the competition a
    // maker ad would list into.
    let bests: Vec<(&VenueBook, Option<&P2pAd>, Option<&P2pAd>, usize)> = books
        .iter()
        .filter(|book| book.ok)
        .map(|book| {
            (
                book,
                gate.best_ask(book),
                gate.best_bid(book),
                gate.qualified(&book.asks).len(),
            )
        })
        .collect();

    let mut routes = Vec::new();
    for (buy_book, ask, _, _) in &bests {
        let Some(ask) = ask else { continue };
        for (sell_book, their_ask, their_bid, their_asks) in &bests {
            let cross = buy_book.venue != sell_book.venue;
            let transfer_cost_bps = if cross {
                bps(config.transfer_fee_usdt, ticket)
            } else {
                Decimal::ZERO
            };

            let mut push = |kind: RouteKind,
                            exit: Option<&P2pAd>,
                            sell_price: Decimal,
                            fee: Decimal,
                            blocked: Option<String>| {
                let gross_bps = bps(sell_price - ask.price, ask.price);
                let net_bps = gross_bps - transfer_cost_bps - fee;
                let reject_reason = if gross_bps <= Decimal::ZERO {
                    Some("sell price below buy price".to_string())
                } else if net_bps < config.min_net_bps {
                    Some(format!(
                        "net below threshold ({} bps < {} bps)",
                        net_bps.round_dp(1),
                        config.min_net_bps.normalize()
                    ))
                } else {
                    blocked
                };
                let mut restrictions: Vec<String> = ask
                    .restrictions
                    .iter()
                    .map(|r| format!("buy: {r}"))
                    .collect();
                if let Some(exit) = exit {
                    restrictions.extend(exit.restrictions.iter().map(|r| format!("sell: {r}")));
                }
                routes.push(P2pRoute {
                    rank: 0,
                    kind,
                    buy_venue: buy_book.venue.clone(),
                    sell_venue: sell_book.venue.clone(),
                    buy_price: ask.price,
                    sell_price,
                    buy_merchant: ask.merchant.clone(),
                    sell_merchant: exit.map(|e| e.merchant.clone()).unwrap_or_default(),
                    gross_bps: gross_bps.round_dp(1),
                    transfer_cost_bps: transfer_cost_bps.round_dp(1),
                    fee_bps: fee.round_dp(1),
                    net_bps: net_bps.round_dp(1),
                    net_profit_fiat: (net_bps / dec!(10000) * ticket * ask.price).round_dp(2),
                    restrictions,
                    open_since: None,
                    open_minutes: None,
                    reject_reason,
                });
            };

            if let Some(bid) = their_bid {
                push(
                    RouteKind::TakerTaker,
                    Some(bid),
                    bid.price,
                    Decimal::ZERO,
                    None,
                );
            }
            // A maker exit on the venue you just bought from re-lists against
            // the very ad you took; it is only meaningful across venues.
            if cross && let Some(their_ask) = their_ask {
                // A lone ad's price is not a market: with nobody competing,
                // there is no evidence buyers take ads at that level at all.
                let blocked = (*their_asks < config.min_maker_competitors).then(|| {
                    format!(
                        "thin book to list into ({their_asks} usable sell ad(s) on {}, need {})",
                        sell_book.venue, config.min_maker_competitors
                    )
                });
                push(
                    RouteKind::TakerMaker,
                    None,
                    their_ask.price,
                    config.maker_fee_bps,
                    blocked,
                );
            }
        }
    }
    routes.sort_by_key(|r| std::cmp::Reverse(r.net_bps));
    routes
}

/// Every route for one fiat under the given filters, best net first. The same
/// scoring the dashboard table uses, for the paper engine.
pub fn plan_routes(
    books: &[VenueBook],
    config: &P2pScreenerConfig,
    ticket: Decimal,
    payment: Option<&str>,
    open_only: bool,
) -> Vec<P2pRoute> {
    let gate = Gate {
        config,
        ticket,
        payment,
        open_only,
        reference: reference_price(books, config),
    };
    score_routes(books, &gate)
}

/// The best usable ad on one venue and side under the given filters.
pub fn best_quote(
    books: &[VenueBook],
    config: &P2pScreenerConfig,
    ticket: Decimal,
    payment: Option<&str>,
    open_only: bool,
    venue: &str,
    side: Side,
) -> Option<P2pAd> {
    let gate = Gate {
        config,
        ticket,
        payment,
        open_only,
        reference: reference_price(books, config),
    };
    let book = books.iter().find(|b| b.ok && b.venue == venue)?;
    match side {
        Side::Ask => gate.best_ask(book),
        Side::Bid => gate.best_bid(book),
    }
    .cloned()
}

/// Usable sell ads on a venue - the competition a maker ad lists into.
pub fn usable_asks(
    books: &[VenueBook],
    config: &P2pScreenerConfig,
    ticket: Decimal,
    payment: Option<&str>,
    open_only: bool,
    venue: &str,
) -> usize {
    let gate = Gate {
        config,
        ticket,
        payment,
        open_only,
        reference: reference_price(books, config),
    };
    books
        .iter()
        .find(|b| b.ok && b.venue == venue)
        .map(|b| gate.qualified(&b.asks).len())
        .unwrap_or(0)
}

/// The cross-venue median for a fiat's books.
pub fn market_reference(books: &[VenueBook], config: &P2pScreenerConfig) -> Option<Decimal> {
    reference_price(books, config)
}

// ---------------------------------------------------------------------------
// Cross-currency (remittance) routes.
// ---------------------------------------------------------------------------

/// Sending money from one fiat to another through USDT: buy USDT with the
/// source fiat on the cheapest venue, sell it for the destination fiat on the
/// richest one, and compare the rate achieved with the official cross rate.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CrossFiatRoute {
    pub to_fiat: String,
    pub buy_venue: String,
    pub buy_price: Decimal,
    pub sell_venue: String,
    pub sell_price: Decimal,
    /// Destination units received per source unit, after the transfer fee.
    pub implied_rate: Decimal,
    /// Destination units per source unit at the official rate.
    pub official_rate: Option<Decimal>,
    /// How much better (+) or worse (-) than the official rate.
    pub vs_official_bps: Option<Decimal>,
}

fn best_across<'a>(books: &'a [VenueBook], gate: &Gate, side: Side) -> Option<&'a P2pAd> {
    let candidates = books.iter().filter(|b| b.ok);
    match side {
        Side::Ask => candidates
            .filter_map(|b| gate.best_ask(b))
            .min_by_key(|a| a.price),
        Side::Bid => candidates
            .filter_map(|b| gate.best_bid(b))
            .max_by_key(|a| a.price),
    }
}

fn cross_fiat_routes(
    raw: &P2pCycle,
    config: &P2pScreenerConfig,
    from: &str,
    ticket: Decimal,
    open_only: bool,
    fx: &HashMap<String, Decimal>,
) -> Vec<CrossFiatRoute> {
    let Some(from_books) = raw.books.get(from) else {
        return Vec::new();
    };
    let from_gate = Gate {
        config,
        ticket,
        payment: None,
        open_only,
        reference: reference_price(from_books, config),
    };
    let Some(ask) = best_across(from_books, &from_gate, Side::Ask) else {
        return Vec::new();
    };
    let mut out: Vec<CrossFiatRoute> = raw
        .books
        .iter()
        .filter(|(to, _)| to.as_str() != from)
        .filter_map(|(to, books)| {
            let gate = Gate {
                config,
                ticket,
                payment: None,
                open_only,
                reference: reference_price(books, config),
            };
            let bid = best_across(books, &gate, Side::Bid)?;
            let transfer = if bid.venue == ask.venue {
                Decimal::ZERO
            } else {
                config.transfer_fee_usdt
            };
            // USDT left after the move, per USDT bought.
            let kept = (ticket - transfer) / ticket;
            let implied = bid.price * kept / ask.price;
            let official = official_cross(fx, from, to);
            Some(CrossFiatRoute {
                to_fiat: to.clone(),
                buy_venue: ask.venue.clone(),
                buy_price: ask.price,
                sell_venue: bid.venue.clone(),
                sell_price: bid.price,
                implied_rate: implied.round_dp(6),
                official_rate: official.map(|o| o.round_dp(6)),
                vs_official_bps: official.map(|o| bps(implied - o, o).round_dp(1)),
            })
        })
        .collect();
    out.sort_by_key(|r| std::cmp::Reverse(r.vs_official_bps.unwrap_or(Decimal::MIN)));
    out
}

/// `to` units per `from` unit at official rates quoted per USD.
fn official_cross(fx: &HashMap<String, Decimal>, from: &str, to: &str) -> Option<Decimal> {
    let per_usd = |code: &str| {
        if code == "USD" {
            Some(Decimal::ONE)
        } else {
            fx.get(code).copied()
        }
    };
    let (from_rate, to_rate) = (per_usd(from)?, per_usd(to)?);
    (from_rate > Decimal::ZERO).then(|| to_rate / from_rate)
}

// ---------------------------------------------------------------------------
// History.
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HistoryPoint {
    pub at: DateTime<Utc>,
    pub p2p_mid: Option<Decimal>,
    pub best_ask: Option<Decimal>,
    pub best_bid: Option<Decimal>,
    pub premium_bps: Option<Decimal>,
    pub best_taker_net_bps: Option<Decimal>,
    pub best_maker_net_bps: Option<Decimal>,
}

/// What earlier cycles saw, at the default ticket with no filters: when each
/// route opened, and a day of per-fiat price points.
#[derive(Default)]
struct Tracker {
    open_since: HashMap<String, DateTime<Utc>>,
    history: HashMap<String, VecDeque<HistoryPoint>>,
}

impl Tracker {
    fn record(
        &mut self,
        raw: &P2pCycle,
        config: &P2pScreenerConfig,
        fx: &HashMap<String, Decimal>,
    ) {
        let Some(at) = raw.screened_at else { return };
        let capacity = (86_400 / config.interval.as_secs().max(1)) as usize;
        let mut still_open = HashMap::new();
        for (fiat, books) in &raw.books {
            let gate = Gate {
                config,
                ticket: config.default_ticket_usdt,
                payment: None,
                open_only: false,
                reference: reference_price(books, config),
            };
            let routes = score_routes(books, &gate);
            for route in routes.iter().filter(|r| r.reject_reason.is_none()) {
                let key = route_key(fiat, route.kind, &route.buy_venue, &route.sell_venue);
                let since = self.open_since.get(&key).copied().unwrap_or(at);
                still_open.insert(key, since);
            }
            let point = HistoryPoint {
                at,
                p2p_mid: gate.reference,
                best_ask: best_across(books, &gate, Side::Ask).map(|a| a.price),
                best_bid: best_across(books, &gate, Side::Bid).map(|b| b.price),
                premium_bps: premium_bps(gate.reference, fx, fiat),
                best_taker_net_bps: routes
                    .iter()
                    .find(|r| r.kind == RouteKind::TakerTaker)
                    .map(|r| r.net_bps),
                best_maker_net_bps: routes
                    .iter()
                    .find(|r| r.kind == RouteKind::TakerMaker)
                    .map(|r| r.net_bps),
            };
            let series = self.history.entry(fiat.clone()).or_default();
            series.push_back(point);
            while series.len() > capacity {
                series.pop_front();
            }
        }
        // A route that stopped clearing loses its start time, so a reopening
        // is reported as new rather than as one long-lived opportunity.
        self.open_since = still_open;
    }

    fn history_for(&self, fiat: &str) -> Vec<HistoryPoint> {
        let Some(series) = self.history.get(fiat) else {
            return Vec::new();
        };
        let step = series.len().div_ceil(HISTORY_POINTS).max(1);
        let mut out: Vec<HistoryPoint> = series.iter().step_by(step).cloned().collect();
        // Always end on the newest point, which a stride can skip.
        if let Some(last) = series.back()
            && out.last().map(|p| p.at) != Some(last.at)
        {
            out.push(last.clone());
        }
        out
    }
}

fn premium_bps(
    p2p_mid: Option<Decimal>,
    fx: &HashMap<String, Decimal>,
    fiat: &str,
) -> Option<Decimal> {
    let official = official_cross(fx, "USD", fiat)?;
    let mid = p2p_mid?;
    Some(bps(mid - official, official).round_dp(1))
}

// ---------------------------------------------------------------------------
// Views.
// ---------------------------------------------------------------------------

/// One venue's position in the selected view.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VenueQuote {
    pub venue: String,
    pub ok: bool,
    pub detail: Option<String>,
    pub note: Option<String>,
    /// Best qualified prices for the ticket; `None` when no ad qualifies.
    pub best_ask: Option<Decimal>,
    pub best_bid: Option<Decimal>,
    /// Ask over bid - what a maker quoting both sides would earn per round.
    pub spread_bps: Option<Decimal>,
    pub asks_read: usize,
    pub bids_read: usize,
    pub asks_qualified: usize,
    pub bids_qualified: usize,
    pub top_asks: Vec<P2pAd>,
    pub top_bids: Vec<P2pAd>,
}

/// Best route per fiat, for the overview strip.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FiatSummary {
    pub fiat: String,
    pub venues_quoting: usize,
    pub p2p_mid: Option<Decimal>,
    pub official_rate: Option<Decimal>,
    /// P2P mid over the official rate - the market's dollar premium.
    pub premium_bps: Option<Decimal>,
    pub best_taker_net_bps: Option<Decimal>,
    pub best_taker_route: Option<String>,
    pub best_maker_net_bps: Option<Decimal>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ExclusionCounts {
    pub junk: usize,
    pub outliers: usize,
    pub restricted: usize,
    pub ticket: usize,
    pub payment: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct P2pView {
    pub screened_at: Option<DateTime<Utc>>,
    pub status: String,
    pub asset: String,
    pub fiat: String,
    pub ticket_usdt: Decimal,
    pub payment: Option<String>,
    pub open_only: bool,
    pub p2p_mid: Option<Decimal>,
    pub official_rate: Option<Decimal>,
    pub fx_updated_at: Option<DateTime<Utc>>,
    pub premium_bps: Option<Decimal>,
    pub fiats: Vec<FiatSummary>,
    /// Every payment method seen in this fiat's books, for the filter.
    pub payment_methods: Vec<String>,
    pub venues: Vec<VenueQuote>,
    pub routes: Vec<P2pRoute>,
    pub rejected_preview: Vec<P2pRoute>,
    pub cross_fiat: Vec<CrossFiatRoute>,
    pub history: Vec<HistoryPoint>,
    pub excluded: ExclusionCounts,
    pub methodology: String,
}

#[derive(Debug, Clone, Default, Deserialize)]
pub struct P2pQuery {
    pub fiat: Option<String>,
    pub ticket_usdt: Option<Decimal>,
    pub payment: Option<String>,
    pub open_only: Option<bool>,
}

pub fn methodology(config: &P2pScreenerConfig) -> String {
    format!(
        "Ads are read from each venue's public P2P book for {ASSET}. An ad is used only if its \
         advertiser has at least {:.0}% completion and {} orders, its price is within {}% of the \
         median across all venues for that currency, it holds enough {ASSET} for the ticket, \
         and the ticket fits its fiat limits. Cross-venue routes are charged {} {ASSET} to move \
         the coins. Maker exits are charged an assumed {} bps maker fee and priced at the \
         venue's current best ask; they only pay if your ad fills before the market moves, and \
         are only scored where at least {} other usable sell ads compete. Taker fees on these P2P desks are zero. Where a venue publishes who may take an ad \
         (account age, completed orders, KYC country) the terms are listed on the route; \
         Bybit, Bitget and HTX publish none, so their ads may carry terms not shown. The \
         premium compares the P2P median with the official rate from a public FX feed. Bank, \
         tax and chargeback costs are not included.",
        config.min_completion_rate * dec!(100),
        config.min_orders,
        (config.max_outlier_bps / dec!(100)).normalize(),
        config.transfer_fee_usdt.normalize(),
        config.maker_fee_bps.normalize(),
        config.min_maker_competitors,
    )
}

#[derive(Default, Clone)]
struct FxSnapshot {
    rates: HashMap<String, Decimal>,
    updated_at: Option<DateTime<Utc>>,
}

fn build_view(
    raw: &P2pCycle,
    config: &P2pScreenerConfig,
    query: &P2pQuery,
    fx: &FxSnapshot,
    tracker: &Tracker,
) -> P2pView {
    let fiat = query
        .fiat
        .as_deref()
        .map(str::to_ascii_uppercase)
        .filter(|f| raw.books.contains_key(f) || config.fiats.contains(f))
        .unwrap_or_else(|| config.fiats.first().cloned().unwrap_or_default());
    let ticket = query
        .ticket_usdt
        .unwrap_or(config.default_ticket_usdt)
        .clamp(dec!(10), dec!(100000));
    let payment = query
        .payment
        .as_deref()
        .map(normalize_payment)
        .filter(|p| !p.is_empty() && p.len() <= 40);
    let open_only = query.open_only.unwrap_or(false);
    let default_params = ticket == config.default_ticket_usdt && payment.is_none() && !open_only;

    let empty = Vec::new();
    let books = raw.books.get(&fiat).unwrap_or(&empty);
    let gate = Gate {
        config,
        ticket,
        payment: payment.as_deref(),
        open_only,
        reference: reference_price(books, config),
    };

    let mut payment_methods = BTreeSet::new();
    let mut excluded = ExclusionCounts::default();
    for book in books {
        for ad in book.asks.iter().chain(&book.bids) {
            payment_methods.extend(ad.payment_methods.iter().cloned());
            match gate.exclusion(ad) {
                Some(Exclusion::Junk) => excluded.junk += 1,
                Some(Exclusion::Outlier) => excluded.outliers += 1,
                Some(Exclusion::Restricted) => excluded.restricted += 1,
                Some(Exclusion::Ticket) => excluded.ticket += 1,
                Some(Exclusion::Payment) => excluded.payment += 1,
                None => {}
            }
        }
    }

    let venues = books
        .iter()
        .map(|book| {
            let mut asks = gate.qualified(&book.asks);
            asks.sort_by_key(|a| a.price);
            let mut bids = gate.qualified(&book.bids);
            bids.sort_by_key(|b| std::cmp::Reverse(b.price));
            let best_ask = asks.first().map(|a| a.price);
            let best_bid = bids.first().map(|b| b.price);
            VenueQuote {
                venue: book.venue.clone(),
                ok: book.ok,
                detail: book.detail.clone(),
                note: book.note.clone(),
                best_ask,
                best_bid,
                spread_bps: best_ask
                    .zip(best_bid)
                    .map(|(ask, bid)| bps(ask - bid, bid).round_dp(1)),
                asks_read: book.asks.len(),
                bids_read: book.bids.len(),
                asks_qualified: asks.len(),
                bids_qualified: bids.len(),
                top_asks: asks.into_iter().take(BOOK_PREVIEW).cloned().collect(),
                top_bids: bids.into_iter().take(BOOK_PREVIEW).cloned().collect(),
            }
        })
        .collect::<Vec<_>>();

    let (mut routes, mut rejected): (Vec<_>, Vec<_>) = score_routes(books, &gate)
        .into_iter()
        .partition(|r| r.reject_reason.is_none());
    routes.truncate(config.max_routes);
    rejected.truncate(config.max_routes);
    for (index, route) in routes.iter_mut().enumerate() {
        route.rank = index + 1;
        // Route age is tracked at the default ticket only; for any other view
        // the same route may not have been open, so claiming an age would lie.
        if default_params {
            route.open_since = tracker
                .open_since
                .get(&route_key(
                    &fiat,
                    route.kind,
                    &route.buy_venue,
                    &route.sell_venue,
                ))
                .copied();
            route.open_minutes = route
                .open_since
                .zip(raw.screened_at)
                .map(|(since, at)| (at - since).num_minutes().max(0));
        }
    }
    for (index, route) in rejected.iter_mut().enumerate() {
        route.rank = index + 1;
    }

    let status = if raw.screened_at.is_none() {
        "warming_up"
    } else {
        match books.iter().filter(|b| !b.ok).count() {
            0 => "ok",
            n if n == books.len() => "unavailable",
            _ => "partial",
        }
    };

    let fiats = raw
        .books
        .iter()
        .map(|(code, books)| {
            let gate = Gate {
                config,
                ticket,
                payment: None,
                open_only,
                reference: reference_price(books, config),
            };
            let routes = score_routes(books, &gate);
            let best_taker = routes.iter().find(|r| r.kind == RouteKind::TakerTaker);
            FiatSummary {
                fiat: code.clone(),
                venues_quoting: books
                    .iter()
                    .filter(|b| b.ok && (!b.asks.is_empty() || !b.bids.is_empty()))
                    .count(),
                p2p_mid: gate.reference,
                official_rate: official_cross(&fx.rates, "USD", code),
                premium_bps: premium_bps(gate.reference, &fx.rates, code),
                best_taker_net_bps: best_taker.map(|r| r.net_bps),
                best_taker_route: best_taker
                    .map(|r| format!("{} -> {}", r.buy_venue, r.sell_venue)),
                best_maker_net_bps: routes
                    .iter()
                    .find(|r| r.kind == RouteKind::TakerMaker)
                    .map(|r| r.net_bps),
            }
        })
        .collect();

    P2pView {
        screened_at: raw.screened_at,
        status: status.to_string(),
        asset: ASSET.to_string(),
        open_only,
        p2p_mid: gate.reference,
        official_rate: official_cross(&fx.rates, "USD", &fiat),
        fx_updated_at: fx.updated_at,
        premium_bps: premium_bps(gate.reference, &fx.rates, &fiat),
        cross_fiat: cross_fiat_routes(raw, config, &fiat, ticket, open_only, &fx.rates),
        history: tracker.history_for(&fiat),
        fiat,
        ticket_usdt: ticket,
        payment,
        fiats,
        payment_methods: payment_methods.into_iter().collect(),
        venues,
        routes,
        rejected_preview: rejected,
        excluded,
        methodology: methodology(config),
    }
}

/// open.er-api.com `latest/USD` response -> currency -> units per USD.
pub fn parse_fx(payload: &Value) -> HashMap<String, Decimal> {
    if payload.get("result").and_then(Value::as_str) != Some("success") {
        return HashMap::new();
    }
    payload
        .get("rates")
        .and_then(Value::as_object)
        .map(|rates| {
            rates
                .iter()
                .filter_map(|(code, rate)| {
                    let rate = json_decimal(rate)?;
                    (rate > Decimal::ZERO).then(|| (code.to_ascii_uppercase(), rate))
                })
                .collect()
        })
        .unwrap_or_default()
}

// ---------------------------------------------------------------------------
// Worker.
// ---------------------------------------------------------------------------

#[derive(Clone)]
pub struct P2pScreener {
    inner: Arc<Inner>,
}

struct Inner {
    config: P2pScreenerConfig,
    venues: VenueClients,
    latest: RwLock<P2pCycle>,
    fx: RwLock<(Option<Instant>, FxSnapshot)>,
    tracker: RwLock<Tracker>,
    /// Latest cycle for subscribers (the paper-bot runner).
    cycles: tokio::sync::watch::Sender<Arc<P2pCycle>>,
    /// `P2P_RECORD_OUT`: append every cycle here for the backtester.
    record_out: Option<String>,
}

impl P2pScreener {
    pub fn from_env() -> Self {
        Self {
            inner: Arc::new(Inner {
                config: P2pScreenerConfig::from_env(),
                venues: VenueClients::new(),
                latest: RwLock::new(P2pCycle::default()),
                fx: RwLock::new((None, FxSnapshot::default())),
                tracker: RwLock::new(Tracker::default()),
                cycles: tokio::sync::watch::channel(Arc::new(P2pCycle::default())).0,
                record_out: std::env::var("P2P_RECORD_OUT")
                    .ok()
                    .map(|p| p.trim().to_string())
                    .filter(|p| !p.is_empty()),
            }),
        }
    }

    pub fn config(&self) -> &P2pScreenerConfig {
        &self.inner.config
    }

    /// Receive every completed cycle. The first value is an empty cycle.
    pub fn subscribe(&self) -> tokio::sync::watch::Receiver<Arc<P2pCycle>> {
        self.inner.cycles.subscribe()
    }

    /// The latest cycle, viewed for one fiat / ticket / payment method.
    pub async fn view(&self, query: &P2pQuery) -> P2pView {
        let raw = self.inner.latest.read().await;
        let fx = self.inner.fx.read().await;
        let tracker = self.inner.tracker.read().await;
        build_view(&raw, &self.inner.config, query, &fx.1, &tracker)
    }

    /// Run one cycle, keep it as the latest, and view it. Used by
    /// `ARB_RUN_MODE=screen-p2p`; later [`Self::view`] calls read this cycle.
    pub async fn screen_once(&self, query: &P2pQuery) -> P2pView {
        self.cycle().await;
        self.view(query).await
    }

    pub fn spawn(&self) {
        if !self.inner.config.enabled {
            info!("p2p screener disabled (P2P_SCREENER_ENABLED)");
            return;
        }
        let worker = self.clone();
        tokio::spawn(async move {
            let mut ticker = tokio::time::interval(worker.inner.config.interval);
            ticker.set_missed_tick_behavior(MissedTickBehavior::Skip);
            loop {
                ticker.tick().await;
                worker.cycle().await;
                crate::telemetry::record_scanner_run("p2p");
            }
        });
    }

    async fn cycle(&self) {
        self.refresh_fx().await;
        let raw = self.fetch_all().await;
        let fx = self.inner.fx.read().await.1.clone();
        self.inner
            .tracker
            .write()
            .await
            .record(&raw, &self.inner.config, &fx.rates);
        if let Some(path) = &self.inner.record_out
            && let Err(error) = crate::p2p_paper::append_cycle(path, &raw)
        {
            warn!(%error, path, "p2p cycle not recorded");
        }
        self.inner.cycles.send_replace(Arc::new(raw.clone()));
        *self.inner.latest.write().await = raw;
    }

    async fn refresh_fx(&self) {
        let config = &self.inner.config;
        if config.fx_url.is_empty() {
            return;
        }
        let due = self
            .inner
            .fx
            .read()
            .await
            .0
            .is_none_or(|at| at.elapsed() >= config.fx_refresh);
        if !due {
            return;
        }
        let result = async {
            let response = self
                .inner
                .venues
                .client()
                .get(&config.fx_url)
                .send()
                .await?;
            crate::p2p_venues::FetchResult::Ok(parse_fx(&json_or_status(response).await?))
        }
        .await;
        let mut slot = self.inner.fx.write().await;
        // Stamp the attempt either way, so a dead feed is retried hourly
        // rather than on every cycle.
        slot.0 = Some(Instant::now());
        match result {
            Ok(rates) if !rates.is_empty() => {
                slot.1 = FxSnapshot {
                    rates,
                    updated_at: Some(Utc::now()),
                }
            }
            Ok(_) => warn!("fx feed returned no rates; premium unavailable"),
            Err(error) => warn!(%error, "fx feed unavailable; premium unavailable"),
        }
    }

    async fn fetch_all(&self) -> P2pCycle {
        let started = Instant::now();
        self.inner.venues.prepare(&self.inner.config.fiats).await;

        // A JoinSet bounded by a semaphore rather than `buffer_unordered`: the
        // stream combinator's closure trips rustc's higher-ranked `Send` check
        // (rust-lang/rust#102211) once the cycle runs inside `tokio::spawn`.
        let permits = Arc::new(Semaphore::new(self.inner.config.concurrency));
        let mut tasks = JoinSet::new();
        for fiat in &self.inner.config.fiats {
            for venue in VENUES {
                let this = self.clone();
                let permits = Arc::clone(&permits);
                let fiat = fiat.clone();
                tasks.spawn(async move {
                    let _permit = permits.acquire_owned().await;
                    let book = this.fetch_book(venue, &fiat).await;
                    (fiat, book)
                });
            }
        }
        let mut books: BTreeMap<String, Vec<VenueBook>> = BTreeMap::new();
        let mut failures = 0usize;
        while let Some(joined) = tasks.join_next().await {
            match joined {
                Ok((fiat, book)) => {
                    if !book.ok {
                        failures += 1;
                    }
                    books.entry(fiat).or_default().push(book);
                }
                Err(error) => warn!(%error, "p2p fetch task failed"),
            }
        }
        for list in books.values_mut() {
            list.sort_by_key(|b| VENUES.iter().position(|v| *v == b.venue));
        }

        if failures > 0 {
            warn!(failures, "p2p screen completed with venue errors");
        }
        info!(
            fiats = books.len(),
            failures,
            elapsed_ms = started.elapsed().as_millis() as u64,
            "p2p screen complete"
        );
        P2pCycle {
            screened_at: Some(Utc::now()),
            books,
        }
    }

    async fn fetch_book(&self, venue: &str, fiat: &str) -> VenueBook {
        let venues = &self.inner.venues;
        let (asks, bids) = tokio::join!(
            venues.fetch_side(venue, fiat, Side::Ask),
            venues.fetch_side(venue, fiat, Side::Bid)
        );
        let detail = [&asks, &bids]
            .iter()
            .find_map(|r| r.as_ref().err().map(|e| e.to_string()));
        let note = [Side::Ask, Side::Bid]
            .into_iter()
            .find_map(|side| unpublished_side(venue, side))
            .map(String::from);
        VenueBook {
            venue: venue.to_string(),
            ok: detail.is_none(),
            detail,
            note,
            asks: asks.unwrap_or_default(),
            bids: bids.unwrap_or_default(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn ad(venue: &str, side: Side, price: Decimal) -> P2pAd {
        P2pAd {
            venue: venue.to_string(),
            side,
            price,
            available_usdt: dec!(1000),
            min_fiat: dec!(10),
            max_fiat: dec!(1000000),
            payment_methods: vec!["Pix".to_string()],
            merchant: format!("{venue}-{price}"),
            orders: 500,
            completion_rate: dec!(0.98),
            restrictions: Vec::new(),
        }
    }

    fn book(venue: &str, asks: Vec<P2pAd>, bids: Vec<P2pAd>) -> VenueBook {
        VenueBook {
            venue: venue.to_string(),
            ok: true,
            detail: None,
            note: None,
            asks,
            bids,
        }
    }

    fn gate(config: &P2pScreenerConfig) -> Gate<'_> {
        Gate {
            config,
            ticket: dec!(200),
            payment: None,
            open_only: false,
            reference: None,
        }
    }

    #[test]
    fn junk_ads_never_set_the_best_price() {
        let mut junk = ad("bybit", Side::Ask, dec!(4.19));
        junk.orders = 2;
        junk.available_usdt = dec!(2.76);
        let b = book(
            "bybit",
            vec![junk, ad("bybit", Side::Ask, dec!(5.20))],
            vec![],
        );
        let config = P2pScreenerConfig::default();
        assert_eq!(
            gate(&config).best_ask(&b).map(|a| a.price),
            Some(dec!(5.20))
        );
    }

    #[test]
    fn outliers_from_reputable_advertisers_are_excluded() {
        // The live MEXC ARS shape: reputable ads at 1478 and 1800 around a
        // market near 1604, which would read as a 21% same-venue spread.
        let mut asks: Vec<P2pAd> = [1604, 1605, 1606]
            .map(|p| ad("okx", Side::Ask, Decimal::from(p)))
            .to_vec();
        asks.push(ad("mexc", Side::Ask, dec!(1478)));
        let bids = vec![
            ad("mexc", Side::Bid, dec!(1800)),
            ad("okx", Side::Bid, dec!(1601)),
            ad("okx", Side::Bid, dec!(1600)),
        ];
        let books = vec![book("okx", asks, bids)];
        let config = P2pScreenerConfig::default();
        let g = Gate {
            reference: reference_price(&books, &config),
            ..gate(&config)
        };
        assert_eq!(g.reference, Some(dec!(1604)));
        assert_eq!(g.best_ask(&books[0]).map(|a| a.price), Some(dec!(1604)));
        assert_eq!(g.best_bid(&books[0]).map(|a| a.price), Some(dec!(1601)));
    }

    #[test]
    fn reference_needs_enough_ads() {
        let books = vec![book("okx", vec![ad("okx", Side::Ask, dec!(5))], vec![])];
        assert!(reference_price(&books, &P2pScreenerConfig::default()).is_none());
    }

    #[test]
    fn open_only_drops_restricted_ads_and_routes_carry_terms() {
        let mut restricted = ad("okx", Side::Ask, dec!(5.10));
        restricted.restrictions = vec!["at least 50 completed orders".into()];
        let books = vec![
            book(
                "okx",
                vec![restricted, ad("okx", Side::Ask, dec!(5.20))],
                vec![],
            ),
            book("bybit", vec![], vec![ad("bybit", Side::Bid, dec!(5.30))]),
        ];
        let config = P2pScreenerConfig::default();
        let open = score_routes(&books, &gate(&config));
        assert_eq!(open[0].buy_price, dec!(5.10));
        assert_eq!(
            open[0].restrictions,
            vec!["buy: at least 50 completed orders"]
        );
        let only = score_routes(
            &books,
            &Gate {
                open_only: true,
                ..gate(&config)
            },
        );
        assert_eq!(only[0].buy_price, dec!(5.20));
        assert!(only[0].restrictions.is_empty());
    }

    #[test]
    fn ad_that_cannot_fill_the_ticket_is_skipped() {
        let mut big_min = ad("okx", Side::Ask, dec!(5.10));
        big_min.min_fiat = dec!(4000);
        let mut thin = ad("okx", Side::Ask, dec!(5.11));
        thin.available_usdt = dec!(50);
        let b = book(
            "okx",
            vec![big_min, thin, ad("okx", Side::Ask, dec!(5.25))],
            vec![],
        );
        let config = P2pScreenerConfig::default();
        assert_eq!(
            gate(&config).best_ask(&b).map(|a| a.price),
            Some(dec!(5.25))
        );
    }

    #[test]
    fn payment_filter_matches_across_venue_spellings() {
        let pix = ad("okx", Side::Ask, dec!(5.2));
        assert!(pix.accepts_payment(Some(&normalize_payment("PIX"))));
        assert!(!pix.accepts_payment(Some("banktransfer")));
        assert!(pix.accepts_payment(None));
    }

    #[test]
    fn cross_venue_route_is_charged_the_transfer() {
        let books = vec![
            book("binance", vec![ad("binance", Side::Ask, dec!(100))], vec![]),
            book("okx", vec![], vec![ad("okx", Side::Bid, dec!(101))]),
        ];
        let config = P2pScreenerConfig::default();
        let routes = score_routes(&books, &gate(&config));
        let route = routes
            .iter()
            .find(|r| r.kind == RouteKind::TakerTaker)
            .expect("taker route");
        assert_eq!(route.gross_bps, dec!(100));
        assert_eq!(route.transfer_cost_bps, dec!(50));
        assert_eq!(route.net_bps, dec!(50));
        assert_eq!(route.net_profit_fiat, dec!(100));
        assert!(route.reject_reason.is_none());
    }

    #[test]
    fn same_venue_taker_round_trip_is_scored_without_transfer() {
        let books = vec![book(
            "bybit",
            vec![ad("bybit", Side::Ask, dec!(5.20))],
            vec![ad("bybit", Side::Bid, dec!(5.18))],
        )];
        let config = P2pScreenerConfig::default();
        let routes = score_routes(&books, &gate(&config));
        assert_eq!(routes.len(), 1, "no maker exit on the venue bought from");
        assert_eq!(routes[0].transfer_cost_bps, Decimal::ZERO);
        assert_eq!(
            routes[0].reject_reason.as_deref(),
            Some("sell price below buy price")
        );
    }

    #[test]
    fn maker_exit_pays_the_maker_fee() {
        let okx_asks = [102, 103, 104]
            .map(|p| ad("okx", Side::Ask, Decimal::from(p)))
            .to_vec();
        let books = vec![
            book("binance", vec![ad("binance", Side::Ask, dec!(100))], vec![]),
            book("okx", okx_asks, vec![]),
        ];
        let config = P2pScreenerConfig::default();
        let routes = score_routes(&books, &gate(&config));
        let maker = routes
            .iter()
            .find(|r| r.kind == RouteKind::TakerMaker && r.buy_venue == "binance")
            .expect("maker route");
        assert_eq!(maker.net_bps, dec!(200) - dec!(50) - config.maker_fee_bps);
        assert!(maker.sell_merchant.is_empty());
        assert!(maker.reject_reason.is_none());
    }

    #[test]
    fn maker_exit_into_a_lone_ad_is_rejected() {
        // The live MXN shape: three venues at 18.11 and one KuCoin ad at 18.43.
        let books = vec![
            book(
                "binance",
                vec![ad("binance", Side::Ask, dec!(18.11))],
                vec![],
            ),
            book("kucoin", vec![ad("kucoin", Side::Ask, dec!(18.43))], vec![]),
        ];
        let config = P2pScreenerConfig::default();
        let maker = score_routes(&books, &gate(&config))
            .into_iter()
            .find(|r| r.kind == RouteKind::TakerMaker && r.sell_venue == "kucoin")
            .expect("maker route");
        assert!(maker.net_bps > config.min_net_bps);
        assert!(
            maker
                .reject_reason
                .as_deref()
                .is_some_and(|r| r.starts_with("thin book to list into"))
        );
    }

    #[test]
    fn failed_venue_is_left_out_of_routes() {
        let mut down = book("okx", vec![], vec![ad("okx", Side::Bid, dec!(200))]);
        down.ok = false;
        let books = vec![
            book("binance", vec![ad("binance", Side::Ask, dec!(100))], vec![]),
            down,
        ];
        let config = P2pScreenerConfig::default();
        assert!(score_routes(&books, &gate(&config)).is_empty());
    }

    fn snapshot(books: Vec<(&str, Vec<VenueBook>)>) -> P2pCycle {
        P2pCycle {
            screened_at: Some(Utc::now()),
            books: books
                .into_iter()
                .map(|(fiat, b)| (fiat.to_string(), b))
                .collect(),
        }
    }

    #[test]
    fn cross_fiat_route_compares_with_official_rate() {
        // Buy USDT at 5 BRL, sell for 1600 ARS; official 5 BRL and 1500 ARS
        // per USD, so 300 ARS per BRL officially.
        let raw = snapshot(vec![
            (
                "BRL",
                vec![book("okx", vec![ad("okx", Side::Ask, dec!(5))], vec![])],
            ),
            (
                "ARS",
                vec![book("okx", vec![], vec![ad("okx", Side::Bid, dec!(1600))])],
            ),
        ]);
        let fx = HashMap::from([
            ("BRL".to_string(), dec!(5)),
            ("ARS".to_string(), dec!(1500)),
        ]);
        let config = P2pScreenerConfig::default();
        let routes = cross_fiat_routes(&raw, &config, "BRL", dec!(200), false, &fx);
        assert_eq!(routes.len(), 1);
        assert_eq!(
            routes[0].implied_rate,
            dec!(320),
            "same venue: no transfer fee"
        );
        assert_eq!(routes[0].official_rate, Some(dec!(300)));
        assert_eq!(routes[0].vs_official_bps, Some(dec!(666.7)));
    }

    #[test]
    fn premium_is_mid_over_official() {
        let fx = HashMap::from([("ARS".to_string(), dec!(1500))]);
        assert_eq!(premium_bps(Some(dec!(1605)), &fx, "ARS"), Some(dec!(700)));
        assert_eq!(premium_bps(Some(dec!(1)), &fx, "USD"), Some(dec!(0)));
        assert!(premium_bps(Some(dec!(5)), &fx, "BRL").is_none());
    }

    #[test]
    fn tracker_keeps_open_since_until_route_closes() {
        let config = P2pScreenerConfig::default();
        let fx = HashMap::new();
        let open_books = vec![
            book("binance", vec![ad("binance", Side::Ask, dec!(100))], vec![]),
            book("okx", vec![], vec![ad("okx", Side::Bid, dec!(101))]),
        ];
        let mut tracker = Tracker::default();
        let mut first = snapshot(vec![("BRL", open_books.clone())]);
        first.screened_at = Some(Utc::now() - chrono::Duration::minutes(5));
        tracker.record(&first, &config, &fx);
        tracker.record(&snapshot(vec![("BRL", open_books)]), &config, &fx);
        let key = route_key("BRL", RouteKind::TakerTaker, "binance", "okx");
        assert_eq!(tracker.open_since.get(&key).copied(), first.screened_at);
        assert_eq!(tracker.history_for("BRL").len(), 2);

        let closed = vec![book(
            "binance",
            vec![ad("binance", Side::Ask, dec!(100))],
            vec![],
        )];
        tracker.record(&snapshot(vec![("BRL", closed)]), &config, &fx);
        assert!(!tracker.open_since.contains_key(&key));
    }

    #[test]
    fn parses_fx_feed() {
        let rates = parse_fx(&json!({"result": "success", "rates": {"BRL": 5.2, "ARS": "1517.5"}}));
        assert_eq!(rates["BRL"], dec!(5.2));
        assert_eq!(rates["ARS"], dec!(1517.5));
        assert!(parse_fx(&json!({"result": "error"})).is_empty());
    }

    #[test]
    fn view_defaults_and_clamps_query() {
        let config = P2pScreenerConfig::default();
        let view = build_view(
            &P2pCycle::default(),
            &config,
            &P2pQuery {
                fiat: Some("xyz".into()),
                ticket_usdt: Some(dec!(1)),
                payment: Some("  ".into()),
                open_only: None,
            },
            &FxSnapshot::default(),
            &Tracker::default(),
        );
        assert_eq!(view.status, "warming_up");
        assert_eq!(view.fiat, config.fiats[0]);
        assert_eq!(view.ticket_usdt, dec!(10));
        assert!(view.payment.is_none());
    }
}
