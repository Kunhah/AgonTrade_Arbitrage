//! Turn "this chain, these DEXes, these trading pairs" into verified venues.
//!
//! # Why this is a server-side step
//!
//! [`crate::dex_verify`] answers "is this one pool, for this one pair, fit to
//! trade?". That is the right question for someone hand-building a venue, but
//! it is not the question a bot form asks. A bot already has a pair list and a
//! trade size; what its operator wants is to tick "Uniswap V3" and "Curve" on
//! Base and have the rest follow.
//!
//! Everything between those two points is knowledge that only exists next to
//! the catalog:
//!
//! * **Which pairs a venue can even hold.** A Curve pool trades its own coins
//!   and nothing else, so a bot running BTC/USDC gets nothing from it - and it
//!   is far better to say that than to save a venue that silently never quotes
//!   the bot's pairs.
//! * **What a pair is called on-chain.** `ETH/USDC` cannot exist in a pool;
//!   the market is `WETH/USDC`. See [`crate::dex_catalog::resolve_token`].
//! * **What size to centre the depth ladder on.** The AMM ladder is exact at
//!   its sample points, so it has to be built around the notional the operator
//!   actually intends to trade or the paper slippage is fiction.
//!
//! Putting this in the frontend would mean a second copy of all three rules,
//! and the moment those copies drift, the venue that verified is not the venue
//! that runs.
//!
//! # Verification is not skipped here
//!
//! Every pair this module returns has been quoted against a live RPC, and the
//! `onchain_config` it hands back is the one that was proven to quote. A pair
//! that fails comes back with its errors attached and no config, so there is
//! no path from "the operator ticked a box" to "an unverified venue is in a
//! running bot".

use std::time::{Duration, Instant};

use futures_util::StreamExt;
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

use crate::dex_catalog::{
    CHAINS, DexVenueSelection, VENUES, chain, resolve_token, split_symbol, venue,
    venue_tradable_tickers,
};
use crate::dex_verify::{DexVerification, verify_selection};

/// How far the nominal size may drift from the operator's notional before the
/// pair is re-quoted at the corrected size. The first quote is taken at a
/// placeholder size purely to learn the price, so some drift is expected; past
/// this much, the depth ladder would be centred somewhere the operator is
/// never going to trade.
const RESIZE_TOLERANCE: Decimal = Decimal::from_parts(2, 0, 0, false, 1); // 0.2

#[derive(Debug, Clone, Deserialize)]
pub struct DexPlanRequest {
    pub chain_id: u64,
    /// Catalog venue keys the operator ticked (`univ3`, `curve3pool`, ...).
    pub venue_keys: Vec<String>,
    /// The bot's canonical pairs (`ETH/USDC`), spelled as every other venue in
    /// the bot spells them.
    pub symbols: Vec<String>,
    /// USD per trade. Sizes the depth ladder and turns gas into bps.
    #[serde(default)]
    pub trade_notional_usd: Option<Decimal>,
}

/// One pair, on one venue, that verified and is ready to save.
#[derive(Debug, Clone, Serialize)]
pub struct DexPlanPair {
    /// The bot-wide symbol this binds to, unchanged.
    pub canonical_symbol: String,
    /// What that pair is called on-chain (`WETH/USDC`). Shown to the operator
    /// because it is not always the same asset spelling they typed.
    pub exchange_symbol: String,
    /// Non-empty when the on-chain token is a *wrapper* rather than the
    /// literal ticker, so the operator can see what they are trading.
    pub token_notes: Vec<String>,
    /// Base-asset size the ladder was centred on.
    pub nominal_size: Option<Decimal>,
    /// Uniswap V3 fee tier this pair actually quoted on, once swept. `None`
    /// for pool kinds that have no tiers (V2 routers, Curve).
    pub fee_tier: Option<u32>,
    pub verification: DexVerification,
}

/// A bot pair this venue cannot trade, and why. Surfaced rather than dropped:
/// a venue that quietly covers one of the bot's three pairs is a venue the
/// operator will misread as covering all three.
#[derive(Debug, Clone, Serialize)]
pub struct DexPlanSkip {
    pub canonical_symbol: String,
    pub reason: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct DexPlanVenue {
    pub venue_key: String,
    pub venue_name: String,
    pub chain_id: u64,
    /// Simulated detect-to-fill latency for this venue, in ms: a swap lands a
    /// block later, not a CEX round trip later.
    pub block_latency_ms: u64,
    pub pairs: Vec<DexPlanPair>,
    pub skipped: Vec<DexPlanSkip>,
    /// Set when the venue itself could not be resolved at all.
    pub error: Option<String>,
}

impl DexPlanVenue {
    /// A venue is usable only if at least one of the bot's pairs verified on
    /// it. Anything less would join the bot as a venue that never quotes.
    pub fn is_usable(&self) -> bool {
        self.pairs.iter().any(|pair| pair.verification.ok)
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct DexPlan {
    pub chain_id: u64,
    pub chain_name: String,
    pub native_symbol: String,
    pub venues: Vec<DexPlanVenue>,
    /// Whole-request failures (unknown chain, no pairs given).
    pub errors: Vec<String>,
}

impl DexPlan {
    fn failed(chain_id: u64, error: String) -> Self {
        Self {
            chain_id,
            chain_name: format!("chain {chain_id}"),
            native_symbol: String::new(),
            venues: Vec::new(),
            errors: vec![error],
        }
    }
}

/// Catalog venues on `chain_id`, in catalog order. What the chain dropdown
/// narrows the venue list to.
pub fn venues_on_chain(chain_id: u64) -> Vec<&'static crate::dex_catalog::CatalogVenue> {
    VENUES
        .iter()
        .filter(|entry| entry.chain_id == chain_id)
        .collect()
}

/// Chains that have at least one venue. A chain with no venue is a dead entry
/// in a dropdown.
pub fn selectable_chains() -> Vec<&'static crate::dex_catalog::ChainInfo> {
    CHAINS
        .iter()
        .filter(|info| VENUES.iter().any(|venue| venue.chain_id == info.chain_id))
        .collect()
}

/// Resolve and live-verify every (venue, pair) combination in `request`.
///
/// Verification runs sequentially on purpose. These are public RPC endpoints
/// and a plan can fan out to a dozen quotes; firing them concurrently is the
/// fastest way to get rate-limited into a false "this venue does not quote"
/// verdict, which is precisely the wrong answer to be wrong about.
pub async fn plan(request: &DexPlanRequest) -> DexPlan {
    let Some(chain_info) = chain(request.chain_id) else {
        return DexPlan::failed(
            request.chain_id,
            format!("unsupported chain id {}", request.chain_id),
        );
    };

    let symbols: Vec<String> = request
        .symbols
        .iter()
        .map(|symbol| symbol.trim().to_uppercase())
        .filter(|symbol| !symbol.is_empty())
        .collect();

    let mut errors = Vec::new();
    if symbols.is_empty() {
        errors.push(
            "no trading pairs to check - add the bot's pairs before choosing on-chain venues"
                .to_string(),
        );
    }

    // One price lookup for the whole plan rather than one per pair: gas is
    // priced in the chain's native token and that price is the same for every
    // venue on it.
    let native_price = match crate::dex_catalog::native_price_symbol(request.chain_id) {
        Some(symbol) => crate::gas_oracle::native_price_usd_verifying(symbol).await,
        None => None,
    };

    // Chain-level circuit breaker, scoped to this one request.
    //
    // A pair comes back `unreachable` only when *every* endpoint in the chain's
    // pool failed at the transport layer - which is a verdict about the chain,
    // not about the pair. Yet the sweep is per-pair, so a chain that cannot be
    // reached at all is probed once per pair per venue, each probe paying the
    // full connect budget on every endpoint twice over (the quote and the depth
    // ladder). On a five-venue selection that is minutes of waiting to be told
    // the same thing a dozen times, and it is what made the picker time out
    // rather than answer.
    //
    // Endpoint benching cannot do this job: it deliberately reorders without
    // ever removing, so that a stale bench can never strand a chain. That is
    // the right call for the trading loop and the wrong one here, so the
    // short-circuit lives in the request instead - it cannot outlive the plan,
    // and the next plan starts clean.
    let mut consecutive_unreachable = 0usize;
    let mut chain_unreachable = false;

    // Started *after* the gas-token price lookup above, which has a bounded
    // budget of its own. Charging its time to the pair loop would mean a slow
    // price source silently eats the budget for the answers the operator
    // actually asked for.
    let deadline = Instant::now() + PLAN_BUDGET;

    let mut venues = Vec::with_capacity(request.venue_keys.len());
    for venue_key in &request.venue_keys {
        let Some(catalog_venue) = venue(request.chain_id, venue_key) else {
            venues.push(DexPlanVenue {
                venue_key: venue_key.clone(),
                venue_name: venue_key.clone(),
                chain_id: request.chain_id,
                block_latency_ms: chain_info.block_latency_ms,
                pairs: Vec::new(),
                skipped: Vec::new(),
                error: Some(format!("no venue '{venue_key}' on {}", chain_info.name)),
            });
            continue;
        };

        // Resolution is pure catalog arithmetic, so it happens up front and
        // off the network: it decides which pairs are worth a round trip at
        // all, and a pair this venue cannot hold should never cost one.
        let mut resolved_pairs = Vec::with_capacity(symbols.len());
        let mut skipped = Vec::new();
        for canonical in &symbols {
            match resolve_pair(request.chain_id, catalog_venue, canonical) {
                Ok(resolved) => resolved_pairs.push((canonical, resolved)),
                Err(reason) => skipped.push(DexPlanSkip {
                    canonical_symbol: canonical.clone(),
                    reason,
                }),
            }
        }

        // A venue's pairs are checked together. They share nothing - different
        // pools, different tokens, no ordering between them - and checked one
        // after another they turned the plan into the sum of every pair on
        // every venue, which is the arithmetic that ran out of budget and made
        // healthy venues report "not checked".
        //
        // Each pair starts its calls on a different endpoint, and its ladder
        // spreads from there, so the concurrency lands across providers
        // instead of stacking onto the fastest one and earning a 429.
        let pairs: Vec<DexPlanPair> = if chain_unreachable {
            resolved_pairs
                .iter()
                .map(|(canonical, resolved)| {
                    not_probed_pair(
                        request,
                        venue_key,
                        resolved,
                        canonical,
                        chain_info.name,
                        NotProbed::ChainUnreachable,
                    )
                })
                .collect()
        } else {
            let checks: Vec<_> = resolved_pairs
                .iter()
                .enumerate()
                .map(|(index, (canonical, resolved))| async move {
                    // The remaining budget is enforced *around* the check, not
                    // merely consulted before it. A pre-check alone bounds
                    // nothing: one pair can spend a four-tier sweep and two
                    // depth ladders after passing it, and each of those has
                    // only its own per-call ceiling. That is how a plan started
                    // well inside its budget still blew the caller's HTTP
                    // deadline and returned nothing.
                    let remaining = deadline.saturating_duration_since(Instant::now());
                    if remaining.is_zero() {
                        return not_probed_pair(
                            request,
                            venue_key,
                            resolved,
                            canonical,
                            chain_info.name,
                            NotProbed::OutOfTime,
                        );
                    }
                    let checked = tokio::time::timeout(
                        remaining,
                        // Stagger each pair by one endpoint, so pair 0's
                        // ladder and pair 1's do not begin on the same
                        // provider. A wider stride would be tidier to read
                        // but aliases against the spread window and lands
                        // two pairs back on the same starting endpoint.
                        crate::exchanges::onchain::with_rpc_slot(
                            index,
                            verify_pair(request, venue_key, resolved, native_price, canonical),
                        ),
                    )
                    .await;
                    match checked {
                        Ok(pair) => pair,
                        Err(_) => not_probed_pair(
                            request,
                            venue_key,
                            resolved,
                            canonical,
                            chain_info.name,
                            NotProbed::OutOfTime,
                        ),
                    }
                })
                .collect();
            futures_util::stream::iter(checks)
                .buffered(MAX_PAIRS_IN_FLIGHT)
                .collect()
                .await
        };

        // The circuit breaker reads the batch after the fact rather than
        // during it. `unreachable` means every endpoint in the pool failed at
        // the transport layer, which is a verdict about the chain and not
        // about the pair - so a whole venue's worth of it is stronger evidence
        // than the streak this was built to count, not weaker.
        for pair in &pairs {
            if pair.verification.unreachable {
                consecutive_unreachable += 1;
                chain_unreachable = consecutive_unreachable >= UNREACHABLE_STREAK;
            } else {
                consecutive_unreachable = 0;
            }
        }

        venues.push(DexPlanVenue {
            venue_key: venue_key.clone(),
            venue_name: catalog_venue.name.to_string(),
            chain_id: request.chain_id,
            block_latency_ms: chain_info.block_latency_ms,
            pairs,
            skipped,
            error: None,
        });
    }

    DexPlan {
        chain_id: request.chain_id,
        chain_name: chain_info.name.to_string(),
        native_symbol: chain_info.native_symbol.to_string(),
        venues,
        errors,
    }
}

/// A canonical pair mapped onto a venue's on-chain tokens.
#[derive(Debug)]
struct ResolvedPair {
    exchange_symbol: String,
    notes: Vec<String>,
}

/// Map `canonical` onto the tokens this venue holds, or explain why it cannot
/// trade it. The explanation is the product here: "Curve 2pool holds USDC.e,
/// not USDC" is a sentence an operator can act on, and it is the difference
/// between a venue they knowingly skipped and one that silently did nothing.
fn resolve_pair(
    chain_id: u64,
    catalog_venue: &crate::dex_catalog::CatalogVenue,
    canonical: &str,
) -> Result<ResolvedPair, String> {
    let Some((base, quote)) = split_symbol(canonical) else {
        return Err(format!("'{canonical}' is not a BASE/QUOTE pair"));
    };

    let tradable = venue_tradable_tickers(catalog_venue);
    let mut sides = Vec::with_capacity(2);
    let mut notes = Vec::new();
    for ticker in [base, quote] {
        let Some((token, exact)) = resolve_token(chain_id, ticker) else {
            let elsewhere = crate::dex_catalog::other_chains_with_token(chain_id, ticker);
            return Err(if elsewhere.is_empty() {
                format!("{ticker} has no token in the catalog on this chain")
            } else {
                format!(
                    "{ticker} has no token in the catalog on this chain - it does on {}",
                    elsewhere.join(", ")
                )
            });
        };
        // For an index-addressed pool the pair must be *in the pool*; being on
        // the chain is not enough.
        if let Some(coins) = tradable {
            if !coins
                .iter()
                .any(|coin| coin.eq_ignore_ascii_case(token.symbol))
            {
                return Err(format!(
                    "{} holds {} - it cannot trade {ticker}",
                    catalog_venue.name,
                    coins.join(", ")
                ));
            }
        }
        if !exact {
            notes.push(format!(
                "{ticker} trades on-chain as {} (ERC-20 wrapper)",
                token.symbol
            ));
        }
        if let Some(note) = token.note {
            notes.push(format!("{}: {note}", token.symbol));
        }
        sides.push(token.symbol);
    }

    Ok(ResolvedPair {
        exchange_symbol: format!("{}/{}", sides[0], sides[1]),
        notes,
    })
}

/// Quote one pair, then re-quote it centred on the operator's actual size.
///
/// The first quote has to happen at an arbitrary size because the size the
/// operator wants is denominated in dollars and the price is what we are about
/// to learn. Once it is known, the ladder is rebuilt around the real trade -
/// which matters because an AMM ladder is exact only at its sample points, so
/// one centred on 1 WETH tells you nothing honest about filling 0.02 of one.
/// How many consecutive whole-pool transport failures declare the chain dead.
///
/// One is nearly enough - a single `unreachable` already means every endpoint
/// failed - but two costs one extra probe and rules out the case where a lone
/// pair trips something endpoint-specific. Beyond that the evidence stops
/// improving and only the waiting grows.
const UNREACHABLE_STREAK: usize = 2;

/// How many of a venue's pairs are checked at once.
///
/// A cap, not a target - most selections have fewer pairs than this and simply
/// run all of them. It exists for the operator who points fifteen pairs at one
/// chain: each pair's depth ladder is itself six concurrent quotes, so
/// uncapped that selection would put ninety calls in flight at once and earn
/// exactly the rate limit that turns a healthy venue into a false "does not
/// quote". Four pairs times six rungs, spread across the four fastest
/// endpoints, is about six concurrent calls per provider.
const MAX_PAIRS_IN_FLIGHT: usize = 4;

/// Wall-clock ceiling for one whole plan.
///
/// A plan is not one call - a Uniswap V3 pair costs a four-tier sweep, then a
/// quote, then a fourteen-rung depth ladder, and then frequently all of that
/// again at the resized notional. Three venues x three pairs is several hundred
/// sequential `eth_call`s, and on a chain answering slowly that arithmetic
/// exceeds any HTTP timeout the caller can reasonably set.
///
/// So the plan bounds *itself*, below the caller's own deadline, and returns
/// what it has. This is the difference between an operator seeing "these two
/// venues verified, the third ran out of time" and seeing nothing at all - and
/// nothing at all is what a transport timeout gives them, with no way to tell
/// it apart from the service being down.
const PLAN_BUDGET: Duration = Duration::from_secs(135);

/// Why a pair was never asked. Both reasons produce an `unreachable` report -
/// nothing was learned about the pool either way - but an operator's next move
/// differs, so the sentence has to.
enum NotProbed {
    /// Every endpoint in the chain's pool had already failed at the transport
    /// layer, so there was nobody left to ask.
    ChainUnreachable,
    /// The plan hit its own wall clock with pairs still queued.
    OutOfTime,
}

fn not_probed_pair(
    request: &DexPlanRequest,
    venue_key: &str,
    resolved: &ResolvedPair,
    canonical: &str,
    chain_name: &str,
    why: NotProbed,
) -> DexPlanPair {
    let selection = DexVenueSelection {
        chain_id: request.chain_id,
        venue_key: venue_key.to_string(),
        symbol: resolved.exchange_symbol.clone(),
        fee_tier: None,
        quote_amount: None,
        gas_cost_usd: None,
        rpc_url: None,
    };
    let reason = match why {
        NotProbed::ChainUnreachable => format!(
            "not checked: every {chain_name} RPC endpoint had already failed at the transport \
             layer for the pairs before this one, so this pool was not asked. Retry once the \
             chain is reachable from here."
        ),
        NotProbed::OutOfTime => format!(
            "not checked: this plan ran out of its {}s budget before reaching this pool. Nothing \
             here says the venue is misconfigured - re-check with fewer venues or pairs selected, \
             or retry now that {chain_name}'s slow endpoints are benched.",
            PLAN_BUDGET.as_secs()
        ),
    };
    DexPlanPair {
        canonical_symbol: canonical.to_string(),
        exchange_symbol: resolved.exchange_symbol.clone(),
        token_notes: resolved.notes.clone(),
        nominal_size: None,
        fee_tier: None,
        verification: DexVerification::not_probed(&selection, reason),
    }
}

async fn verify_pair(
    request: &DexPlanRequest,
    venue_key: &str,
    resolved: &ResolvedPair,
    native_price: Option<Decimal>,
    canonical: &str,
) -> DexPlanPair {
    let mut selection = DexVenueSelection {
        chain_id: request.chain_id,
        venue_key: venue_key.to_string(),
        symbol: resolved.exchange_symbol.clone(),
        fee_tier: None,
        quote_amount: None,
        gas_cost_usd: None,
        rpc_url: None,
    };

    // On Uniswap V3 the pair does not pick the pool - the fee tier does, and
    // the catalog can only guess which tier this pair's liquidity sits on. A
    // wrong guess reverts and the venue reports itself unquotable even though
    // the market is right there on another tier, so find the live tier before
    // spending a full verification on it. `None` for every other pool kind.
    let sweep = crate::dex_verify::best_fee_tier(&selection).await;
    let swept_tier = sweep.best;
    let default_tier = crate::dex_catalog::venue(request.chain_id, venue_key).and_then(|catalog| {
        match &catalog.pool {
            crate::dex_catalog::CatalogPoolKind::UniswapV3 { fee_tiers, .. } => {
                crate::dex_catalog::default_fee_tier(&resolved.exchange_symbol, fee_tiers)
            }
            _ => None,
        }
    });
    match (swept_tier, sweep.answered) {
        (Some(swept), _) => selection.fee_tier = Some(swept.fee_tier),
        // No tier is worth trading, but one held a pool. Verify *that* one, so
        // the operator is told what is wrong with the market that exists
        // instead of reading a revert from whichever tier the catalog guessed
        // and concluding the pair does not trade here at all.
        (None, Some(answered)) => selection.fee_tier = Some(answered),
        (None, None) => {}
    }

    let mut report = verify_selection(&selection, request.trade_notional_usd, native_price).await;
    if let Some(swept) = swept_tier {
        if Some(swept.fee_tier) != default_tier {
            report.warnings.push(format!(
                "quoted on the {} bps fee tier, not the {} the catalog defaults to - that is \
                 where this pair's liquidity is. The saved venue uses the tier that quoted.",
                Decimal::from(swept.fee_tier) / Decimal::from(100),
                default_tier
                    .map(|tier| format!("{} bps", Decimal::from(tier) / Decimal::from(100)))
                    .unwrap_or_else(|| "default".to_string()),
            ));
        }
    }
    let mut nominal_size = selection.quote_amount;

    if let (Some(notional), Some(mid)) = (request.trade_notional_usd, report.mid) {
        if report.ok && mid > Decimal::ZERO && notional > Decimal::ZERO {
            let sized = (notional / mid).round_dp(8);
            let previous = nominal_size.unwrap_or(Decimal::ONE);
            let drift = (sized - previous).abs() / previous.max(Decimal::ONE);
            if sized > Decimal::ZERO && drift > RESIZE_TOLERANCE {
                selection.quote_amount = Some(sized);
                let resized =
                    verify_selection(&selection, request.trade_notional_usd, native_price).await;
                // Only adopt the resized quote if it still verifies. If the
                // pool cannot support the real size, that is a finding, not a
                // reason to fall back to the flattering small-size quote.
                nominal_size = Some(sized);
                report = resized;
            }
        }
    }

    DexPlanPair {
        canonical_symbol: canonical.to_string(),
        exchange_symbol: resolved.exchange_symbol.clone(),
        token_notes: resolved.notes.clone(),
        nominal_size,
        fee_tier: selection.fee_tier,
        verification: report,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Both not-probed reasons must read as "nothing was learned", never as
    /// "the pool answered and disqualified itself". The picker keys off exactly
    /// this to tell the operator whether to retry or to fix a config, and a
    /// timed-out pair mislabelled as a failed one sends them to rewrite a pool
    /// address that was never questioned.
    #[test]
    fn a_pair_we_never_asked_about_is_never_reported_as_a_failure() {
        let request = DexPlanRequest {
            chain_id: 8453,
            venue_keys: vec!["uniswap_v3".to_string()],
            symbols: vec!["AERO/USDC".to_string()],
            trade_notional_usd: None,
        };
        let resolved = ResolvedPair {
            exchange_symbol: "AERO/USDC".to_string(),
            notes: Vec::new(),
        };
        for why in [NotProbed::ChainUnreachable, NotProbed::OutOfTime] {
            let pair = not_probed_pair(&request, "uniswap_v3", &resolved, "AERO/USDC", "Base", why);
            assert!(
                pair.verification.unreachable,
                "a pair that was never asked must read as unreached"
            );
            assert!(
                !pair.verification.ok,
                "nothing was proven, so nothing is savable"
            );
            assert!(pair.verification.onchain_config.is_none());
        }
    }

    /// The two reasons need different sentences, because the operator's next
    /// move differs: an unreachable chain is worth retrying as-is, while
    /// running out of budget is worth retrying with a smaller selection.
    #[test]
    fn the_two_not_probed_reasons_tell_the_operator_different_things() {
        let request = DexPlanRequest {
            chain_id: 8453,
            venue_keys: vec!["uniswap_v3".to_string()],
            symbols: vec!["AERO/USDC".to_string()],
            trade_notional_usd: None,
        };
        let resolved = ResolvedPair {
            exchange_symbol: "AERO/USDC".to_string(),
            notes: Vec::new(),
        };
        let render = |why| {
            not_probed_pair(&request, "uniswap_v3", &resolved, "AERO/USDC", "Base", why)
                .verification
                .errors
                .join(" ")
        };
        let unreachable = render(NotProbed::ChainUnreachable);
        let out_of_time = render(NotProbed::OutOfTime);
        assert_ne!(unreachable, out_of_time);
        assert!(unreachable.contains("transport"), "{unreachable}");
        assert!(out_of_time.contains("budget"), "{out_of_time}");
        // Neither may imply the venue is wired wrong.
        for message in [&unreachable, &out_of_time] {
            assert!(message.starts_with("not checked"), "{message}");
        }
    }

    /// The plan's self-imposed budget only helps if it lands *under* the HTTP
    /// deadline the web layer gives it (180 s), with room for the gas-token
    /// price walk that runs before the pair loop starts. Let these drift into
    /// the wrong order and the plan is back to being killed mid-flight, which
    /// returns the operator nothing at all.
    #[test]
    fn the_plan_budget_leaves_room_under_the_callers_deadline() {
        const WEB_DEX_VERIFY_TIMEOUT: Duration = Duration::from_secs(180);
        // Mirrors gas_oracle::VERIFY_PRICE_BUDGET, which is spent before the
        // pair loop's clock starts.
        const PRICE_WALK: Duration = Duration::from_secs(25);
        assert!(
            PLAN_BUDGET + PRICE_WALK < WEB_DEX_VERIFY_TIMEOUT,
            "a plan that can outlive its caller's timeout reports nothing at all"
        );
    }

    #[test]
    fn resize_tolerance_is_twenty_percent() {
        assert_eq!(RESIZE_TOLERANCE, rust_decimal_macros::dec!(0.2));
    }

    #[test]
    fn every_selectable_chain_has_a_venue() {
        for info in selectable_chains() {
            assert!(
                !venues_on_chain(info.chain_id).is_empty(),
                "{} is offered but has no venues",
                info.name
            );
        }
    }

    #[test]
    fn eth_resolves_to_the_wrapper_and_says_so() {
        let venue = venue(8453, "univ3").expect("Uniswap V3 on Base");
        let resolved = resolve_pair(8453, venue, "ETH/USDC").expect("ETH/USDC on Base");
        assert_eq!(resolved.exchange_symbol, "WETH/USDC");
        assert!(
            resolved.notes.iter().any(|note| note.contains("WETH")),
            "the wrapper substitution must be visible to the operator: {:?}",
            resolved.notes
        );
    }

    #[test]
    fn an_exact_pair_carries_no_wrapper_note() {
        let venue = venue(1, "univ3").expect("Uniswap V3 on Ethereum");
        let resolved = resolve_pair(1, venue, "USDC/USDT").expect("USDC/USDT on Ethereum");
        assert_eq!(resolved.exchange_symbol, "USDC/USDT");
        assert!(
            !resolved
                .notes
                .iter()
                .any(|note| note.contains("ERC-20 wrapper")),
            "neither leg is wrapped: {:?}",
            resolved.notes
        );
    }

    #[test]
    fn curve_rejects_a_pair_it_does_not_hold_and_names_what_it_does() {
        let venue = venue(1, "curve3pool").expect("Curve 3pool");
        let error = resolve_pair(1, venue, "ETH/USDC").expect_err("3pool holds no ether");
        assert!(
            error.contains("DAI") && error.contains("USDT"),
            "the message must name the pool's actual coins so the operator can \
             pick a pair it can trade: {error}"
        );
    }

    #[test]
    fn bridged_usdc_is_never_silently_substituted_for_native() {
        // Curve's Arbitrum 2pool holds USDC.e, not native USDC. Quietly
        // resolving USDC to it would hand the operator a venue quoting a
        // market they did not choose, on liquidity they did not check.
        let venue = venue(42161, "curve2pool").expect("Curve 2pool on Arbitrum");
        let error = resolve_pair(42161, venue, "USDC/USDT").expect_err("2pool holds USDC.e");
        assert!(
            error.contains("USDC.e"),
            "the operator needs to see which USDC this pool holds: {error}"
        );
    }

    #[test]
    fn a_pair_the_chain_lacks_is_reported_not_guessed() {
        // Deliberately a ticker no chain will ever carry. Pinning this to a
        // real asset that a chain merely happens to lack today makes the test
        // fail the day someone adds that token - which says nothing about the
        // behaviour under test, namely that an unresolvable side is *named*
        // rather than quietly swapped for something close.
        let venue = venue(8453, "univ3").expect("Uniswap V3 on Base");
        let error =
            resolve_pair(8453, venue, "ETH/XYZUSD").expect_err("no chain has an XYZUSD token");
        assert!(error.contains("XYZUSD"), "{error}");
        assert!(
            !error.contains("it does on"),
            "nothing should be offered as an alternative chain: {error}"
        );
    }

    #[test]
    fn base_bitcoin_resolves_to_the_chains_own_wrapper() {
        // Base ships cbBTC rather than WBTC. Resolving is right; doing it
        // silently is not - these are different custodians.
        let venue = venue(8453, "univ3").expect("Uniswap V3 on Base");
        let resolved = resolve_pair(8453, venue, "BTC/USDC").expect("BTC/USDC on Base");
        assert_eq!(resolved.exchange_symbol, "cbBTC/USDC");
        assert!(
            resolved.notes.iter().any(|note| note.contains("cbBTC")),
            "{:?}",
            resolved.notes
        );
    }

    /// Live end-to-end plan against Base: the exact call the bot form makes.
    ///
    /// Ignored by default (needs network). Run it after touching the catalog,
    /// the resolver, or the verifier:
    /// `cargo test --lib dex_plan -- --ignored --nocapture`
    #[tokio::test]
    #[ignore]
    async fn live_plan_on_base() {
        let request = DexPlanRequest {
            chain_id: 8453,
            venue_keys: vec!["univ3".to_string()],
            symbols: vec!["ETH/USDC".to_string(), "BTC/USDC".to_string()],
            trade_notional_usd: Some(rust_decimal_macros::dec!(500)),
        };
        let plan = plan(&request).await;
        println!("{}", serde_json::to_string_pretty(&plan).unwrap());
        assert!(plan.errors.is_empty(), "{:?}", plan.errors);
        let venue = plan.venues.first().expect("one venue planned");
        assert!(
            venue.is_usable(),
            "Uniswap V3 on Base must quote at least one of the bot's pairs"
        );
        for pair in &venue.pairs {
            assert!(
                pair.verification.ok,
                "{} failed: {:?}",
                pair.exchange_symbol, pair.verification.errors
            );
            assert!(
                pair.verification.onchain_config.is_some(),
                "a verified pair must hand back the config that was proven to quote"
            );
        }
    }

    /// Live multi-venue plan on Ethereum, mixing a pair only one of the two
    /// venues can trade. Covers the case the whole module exists for: a bot
    /// whose pairs are partly covered must say *which* parts, per venue,
    /// rather than quietly configuring a venue that streams one of three.
    #[tokio::test]
    #[ignore]
    async fn live_plan_mixes_covered_and_uncovered_pairs() {
        let request = DexPlanRequest {
            chain_id: 1,
            venue_keys: vec!["univ3".to_string(), "curve3pool".to_string()],
            symbols: vec!["ETH/USDC".to_string(), "USDC/USDT".to_string()],
            trade_notional_usd: Some(rust_decimal_macros::dec!(1000)),
        };
        let plan = plan(&request).await;
        println!("{}", serde_json::to_string_pretty(&plan).unwrap());

        let univ3 = plan
            .venues
            .iter()
            .find(|entry| entry.venue_key == "univ3")
            .expect("univ3 planned");
        assert!(univ3.is_usable(), "Uniswap V3 must quote on Ethereum");

        let curve = plan
            .venues
            .iter()
            .find(|entry| entry.venue_key == "curve3pool")
            .expect("curve3pool planned");
        assert!(
            curve.is_usable(),
            "3pool must quote USDC/USDT: {:?}",
            curve
                .pairs
                .iter()
                .map(|p| &p.verification.errors)
                .collect::<Vec<_>>()
        );
        assert!(
            curve
                .skipped
                .iter()
                .any(|skip| skip.canonical_symbol == "ETH/USDC"),
            "3pool holds no ether, so ETH/USDC must be reported as skipped rather \
             than silently absent"
        );
    }

    /// Live timing probe for the four selections the operator reported: BNB
    /// Chain and Base blew the plan budget outright, Ethereum and Arbitrum
    /// left pairs unchecked. Prints wall clock so a regression in round trips
    /// shows up as seconds rather than as a vague timeout.
    ///
    /// `cargo test --lib live_plan_timing -- --ignored --nocapture`
    #[tokio::test]
    #[ignore]
    async fn live_plan_timing() {
        for (chain_id, venue_keys, symbols) in [
            (
                56u64,
                vec!["pancake", "pancakev3", "biswap", "mdex"],
                vec!["ALPACA/USDT", "TWT/USDT", "CAKE/USDT"],
            ),
            (
                8453u64,
                vec!["univ2", "univ3", "pancakev3"],
                vec!["TOSHI/USDC", "DEGEN/USDC", "AERO/USDC"],
            ),
            (
                1u64,
                vec!["univ3"],
                vec![
                    "USDE/USDT",
                    "GNO/USDT",
                    "CRV/USDT",
                    "PENDLE/USDC",
                    "PENDLE/USDT",
                ],
            ),
            (
                42161u64,
                vec!["univ3"],
                vec!["GNS/USDT", "GMX/USDC", "PENDLE/USDC", "PENDLE/USDT"],
            ),
        ] {
            let request = DexPlanRequest {
                chain_id,
                venue_keys: venue_keys.iter().map(|key| key.to_string()).collect(),
                symbols: symbols.iter().map(|symbol| symbol.to_string()).collect(),
                trade_notional_usd: Some(rust_decimal_macros::dec!(100)),
            };
            let started = Instant::now();
            let plan = plan(&request).await;
            let elapsed = started.elapsed();
            println!("{} PLAN: {:?}", plan.chain_name, elapsed);
            for venue in &plan.venues {
                for pair in &venue.pairs {
                    println!(
                        "  {} {} ok={} unreachable={}",
                        venue.venue_key,
                        pair.exchange_symbol,
                        pair.verification.ok,
                        pair.verification.unreachable
                    );
                }
            }
            assert!(
                elapsed < PLAN_BUDGET,
                "{} spent its whole {PLAN_BUDGET:?} budget - pairs would report \
                 'not checked' in the field",
                plan.chain_name
            );
        }
    }

    /// Four plans at once: the load a multi-tenant deployment produces when
    /// several operators open the venue picker together, and the burst that
    /// checking a venue's pairs concurrently multiplies.
    ///
    /// The assertion is not about speed. It is that the verdicts do not move:
    /// if a throttled provider can turn a pool that quotes into a pool that
    /// "does not quote", the concurrency bought seconds at the cost of the
    /// answer, and that is not a trade worth making.
    #[tokio::test]
    #[ignore]
    async fn live_plans_under_concurrent_load_keep_their_verdicts() {
        let selections = [
            (
                56u64,
                vec!["pancake", "pancakev3", "biswap", "mdex"],
                vec!["ALPACA/USDT", "TWT/USDT", "CAKE/USDT"],
            ),
            (
                8453u64,
                vec!["univ2", "univ3", "pancakev3"],
                vec!["TOSHI/USDC", "DEGEN/USDC", "AERO/USDC"],
            ),
            (
                1u64,
                vec!["univ3"],
                vec!["USDE/USDT", "GNO/USDT", "CRV/USDT"],
            ),
            (
                42161u64,
                vec!["univ3"],
                vec!["GNS/USDT", "GMX/USDC", "PENDLE/USDC", "PENDLE/USDT"],
            ),
        ];
        let request_for = |chain_id: u64, keys: &Vec<&str>, symbols: &Vec<&str>| DexPlanRequest {
            chain_id,
            venue_keys: keys.iter().map(|key| key.to_string()).collect(),
            symbols: symbols.iter().map(|symbol| symbol.to_string()).collect(),
            trade_notional_usd: Some(rust_decimal_macros::dec!(100)),
        };

        // Baseline: one chain at a time, the load the sequential code produced.
        let mut baseline = Vec::new();
        for (chain_id, keys, symbols) in &selections {
            let plan = plan(&request_for(*chain_id, keys, symbols)).await;
            baseline.push(plan);
        }

        // Now all four at once.
        let started = Instant::now();
        let loaded = futures_util::future::join_all(
            selections
                .iter()
                .map(|(chain_id, keys, symbols)| {
                    let request = request_for(*chain_id, keys, symbols);
                    async move { plan(&request).await }
                })
                .collect::<Vec<_>>(),
        )
        .await;
        println!("FOUR PLANS AT ONCE: {:?}", started.elapsed());

        let mut moved = Vec::new();
        for (before, after) in baseline.iter().zip(loaded.iter()) {
            for (was, now) in before
                .venues
                .iter()
                .flat_map(|venue| &venue.pairs)
                .zip(after.venues.iter().flat_map(|venue| &venue.pairs))
            {
                println!(
                    "  {} {} {} -> {}{}",
                    before.chain_name,
                    now.exchange_symbol,
                    was.verification.ok,
                    now.verification.ok,
                    if now.verification.unreachable {
                        " (unreachable)"
                    } else {
                        ""
                    }
                );
                if was.verification.ok != now.verification.ok {
                    moved.push(format!(
                        "{} {}: {} -> {} ({:?})",
                        before.chain_name,
                        now.exchange_symbol,
                        was.verification.ok,
                        now.verification.ok,
                        now.verification.errors
                    ));
                }
            }
        }
        assert!(
            moved.is_empty(),
            "load changed a verdict - a throttled provider is being read as a verdict on the \
             pool: {moved:#?}"
        );
    }
    /// Every pool the stablecoin presets name, quoted live at the size those
    /// presets actually trade.
    ///
    /// The presets carry spread floors taken from what these pools quoted
    /// before they shipped, which is only meaningful while the pools still
    /// quote. A stablecoin pool going dark is quiet in a way a long-tail one is
    /// not: the pair keeps a plausible price right up to the point where a
    /// single unit cannot be priced, so nothing about the preset looks wrong
    /// until an operator saves it and the venue picker rejects the venue.
    ///
    /// Sized at $10k deliberately, matching `tradeNotionalUsd` in the presets.
    /// Gas is a fixed dollar cost, so on a pair whose whole edge is single
    /// -digit bps the notional is what decides whether it can be cleared at
    /// all - Ethereum's $0.36 a swap is 8 bps at $100 and a third of one here.
    /// That inverts the rule the long-tail presets follow, where the size has
    /// to stay small because the pool is thin.
    ///
    /// `cargo test --lib live_stablecoin_preset_pools -- --ignored --nocapture`
    #[tokio::test]
    #[ignore]
    async fn live_stablecoin_preset_pools() {
        use crate::dex_catalog::DexVenueSelection;
        use crate::dex_verify::verify_selection;

        let notional = rust_decimal_macros::dec!(10000);
        // (chain, venue, symbol) exactly as `STABLECOIN_DEX_PRESETS` names them.
        let pools: &[(u64, &str, &str)] = &[
            // USDC/USDT, every chain the six-chain watch preset covers.
            (8453, "univ3", "USDC/USDT"),
            (43114, "univ3", "USDC/USDT"),
            (42161, "univ3", "USDC/USDT"),
            (10, "univ3", "USDC/USDT"),
            (137, "univ3", "USDC/USDT"),
            (56, "univ3", "USDC/USDT"),
            // The other two DEX/CEX pairs with a real book on both sides.
            (56, "pancakev3", "FDUSD/USDT"),
            (1, "univ3", "USDE/USDT"),
            // DEX/DEX: a StableSwap pool against a 0.01% Uniswap tier.
            (42161, "curve2pool", "USDC.E/USDT"),
            (42161, "univ3", "USDC.E/USDT"),
            (10, "curve3pool", "USDC.E/USDT"),
            (10, "univ3", "USDC.E/USDT"),
            (1, "curve3pool", "DAI/USDC"),
            (1, "univ3", "DAI/USDC"),
            (1, "pancakev3", "DAI/USDC"),
        ];

        let mut dead = Vec::new();
        let mut unreachable = Vec::new();
        for (chain_id, venue_key, symbol) in pools {
            let native_price = match crate::dex_catalog::native_price_symbol(*chain_id) {
                Some(native) => crate::gas_oracle::native_price_usd_verifying(native).await,
                None => None,
            };
            let selection = DexVenueSelection {
                chain_id: *chain_id,
                venue_key: venue_key.to_string(),
                symbol: symbol.to_string(),
                fee_tier: None,
                quote_amount: None,
                gas_cost_usd: None,
                rpc_url: None,
            };
            let report = verify_selection(&selection, Some(notional), native_price).await;
            println!(
                "{:>6} {:<12} {:<12} ok={} spread={:?}bps gas=${:?} ({:?}bps) {:?}",
                chain_id,
                venue_key,
                symbol,
                report.ok,
                report.spread_bps,
                report.gas_cost_usd,
                report.gas_bps_at_notional,
                report.errors,
            );
            if report.ok {
                continue;
            }
            // An RPC that never reached the chain says nothing about the pool.
            // Collapsing the two would turn a bad minute on a public endpoint
            // into "this preset is broken", which is the same mistake the
            // verification path spends a whole flag avoiding.
            if report.unreachable {
                unreachable.push(format!("{chain_id} {venue_key} {symbol}"));
            } else {
                dead.push(format!(
                    "{chain_id} {venue_key} {symbol}: {:?}",
                    report.errors
                ));
            }
        }

        if !unreachable.is_empty() {
            println!("NOT REACHED (retry, not a verdict): {unreachable:#?}");
        }
        assert!(
            dead.is_empty(),
            "a stablecoin preset names a pool that answered and disqualified itself - \
             the preset's floors were measured against a pool that no longer quotes: {dead:#?}"
        );
    }
}
