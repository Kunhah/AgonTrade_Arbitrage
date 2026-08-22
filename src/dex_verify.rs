//! Live pre-flight check for a catalog DEX venue selection.
//!
//! # The problem this solves
//!
//! Every other failure in this system announces itself. A bad CEX API key
//! returns 401. A wrong symbol returns "unknown market". A DEX misconfiguration
//! returns *nothing*: `eth_call` reverts, the adapter logs a miss and moves on,
//! and the venue joins the bot as a silent participant that never quotes and
//! never trades. The operator sees a running bot finding no opportunities, which
//! is indistinguishable from an honest quiet market. It can take days to notice
//! that one leg was never live.
//!
//! Presets make that *more* likely, not less: a catalog turns twelve values the
//! operator would have looked up individually into three dropdowns they trust.
//! That trust has to be earned somewhere, so it is earned here - by quoting the
//! selection against a real RPC before it is ever saved.
//!
//! # What gets checked
//!
//! 1. **It quotes at all** - a live bid/ask off the real pool. This catches
//!    every wrong address at once, since all of them revert.
//! 2. **The quote is sane** - a crossed or zero-width book, or an absurd
//!    spread, means the pool is empty or the token decimals are wrong. Decimals
//!    are the nastiest case: USDT is 6 decimals on Ethereum and 18 on BNB
//!    Chain, and getting it wrong yields a price off by 10^12 rather than an
//!    error.
//! 3. **It has depth** - the AMM ladder must build. A pool that quotes a
//!    marginal price but holds no liquidity fills nothing.
//! 4. **Curve coin order** - read back from the chain via `coins(i)` and
//!    compared to the catalog's declared order. See
//!    [`crate::exchanges::onchain::OnChainDexExchange::curve_coin_address`] for
//!    why this is the one case that cannot be left to the quote check.
//!
//! The result also carries the numbers the operator needs to judge whether the
//! venue is worth trading: the live spread, and what gas costs against their
//! intended size. A pool quoting a 4 bps spread on a chain charging 30 bps of
//! gas is correctly configured *and* untradeable, and it is much kinder to say
//! so at setup time than to let it run.

use rust_decimal::Decimal;
use serde::Serialize;

use crate::dex_catalog::{
    CatalogPoolKind, DexVenueSelection, build_onchain_config, chain, split_symbol, venue,
};
use crate::exchanges::onchain::OnChainDexExchange;
use crate::exchanges::traits::{Exchange, ExchangeType};

/// Widest bid/ask a healthy pool should show at the nominal size. A V2 pool
/// charges 30 bps a side, so a round trip is ~60 bps; 500 bps means the pool is
/// nearly empty or the token decimals are wrong.
const MAX_PLAUSIBLE_SPREAD_BPS: Decimal = Decimal::from_parts(500, 0, 0, false, 0);

#[derive(Debug, Clone, Serialize)]
pub struct DexVerification {
    pub ok: bool,
    pub chain_name: String,
    pub venue_name: String,
    pub symbol: String,
    /// Live top-of-book from the pool, at the selection's nominal size.
    pub bid: Option<Decimal>,
    pub ask: Option<Decimal>,
    pub mid: Option<Decimal>,
    pub spread_bps: Option<Decimal>,
    /// How many levels the synthesized AMM depth ladder produced. Zero means
    /// the fill simulator would fall back to top-of-book and report zero
    /// slippage on every paper swap - honest paper trading needs this > 0.
    pub depth_levels: usize,
    /// Per-swap gas at the moment of the check, in USD.
    pub gas_cost_usd: Option<Decimal>,
    /// That gas expressed against the intended trade notional. This is the
    /// number that decides whether the venue can ever clear its own costs.
    pub gas_bps_at_notional: Option<Decimal>,
    /// Hard failures. Non-empty means `ok == false` and the venue must not be
    /// saved.
    pub errors: Vec<String>,
    /// The check never actually reached the chain: every hard failure was an
    /// RPC transport fault, so the pool was never asked.
    ///
    /// A failure and a *non-result* are not the same verdict, and collapsing
    /// them is how a momentary RPC outage gets reported as a broken venue. This
    /// pair may be perfectly tradeable; nothing here proves otherwise, and the
    /// only honest response is to retry rather than to reconfigure.
    pub unreachable: bool,
    /// Things the operator should see but that do not block saving.
    pub warnings: Vec<String>,
    /// The `OnChainConfig` this selection lowers to, serialized, and present
    /// only when `ok`.
    ///
    /// Handed back so the caller saves *the exact config that was just proven
    /// to quote*, rather than rebuilding it from the same inputs on the other
    /// side of the wire. Rebuilding would put a second, independent copy of the
    /// lowering rules in the frontend - and the moment those two copies
    /// disagree, the venue that verified is not the venue that gets saved.
    pub onchain_config: Option<serde_json::Value>,
}

impl DexVerification {
    /// A pair that was deliberately *not* probed because the chain had already
    /// proven unreachable within this same plan.
    ///
    /// Distinct from [`Self::failed`] in that the verdict is asserted rather
    /// than inferred from the error text: nothing was asked, so there is no
    /// transport error to read it out of. It still has to carry `unreachable`,
    /// because "we did not ask" and "we asked and it said no" are the two
    /// answers the operator has to tell apart.
    pub(crate) fn not_probed(selection: &DexVenueSelection, error: String) -> Self {
        Self {
            unreachable: true,
            ..Self::failed(selection, error)
        }
    }

    fn failed(selection: &DexVenueSelection, error: String) -> Self {
        Self {
            ok: false,
            chain_name: chain(selection.chain_id)
                .map(|c| c.name.to_string())
                .unwrap_or_else(|| format!("chain {}", selection.chain_id)),
            venue_name: selection.venue_key.clone(),
            symbol: selection.symbol.clone(),
            bid: None,
            ask: None,
            mid: None,
            spread_bps: None,
            depth_levels: 0,
            gas_cost_usd: None,
            gas_bps_at_notional: None,
            unreachable: never_reached_chain(&error),
            errors: vec![error],
            warnings: Vec::new(),
            onchain_config: None,
        }
    }
}

/// Whether a hard failure describes the call never reaching the chain.
///
/// Mirrors the test [`no_quote_guidance`] already applies: a revert means the
/// node ran the call and the contract answered, so the address exists and the
/// verdict is real. Anything else that failed at the RPC layer - transport,
/// rate limit, every endpoint benched - never got to the pool, and says
/// nothing about the venue.
fn never_reached_chain(error: &str) -> bool {
    if error.contains("revert") || error.contains("out of gas") {
        return false;
    }
    error.contains("rpc ") && error.contains("failed")
}

/// What to actually do about a pool that would not quote, given the venue's
/// pool kind.
///
/// The generic "check the pool/router address" is right when the address is
/// the suspect and actively misleading when it isn't - and after the fee-tier
/// sweep the common case is that the address is fine and the *pair* simply has
/// no pool here. Sending an operator to re-verify a correct router address is
/// the same failure this module exists to prevent, one level up: a true
/// statement that points at the wrong thing.
fn no_quote_guidance(
    catalog_venue: &crate::dex_catalog::CatalogVenue,
    symbol: &str,
    chain_name: &str,
    error: &str,
) -> String {
    // A revert means the node ran the call and the contract said no - the
    // address answered, so it exists. Anything else (transport, rate limit)
    // never reached the contract and says nothing about the pool.
    let reverted = error.contains("revert");
    if !reverted {
        return format!(
            "The call never reached the pool, so this says nothing about whether the venue is \
             configured correctly - retry, and check that {chain_name} RPC is reachable from here."
        );
    }

    match &catalog_venue.pool {
        CatalogPoolKind::UniV2Router { .. } => format!(
            "The router answered but has no direct {symbol} pool. V2 venues here quote only \
             direct pairs - a pair that trades on {} solely by routing through an intermediate \
             token (usually WETH) cannot be priced by this venue.",
            catalog_venue.name
        ),
        CatalogPoolKind::UniswapV3 { fee_tiers, .. } => format!(
            "No {symbol} pool on this venue's fee tiers ({}) answered a quote. Either none is \
             deployed, or one is deployed and holds too little liquidity to price even a single \
             unit - a reverting quote looks the same either way, so this is not evidence that {} \
             on {chain_name} is configured wrongly.",
            fee_tiers
                .iter()
                .map(|tier| format!("{} bps", Decimal::from(*tier) / Decimal::from(100)))
                .collect::<Vec<_>>()
                .join(", "),
            catalog_venue.name
        ),
        CatalogPoolKind::CurveStableSwap { .. } => format!(
            "The pool answered but would not price {symbol}. Check the pool address and that \
             both coins are in this pool on {chain_name}."
        ),
    }
}

/// One fee tier's top-of-book, as the sweep sees it.
#[derive(Debug, Clone, Copy)]
pub struct FeeTierQuote {
    pub fee_tier: u32,
    pub spread_bps: Decimal,
}

/// What a fee-tier sweep learned, which is more than "which tier to trade".
///
/// The two fields answer different questions and the second one only exists
/// because conflating them produced a wrong sentence in front of an operator.
/// `best` answers "where should this pair trade"; `answered` answers "does a
/// pool exist here at all". A pair can have no `best` and still have an
/// `answered` - Ethereum's CRV/USDT holds a real 30 bps pool so thin that one
/// unit of quote token moves it 85%, and reporting that as "the pair does not
/// trade on Uniswap V3" sends the operator to check an address that is correct.
#[derive(Debug, Clone, Copy, Default)]
pub struct FeeTierSweep {
    /// The tightest tier that quoted plausibly - the one worth trading.
    pub best: Option<FeeTierQuote>,
    /// Any tier that returned a quote at all, however unusable. Verifying this
    /// one produces a report about the pool that exists rather than a revert
    /// from the tier the catalog happened to guess.
    pub answered: Option<u32>,
}

/// Pick the Uniswap V3 fee tier this pair actually trades on, by quoting each
/// of the venue's tiers and keeping the tightest one that prices sanely.
///
/// A V3 "pair" is really one pool per fee tier, and which tier holds the
/// liquidity is a property of the pair, not of the chain: AAVE/USDT on
/// Ethereum is empty at 0.05% and quotes at 0.30%. The catalog has to guess
/// one, and a wrong guess reverts the `eth_call` - which reads identically to
/// a wrong pool address, so a live, liquid market gets reported as a venue
/// that "did not return a quote" and the operator goes looking for a
/// configuration error that isn't there.
///
/// Deliberately cheap: top-of-book only, two `eth_call`s per tier, so sweeping
/// four tiers costs a fraction of one full verification. The winner is then
/// verified in full by the caller - this only decides *which* pool to verify.
pub async fn best_fee_tier(selection: &DexVenueSelection) -> FeeTierSweep {
    let mut sweep = FeeTierSweep::default();
    let Some(catalog_venue) = venue(selection.chain_id, &selection.venue_key) else {
        return sweep;
    };
    let CatalogPoolKind::UniswapV3 { fee_tiers, .. } = &catalog_venue.pool else {
        return sweep;
    };

    // The tiers are independent pools; nothing about the 5 bps quote informs
    // the 30 bps one. Asked one after another they cost eight round trips (two
    // per tier) before verification has even started, on every V3 pair in a
    // plan. Asked together they cost two, each tier starting its failover walk
    // at a different endpoint so the burst lands on four providers rather than
    // one - see `with_rpc_slot`.
    let quoted = futures_util::future::join_all(fee_tiers.iter().enumerate().map(
        |(slot, &fee_tier)| async move {
            let candidate = DexVenueSelection {
                fee_tier: Some(fee_tier),
                ..selection.clone()
            };
            let config = build_onchain_config(&candidate).ok()?;
            let exchange = OnChainDexExchange::new("catalog", ExchangeType::OnChain, config)
                .map(OnChainDexExchange::verifying)
                .ok()?;
            let data = crate::exchanges::onchain::with_rpc_slot(
                slot,
                exchange.get_market_data(&candidate.symbol),
            )
            .await
            .ok()?;
            Some((fee_tier, data))
        },
    ))
    .await;

    // Folded back in catalog order, not completion order: which tier is
    // remembered as "answered" is part of what the operator is told, and it
    // must not depend on which provider happened to reply first.
    let mut best: Option<FeeTierQuote> = None;
    for (fee_tier, data) in quoted.into_iter().flatten() {
        // Whatever else is wrong with it, a tier that answered proves a pool is
        // deployed there. Remember the first such tier before judging it: it is
        // the difference between telling the operator "this market does not
        // exist here" and "this market exists here and is untradeable", and
        // only the second is true when a pool is merely empty or bottomless.
        sweep.answered.get_or_insert(fee_tier);

        // Same sanity gate the full verification applies: a non-positive or
        // crossed quote is a broken pool, and picking it because its
        // "spread" computed smallest would be worse than picking nothing.
        if data.bid_price <= Decimal::ZERO || data.ask_price < data.bid_price {
            continue;
        }
        let spread_bps =
            ((data.ask_price - data.bid_price) / data.bid_price) * Decimal::from(10_000);
        if spread_bps > MAX_PLAUSIBLE_SPREAD_BPS {
            // A live pool this thin is not a candidate to trade, but it is the
            // most informative one to *report*: verifying it yields "spread is
            // 8507 bps, the pool is too thin", where verifying the catalog's
            // guessed tier instead yields a bare revert.
            sweep.answered = Some(fee_tier);
            continue;
        }
        if best.is_none_or(|current| spread_bps < current.spread_bps) {
            best = Some(FeeTierQuote {
                fee_tier,
                spread_bps: spread_bps.round_dp(2),
            });
        }
    }
    sweep.best = best;
    sweep
}

/// Quote `selection` against a live RPC and report whether it is fit to trade.
///
/// `trade_notional_usd` is what the operator intends to put through the venue;
/// it only affects the advisory gas-in-bps figure, not whether the check
/// passes. `native_price_usd` converts live gas into USD - pass `None` to fall
/// back to the chain's static estimate.
pub async fn verify_selection(
    selection: &DexVenueSelection,
    trade_notional_usd: Option<Decimal>,
    native_price_usd: Option<Decimal>,
) -> DexVerification {
    let chain_info = match chain(selection.chain_id) {
        Some(info) => info,
        None => {
            return DexVerification::failed(
                selection,
                format!("unsupported chain id {}", selection.chain_id),
            );
        }
    };
    let catalog_venue = match venue(selection.chain_id, &selection.venue_key) {
        Some(found) => found,
        None => {
            return DexVerification::failed(
                selection,
                format!("no venue '{}' on {}", selection.venue_key, chain_info.name),
            );
        }
    };
    let config = match build_onchain_config(selection) {
        Ok(config) => config,
        Err(error) => return DexVerification::failed(selection, error),
    };
    let gas_limit = config.gas_limit;
    let verified_config = config.clone();

    // A verification venue is read-only by construction (the catalog builds
    // keyless configs), so constructing it can never lead to a signed swap.
    let exchange = match OnChainDexExchange::new("catalog", ExchangeType::OnChain, config) {
        // The operator is waiting on this answer, so it is worth every endpoint
        // in the pool and a slow node's full response time - see `verifying`.
        Ok(exchange) => exchange.verifying(),
        Err(error) => {
            return DexVerification::failed(selection, format!("could not build venue: {error}"));
        }
    };

    let mut report = DexVerification {
        ok: false,
        chain_name: chain_info.name.to_string(),
        venue_name: catalog_venue.name.to_string(),
        symbol: selection.symbol.clone(),
        bid: None,
        ask: None,
        mid: None,
        spread_bps: None,
        depth_levels: 0,
        gas_cost_usd: None,
        gas_bps_at_notional: None,
        errors: Vec::new(),
        unreachable: false,
        warnings: Vec::new(),
        onchain_config: None,
    };

    // ---- 1. Curve coin order, before anything else --------------------
    // Done first because a wrong order still produces a healthy-looking quote,
    // so the checks below would happily pass on a venue that is quoting the
    // wrong pair entirely.
    if let CatalogPoolKind::CurveStableSwap { pool, coins } = &catalog_venue.pool {
        for (index, declared) in coins.iter().enumerate() {
            let expected = crate::dex_catalog::token(selection.chain_id, declared)
                .map(|token| token.address.to_ascii_lowercase());
            match exchange.curve_coin_address(pool, index as u8).await {
                Ok(actual) => {
                    let actual = actual.to_ascii_lowercase();
                    match expected {
                        Some(expected) if expected != actual => report.errors.push(format!(
                            "Curve coin order mismatch at index {index}: catalog says {declared} \
                             ({expected}) but the pool holds {actual}. Quoting would silently \
                             price the wrong pair."
                        )),
                        Some(_) => {}
                        None => report
                            .errors
                            .push(format!("catalog coin {declared} has no known address")),
                    }
                }
                Err(error) => report.warnings.push(format!(
                    "could not read Curve coins({index}) to confirm the coin order: {error}"
                )),
            }
        }
    }

    // ---- 2. Does it quote? --------------------------------------------
    match exchange.get_market_data(&selection.symbol).await {
        Ok(data) => {
            report.bid = Some(data.bid_price);
            report.ask = Some(data.ask_price);
            report.mid = Some(data.price);

            if data.bid_price <= Decimal::ZERO || data.ask_price <= Decimal::ZERO {
                report
                    .errors
                    .push("pool quoted a non-positive price - it is empty or misconfigured".into());
            } else if data.ask_price < data.bid_price {
                report.errors.push(format!(
                    "pool quoted a crossed book (bid {} > ask {}), which usually means the token \
                     decimals are wrong for this chain",
                    data.bid_price, data.ask_price
                ));
            } else {
                let spread_bps =
                    ((data.ask_price - data.bid_price) / data.bid_price) * Decimal::from(10_000);
                report.spread_bps = Some(spread_bps.round_dp(2));
                if spread_bps > MAX_PLAUSIBLE_SPREAD_BPS {
                    report.errors.push(format!(
                        "pool spread is {} bps at the nominal size - the pool is too thin to \
                         trade, or a token's decimals are wrong",
                        spread_bps.round_dp(1)
                    ));
                }
            }
        }
        Err(error) => report.errors.push(format!(
            "pool did not return a quote: {error}. {}",
            no_quote_guidance(
                catalog_venue,
                &selection.symbol,
                chain_info.name,
                &error.to_string()
            )
        )),
    }

    // ---- 3. Does it have usable depth? ---------------------------------
    // The ladder is what gives paper fills honest price impact. Without it the
    // simulator falls back to a single top-of-book level and every swap fills
    // at the marginal price, which is exactly the flattery that makes AMM
    // paper results look profitable and then bleed on-chain.
    match exchange.get_order_book(&selection.symbol, 10).await {
        Ok(book) => {
            report.depth_levels = book.bids.len().min(book.asks.len());
            if report.depth_levels == 0 {
                report.errors.push(
                    "pool produced no depth ladder, so paper fills would report zero slippage \
                     at any size"
                        .into(),
                );
            }
        }
        Err(error) => report
            .errors
            .push(format!("could not build a depth ladder: {error}")),
    }

    // ---- 4. What does gas cost here, right now? -------------------------
    let gas_cost_usd = match (exchange.live_gas_price_wei().await, native_price_usd) {
        (Ok(gas_price_wei), Some(native_price)) => {
            match crate::gas_oracle::swap_gas_cost_usd(gas_price_wei, gas_limit, native_price) {
                Some(cost) => Some(cost),
                None => {
                    report.warnings.push(
                        "live gas price overflowed conversion; using the chain's static estimate"
                            .into(),
                    );
                    Some(chain_info.fallback_gas_cost_usd)
                }
            }
        }
        (Ok(_), None) => {
            report.warnings.push(format!(
                "no live {} price available, so gas is the chain's static estimate rather than \
                 a measured one",
                chain_info.native_symbol
            ));
            Some(chain_info.fallback_gas_cost_usd)
        }
        (Err(error), _) => {
            report
                .warnings
                .push(format!("could not read live gas price: {error}"));
            Some(chain_info.fallback_gas_cost_usd)
        }
    };
    report.gas_cost_usd = gas_cost_usd.map(|cost| cost.round_dp(4));

    // ---- 5. Can this venue ever clear its own gas? ----------------------
    if let (Some(gas), Some(notional)) = (gas_cost_usd, trade_notional_usd) {
        if notional > Decimal::ZERO {
            let gas_bps = (gas / notional) * Decimal::from(10_000);
            report.gas_bps_at_notional = Some(gas_bps.round_dp(2));
            // A DEX↔DEX round trip pays gas twice, so the round-trip cost is
            // the number worth comparing the spread against.
            let round_trip_bps = gas_bps * Decimal::TWO;
            if let Some(spread_bps) = report.spread_bps {
                if round_trip_bps > spread_bps {
                    report.warnings.push(format!(
                        "gas is {} bps per swap at a ${} trade ({} bps for a round trip), which \
                         already exceeds the pool's own {} bps spread. This venue is wired \
                         correctly but will not clear its costs at this size - trade larger or \
                         pick a cheaper chain.",
                        gas_bps.round_dp(1),
                        notional.round_dp(0),
                        round_trip_bps.round_dp(1),
                        spread_bps.round_dp(1),
                    ));
                }
            }
        }
    } else if trade_notional_usd.is_none() {
        // Not cosmetic: the aggregator amortizes a fixed gas cost over the
        // notional, so with no notional configured there is nothing to amortize
        // over and the gas charge collapses to zero.
        report.warnings.push(
            "no trade notional set for this bot, so gas cannot be amortized and would be charged \
             as zero. Set a USD notional before trading this venue."
                .into(),
        );
    }

    // Uniswap V3 fee tiers deserve a nudge: the catalog defaults to the
    // cheapest, which is frequently the one with no liquidity for the pair.
    if let CatalogPoolKind::UniswapV3 { fee_tiers, .. } = &catalog_venue.pool {
        if let Some(spread_bps) = report.spread_bps {
            let selected = selection
                .fee_tier
                .or_else(|| crate::dex_catalog::default_fee_tier(&selection.symbol, fee_tiers));
            if let Some(fee) = selected {
                // A V3 quote is net of the tier fee, so the synthesized spread
                // is roughly twice the tier. Much wider means this pair's
                // liquidity lives on a different tier.
                let tier_bps = Decimal::from(fee) / Decimal::from(100);
                if spread_bps > tier_bps * Decimal::from(6) {
                    report.warnings.push(format!(
                        "spread ({} bps) is far wider than the {} bps fee tier implies - this \
                         pair's liquidity is probably on a different tier. Try: {}.",
                        spread_bps.round_dp(1),
                        tier_bps,
                        fee_tiers
                            .iter()
                            .map(|tier| tier.to_string())
                            .collect::<Vec<_>>()
                            .join(", ")
                    ));
                }
            }
        }
    }

    // Pairs are checked against the catalog by `build_onchain_config`, so
    // reaching here means both tickers resolved; this only guards the display.
    if split_symbol(&selection.symbol).is_none() {
        report
            .errors
            .push(format!("'{}' is not a BASE/QUOTE pair", selection.symbol));
    }

    report.ok = report.errors.is_empty();
    // Only when *every* hard failure is a transport fault: one genuine on-chain
    // verdict (a revert, a pool too thin to trade) is a real finding, and must
    // not be excused as "the network was flaky".
    report.unreachable =
        !report.errors.is_empty() && report.errors.iter().all(|error| never_reached_chain(error));
    if report.ok {
        // Only on success: a config that failed to quote must not be
        // saveable, and handing one back invites exactly that.
        report.onchain_config = serde_json::to_value(&verified_config).ok();
    }
    report
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    fn catalog_venue(chain_id: u64, key: &str) -> &'static crate::dex_catalog::CatalogVenue {
        venue(chain_id, key).expect("catalog venue")
    }

    /// A revert on a V2 router is the router *answering*: the address is fine
    /// and the pair simply has no direct pool. Telling the operator to check
    /// the address there sends them to re-verify something correct.
    #[test]
    fn a_v2_revert_blames_the_missing_pair_not_the_address() {
        let guidance = no_quote_guidance(
            catalog_venue(1, "sushi"),
            "AAVE/USDT",
            "Ethereum",
            "rpc eth_call failed: execution reverted",
        );
        assert!(guidance.contains("no direct AAVE/USDT pool"), "{guidance}");
        assert!(
            !guidance
                .to_lowercase()
                .contains("check the pool/router address")
        );
    }

    /// After the tier sweep, a V3 no-quote means no tier has the pair - say
    /// which tiers were tried rather than implying the address is suspect.
    #[test]
    fn a_v3_revert_reports_every_tier_that_was_tried() {
        let guidance = no_quote_guidance(
            catalog_venue(1, "univ3"),
            "POL/USDT",
            "Ethereum",
            "rpc eth_call failed: execution reverted: Unexpected error",
        );
        assert!(guidance.contains("fee tiers"), "{guidance}");
        assert!(guidance.contains("100 bps"), "{guidance}");
    }

    /// A call that never reached the contract says nothing about the venue.
    /// Reading it as a configuration verdict is how a dead RPC endpoint gets
    /// mistaken for a wrong pool address.
    /// The V3 no-quote sentence used to conclude "the pair does not trade on
    /// Uniswap V3 on Ethereum" from four reverting tiers. That is a stronger
    /// claim than reverts support, and it was false in practice: CRV/USDT holds
    /// a real 30 bps pool, just one too thin to quote a single unit. An
    /// operator who believes it goes looking for a bad address instead of a
    /// bad market.
    #[test]
    fn a_v3_revert_does_not_claim_the_market_is_absent() {
        let guidance = no_quote_guidance(
            catalog_venue(1, "univ3"),
            "CRV/USDT",
            "Ethereum",
            "rpc eth_call failed: execution reverted: Unexpected error",
        );
        assert!(
            !guidance.contains("does not trade"),
            "a revert cannot prove a market absent: {guidance}"
        );
        assert!(guidance.contains("too little liquidity"), "{guidance}");
        // And it must still not send them to re-check a correct address.
        assert!(guidance.contains("not evidence"), "{guidance}");
    }

    #[test]
    fn a_transport_failure_is_not_a_verdict_on_the_pool() {
        let guidance = no_quote_guidance(
            catalog_venue(1, "univ3"),
            "AAVE/USDT",
            "Ethereum",
            "rpc eth_call failed on all 4 candidate endpoint(s): eth.llamarpc.com: HTTP 521",
        );
        assert!(guidance.contains("never reached the pool"), "{guidance}");
    }

    /// A transport fault must be reported as "not tested", never as a verdict.
    /// Collapsing the two is how one flaky minute of public RPC gets an
    /// operator to go rewrite a pool address that was correct all along.
    #[test]
    fn an_unreached_chain_is_not_a_failed_venue() {
        assert!(never_reached_chain(
            "pool did not return a quote: rpc eth_call failed on all 5 candidate endpoint(s) for \
             chain 56: bsc-rpc.publicnode.com: connect failed: dns error"
        ));
        assert!(never_reached_chain(
            "could not build a depth ladder: rpc eth_call failed: {\"code\":-32001,\"message\":\"quota\"}"
        ));

        // A revert is the contract answering: a real verdict, not a retry.
        assert!(!never_reached_chain(
            "pool did not return a quote: rpc eth_call failed: execution reverted"
        ));
        // So is a pool that quoted and priced itself out of tradeability.
        assert!(!never_reached_chain(
            "pool spread is 57939.1 bps at the nominal size - the pool is too thin to trade"
        ));
        // A token that does not exist on this chain is permanent, not transient.
        assert!(!never_reached_chain(
            "GHST has no token in the catalog on this chain - it does on Polygon PoS"
        ));

        // The failure concurrency makes likelier: several providers rate-limit
        // the same burst at once. Checking a venue's pairs together is worth
        // real seconds, but only while a throttled minute still reports as
        // "we could not ask" - the moment it reads as a verdict, the speedup
        // has bought a false "this venue does not quote", which is the one
        // answer this whole path exists to get right.
        assert!(never_reached_chain(
            "pool did not return a quote: rpc eth_call failed on all 15 candidate endpoint(s) \
             for chain 56: bsc-rpc.publicnode.com: HTTP 429 Too Many Requests: ; \
             bsc-dataseed.binance.org: HTTP 429 Too Many Requests: ; gave up after 4 of 15 \
             endpoint(s)"
        ));
    }

    /// A pair the plan deliberately skipped must still read as "not asked".
    ///
    /// The trap this guards: [`never_reached_chain`] infers the verdict from
    /// transport wording, and a skip has no transport error to infer it from -
    /// nothing was sent. Left to that inference the pair would be reported as a
    /// venue that failed its check, which is the one reading that sends an
    /// operator off to rewrite a pool address that was never in question.
    #[test]
    fn a_pair_that_was_never_probed_reports_as_unreached() {
        let selection = DexVenueSelection {
            chain_id: 137,
            venue_key: "sushi".to_string(),
            symbol: "GHST/USDT".to_string(),
            fee_tier: None,
            quote_amount: None,
            gas_cost_usd: None,
            rpc_url: None,
        };
        let message = "not checked: every Polygon PoS RPC endpoint had already failed at the \
                       transport layer for the pairs before this one, so this pool was not asked."
            .to_string();

        // The message deliberately carries no rpc-failure wording, so the
        // inference path would get this wrong.
        assert!(!never_reached_chain(&message));

        let report = DexVerification::not_probed(&selection, message);
        assert!(report.unreachable, "a skipped pair must read as unreached");
        assert!(!report.ok, "nothing was proven, so it cannot be savable");
        assert!(report.onchain_config.is_none());
    }

    /// Every check below is offline: they exercise the guards that reject a
    /// selection *before* any RPC traffic, which is where the operator-facing
    /// error messages come from. The live path is covered by running the
    /// endpoint against a real RPC.
    /// Sweep the whole catalog against live RPCs.
    ///
    /// Ignored by default because it needs the public internet and takes real
    /// time. Run it whenever a catalog entry is added or changed - it is the
    /// only thing that can tell a correct address from a plausible one:
    ///
    /// ```text
    /// cargo test --lib dex_verify -- --ignored --nocapture
    /// ```
    #[tokio::test]
    #[ignore = "hits live public RPCs"]
    async fn live_catalog_sweep() {
        use crate::dex_catalog::{CatalogPoolKind, VENUES};

        let mut failures = Vec::new();
        for venue in VENUES {
            // Pick a pair the venue can actually hold.
            //
            // The chain's headline pair is the wrong probe for most of the long
            // tail: a V2 fork can be the deepest venue on its own chain for its
            // own community token and still hold a drained WETH/USDC pool that
            // some router deployed and nobody ever funded. Probing the latter
            // reports "this venue is broken" about a venue that is fine, which
            // is the same false alarm in reverse that this whole module exists
            // to prevent. So each venue names one pair it is expected to hold.
            let symbol = match &venue.pool {
                CatalogPoolKind::CurveStableSwap { coins, .. } => {
                    format!("{}/{}", coins[0], coins[1])
                }
                _ => match (venue.chain_id, venue.key) {
                    // Optimism and Polygon's Uniswap V2 routers exist but their
                    // WETH/USDC pools were never funded; the chains' own tokens
                    // are where the liquidity went.
                    (10, "univ2") => "OP/USDC",
                    (137, "univ2") => "WPOL/USDC",
                    // The bridged stable is what Polygon's older V2 pools hold.
                    (137, "quickswap") | (137, "sushi") => "WPOL/USDC.e",
                    // Sushi's Arbitrum WETH pools are thin enough that asking
                    // for a whole ether back underflows the reserves; MAGIC is
                    // where this deployment actually kept its depth.
                    (42161, "sushi") => "MAGIC/WETH",
                    // ApeSwap's WBNB/USDT is drained; TWT still trades there.
                    (56, "apeswap") => "TWT/WBNB",
                    (56, _) => "WBNB/USDT",
                    (43114, _) => "WAVAX/USDC",
                    _ => "WETH/USDC",
                }
                .to_string(),
            };
            let selection = DexVenueSelection {
                chain_id: venue.chain_id,
                venue_key: venue.key.to_string(),
                symbol: symbol.clone(),
                fee_tier: None,
                quote_amount: Some(dec!(1)),
                gas_cost_usd: None,
                rpc_url: None,
            };
            let report = verify_selection(&selection, Some(dec!(10_000)), None).await;
            println!(
                "{:<28} {:<22} {:<14} ok={} bid={:?} spread_bps={:?} depth={}",
                venue.name,
                report.chain_name,
                symbol,
                report.ok,
                report.bid,
                report.spread_bps,
                report.depth_levels,
            );
            for error in &report.errors {
                println!("    ERROR: {error}");
            }
            for warning in &report.warnings {
                println!("    warn:  {warning}");
            }
            if !report.ok {
                failures.push(format!("{} on {}", venue.name, report.chain_name));
            }
        }

        assert!(
            failures.is_empty(),
            "catalog entries that did not verify: {failures:#?}"
        );
    }

    #[tokio::test]
    async fn rejects_an_unknown_chain_without_touching_the_network() {
        let report = verify_selection(
            &DexVenueSelection {
                chain_id: 999_999,
                venue_key: "univ3".to_string(),
                symbol: "WETH/USDC".to_string(),
                fee_tier: None,
                quote_amount: None,
                gas_cost_usd: None,
                rpc_url: None,
            },
            Some(dec!(1000)),
            None,
        )
        .await;

        assert!(!report.ok);
        assert!(report.errors[0].contains("unsupported chain"));
    }

    #[tokio::test]
    async fn rejects_a_venue_that_does_not_exist_on_the_chain() {
        let report = verify_selection(
            &DexVenueSelection {
                // PancakeSwap is in the catalog, but not on Optimism.
                chain_id: 10,
                venue_key: "pancake".to_string(),
                symbol: "WETH/USDC".to_string(),
                fee_tier: None,
                quote_amount: None,
                gas_cost_usd: None,
                rpc_url: None,
            },
            Some(dec!(1000)),
            None,
        )
        .await;

        assert!(!report.ok);
        assert!(
            report.errors[0].contains("no venue"),
            "unhelpful error: {:?}",
            report.errors
        );
    }

    #[tokio::test]
    async fn rejects_a_pair_the_pool_cannot_hold() {
        let report = verify_selection(
            &DexVenueSelection {
                chain_id: 42161,
                venue_key: "curve2pool".to_string(),
                symbol: "WETH/USDC".to_string(),
                fee_tier: None,
                quote_amount: None,
                gas_cost_usd: None,
                rpc_url: None,
            },
            Some(dec!(1000)),
            None,
        )
        .await;

        assert!(!report.ok);
        assert!(
            report.errors[0].contains("does not hold"),
            "unhelpful error: {:?}",
            report.errors
        );
    }
}
