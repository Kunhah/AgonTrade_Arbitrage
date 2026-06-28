//! Live on-chain gas oracle.
//!
//! The aggregator charges each on-chain (DEX) leg a per-fill gas cost (quote
//! currency ≈ USD) against the edge before deciding whether an opportunity
//! clears the minimum-edge gate. Historically that cost was a single *static*
//! operator estimate (`OnChainConfig::gas_cost_usd`) — fine on a quiet L2, but
//! during a congestion spike the real `eth_gasPrice` can jump 10–50×, so a
//! "profitable" arb that the static number waved through executes at a loss.
//!
//! This module runs a small background task that periodically fetches each
//! on-chain venue's live `eth_gasPrice`, multiplies by the configured
//! `gas_limit` (→ wei), converts to the native gas token (÷ 1e18) and then to
//! USD via the chain's native-token price, and writes the result into the
//! shared map the aggregator reads. The static `gas_cost_usd` remains the seed
//! and the fallback: it's used until the first successful poll, and whenever a
//! poll fails or the native price is unknown — so the gate is never *less*
//! conservative than before, only more responsive to live conditions.

use crate::domain::ExchangeId;
use crate::exchanges::OnChainConfig;
use crate::exchanges::http_client::build_low_latency_client;
use crate::exchanges::onchain::parse_hex_u128;
use reqwest::Client;
use rust_decimal::Decimal;
use rust_decimal::prelude::FromPrimitive;
use serde_json::json;
use std::collections::HashMap;
use std::sync::{Arc, RwLock};
use std::time::Duration;
use tokio::sync::watch;
use tokio::time::{MissedTickBehavior, interval};
use tracing::{debug, info, warn};

/// Shared, live-updated per-venue gas cost (quote currency ≈ USD per fill).
/// The aggregator snapshots it each tick; the oracle task overwrites entries
/// in place. `std::sync::RwLock` (not tokio's) — every access is a microsecond
/// read/clone or a tiny write, never held across an `.await`.
pub type GasCostMap = Arc<RwLock<HashMap<ExchangeId, Decimal>>>;

/// How often the oracle re-polls each on-chain venue's `eth_gasPrice`. Gas
/// moves on a block cadence (seconds on L2s, ~12s on mainnet) but the edge
/// gate doesn't need sub-block precision — a fresh number every 30s captures
/// congestion regimes without hammering the RPC or its rate limits.
pub const DEFAULT_GAS_REFRESH_INTERVAL: Duration = Duration::from_secs(30);

/// Best-effort default USD price for a chain's native gas token, used when the
/// venue config leaves `native_token_usd` at 0. These are deliberately rough,
/// round figures: the dominant driver of gas-cost variance is the *gas price*
/// (which this oracle reads live and which swings far more than the token
/// price), so an approximate native price still yields a far better gate than
/// a fully static estimate. Operators running real money should pin an exact
/// value via `ARB_NATIVE_TOKEN_USD`. Returns `0` for chains we don't recognise,
/// which tells the oracle to leave the static estimate untouched.
pub fn default_native_token_usd(chain_id: u64) -> Decimal {
    use rust_decimal_macros::dec;
    match chain_id {
        // ETH-gas chains: mainnet, Optimism, Base, Arbitrum, Linea, Scroll, Blast.
        1 | 10 | 8453 | 42161 | 59144 | 534352 | 81457 => dec!(3000),
        56 => dec!(600),     // BNB Smart Chain
        137 => dec!(0.5),    // Polygon PoS (POL/MATIC)
        43114 => dec!(30),   // Avalanche C-Chain (AVAX)
        _ => dec!(0),        // unknown → no live conversion, keep static estimate
    }
}

/// Convert a live `eth_gasPrice` (wei) + `gas_limit` into a USD cost using the
/// native token's USD price. `native_token_usd <= 0` returns `None` (caller
/// keeps the static estimate). Saturating multiply so an absurd RPC value can
/// never panic the hot path.
pub fn live_gas_cost_usd(
    gas_price_wei: u128,
    gas_limit: u64,
    native_token_usd: Decimal,
) -> Option<Decimal> {
    if native_token_usd <= Decimal::ZERO {
        return None;
    }
    let total_wei = gas_price_wei.saturating_mul(gas_limit as u128);
    let native_amount = Decimal::from_u128(total_wei)? / wei_per_native();
    Some(native_amount * native_token_usd)
}

/// 1e18 as a `Decimal`. A const isn't allowed for this via the public API, so
/// build it once here; `from_u128` is infallible for a value this size.
fn wei_per_native() -> Decimal {
    Decimal::from_u128(1_000_000_000_000_000_000u128).expect("1e18 fits in Decimal")
}

/// Fetch a venue's current `eth_gasPrice` (wei) over JSON-RPC. Mirrors
/// [`crate::exchanges::onchain::OnChainDexExchange::gas_price`] but standalone so
/// the oracle doesn't need a live venue handle — it works straight off the
/// `OnChainConfig` (rpc_url) the app already parsed.
async fn fetch_gas_price_wei(client: &Client, rpc_url: &str) -> anyhow::Result<u128> {
    let response: serde_json::Value = client
        .post(rpc_url)
        .json(&json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "eth_gasPrice",
            "params": [],
        }))
        .send()
        .await?
        .json()
        .await?;

    if let Some(error) = response.get("error") {
        anyhow::bail!("eth_gasPrice rpc error: {error}");
    }
    let hex = response
        .get("result")
        .and_then(|v| v.as_str())
        .ok_or_else(|| anyhow::anyhow!("eth_gasPrice returned no hex result"))?;
    parse_hex_u128(hex).map_err(|e| anyhow::anyhow!("bad gas price hex: {e}"))
}

/// One on-chain venue the oracle tracks: its id, RPC, gas limit (for the
/// wei→USD math) and resolved native-token USD price.
#[derive(Clone)]
struct OracleVenue {
    id: ExchangeId,
    rpc_url: String,
    gas_limit: u64,
    native_token_usd: Decimal,
}

/// Build the tracked-venue list from the parsed venue configs. Only on-chain
/// venues with a resolvable native-token price (config override or per-chain
/// default) are tracked — others keep their static `gas_cost_usd` seed.
fn collect_oracle_venues(venues: &[(ExchangeId, OnChainConfig)]) -> Vec<OracleVenue> {
    venues
        .iter()
        .filter_map(|(id, onchain)| {
            let native_token_usd = if onchain.native_token_usd > Decimal::ZERO {
                onchain.native_token_usd
            } else {
                default_native_token_usd(onchain.chain_id)
            };
            if native_token_usd <= Decimal::ZERO {
                info!(
                    venue = %id,
                    chain_id = onchain.chain_id,
                    "gas oracle: no native-token USD price (set ARB_NATIVE_TOKEN_USD) \u{2014} \
                     keeping static gas_cost_usd estimate for this venue"
                );
                return None;
            }
            Some(OracleVenue {
                id: id.clone(),
                rpc_url: onchain.rpc_url.clone(),
                gas_limit: onchain.gas_limit,
                native_token_usd,
            })
        })
        .collect()
}

/// Spawn the background gas oracle. Returns a no-op completed task when there's
/// nothing to track (pure-CEX profile, or no venue with a native price) so the
/// caller can `.abort()` it unconditionally. The `shared` map must already be
/// seeded with the static `gas_cost_usd` values (the oracle only ever *raises
/// the accuracy* of existing entries; it never inserts a venue the gate didn't
/// already know about).
pub fn spawn_gas_oracle(
    venues: Vec<(ExchangeId, OnChainConfig)>,
    shared: GasCostMap,
    mut shutdown_rx: watch::Receiver<bool>,
    refresh_every: Duration,
) -> tokio::task::JoinHandle<()> {
    let tracked = collect_oracle_venues(&venues);
    if tracked.is_empty() {
        return tokio::spawn(async {});
    }

    info!(
        venues = tracked.len(),
        refresh_secs = refresh_every.as_secs(),
        "gas oracle: tracking live eth_gasPrice for on-chain venue(s)"
    );

    tokio::spawn(async move {
        let client = build_low_latency_client();
        let mut ticker = interval(refresh_every);
        ticker.set_missed_tick_behavior(MissedTickBehavior::Skip);

        loop {
            tokio::select! {
                _ = ticker.tick() => {
                    for venue in &tracked {
                        match fetch_gas_price_wei(&client, &venue.rpc_url).await {
                            Ok(gas_price_wei) => {
                                if let Some(cost_usd) = live_gas_cost_usd(
                                    gas_price_wei,
                                    venue.gas_limit,
                                    venue.native_token_usd,
                                ) {
                                    let gwei = gas_price_wei as f64 / 1e9;
                                    if let Ok(mut guard) = shared.write() {
                                        guard.insert(venue.id.clone(), cost_usd);
                                    }
                                    debug!(
                                        venue = %venue.id,
                                        gas_price_gwei = format!("{gwei:.2}"),
                                        gas_cost_usd = %cost_usd,
                                        "gas oracle: refreshed live gas cost"
                                    );
                                }
                            }
                            Err(error) => {
                                // Keep the last good (or seed) value — never zero
                                // out the gate's gas charge on a transient RPC blip.
                                warn!(
                                    venue = %venue.id,
                                    %error,
                                    "gas oracle: eth_gasPrice fetch failed; keeping previous gas cost"
                                );
                            }
                        }
                    }
                }
                _ = shutdown_rx.changed() => break,
            }
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    #[test]
    fn converts_gas_price_to_usd() {
        // 30 gwei × 450k gas = 0.0135 ETH; at $3000/ETH ⇒ $40.50.
        let gas_price_wei = 30_000_000_000u128; // 30 gwei
        let cost = live_gas_cost_usd(gas_price_wei, 450_000, dec!(3000)).unwrap();
        assert_eq!(cost, dec!(40.50));
    }

    #[test]
    fn cheap_l2_gas_is_cents() {
        // 0.01 gwei × 450k gas = 4.5e-6 ETH; at $3000 ⇒ $0.0135.
        let cost = live_gas_cost_usd(10_000_000u128, 450_000, dec!(3000)).unwrap();
        assert_eq!(cost, dec!(0.0135));
    }

    #[test]
    fn unknown_native_price_yields_none() {
        assert!(live_gas_cost_usd(30_000_000_000u128, 450_000, dec!(0)).is_none());
    }

    #[test]
    fn default_native_price_known_and_unknown_chains() {
        assert!(default_native_token_usd(42161) > Decimal::ZERO); // Arbitrum (ETH)
        assert!(default_native_token_usd(137) > Decimal::ZERO); // Polygon (POL)
        assert_eq!(default_native_token_usd(999_999), Decimal::ZERO); // unknown
    }
}
