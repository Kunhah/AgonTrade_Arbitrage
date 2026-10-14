use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use tokio::sync::watch;

use crate::api::{ApiState, serve};
use crate::auto_sweep;
use crate::database::{BOT_LEADER_LOCK_KEY, LeaderHandle, PgClient, RedisStateClient};
use crate::runtime::UserBotManager;
use crate::security::{AuthService, RateLimiter};

pub async fn run_from_env() -> Result<()> {
    let bind_addr = std::env::var("ARB_API_BIND").unwrap_or_else(|_| "0.0.0.0:8080".to_string());
    let pg = PgClient::from_env().await?;
    let redis = RedisStateClient::from_env().await?;
    let auth = Arc::new(AuthService::from_env()?);
    let manager = UserBotManager::new(pg.clone(), redis.clone());
    let stablecoin_screener = crate::stablecoin_screener::StablecoinScreener::from_env();
    stablecoin_screener.spawn();
    let volatile_screener = crate::stablecoin_screener::VolatileScreener::from_env();
    volatile_screener.spawn();
    // Public-data perp-spread scanner. Needs no profile or credentials, so it
    // serves the dashboard table whether or not any bot is running.
    let perp_spread_screener = crate::perp_spread_screener::PerpSpreadScreener::from_env();
    perp_spread_screener.spawn();
    // Public P2P ad books (Binance/Bybit/OKX). Signals only - P2P settles by
    // bank transfer, so nothing here can place an order.
    let p2p_screener = crate::p2p_screener::P2pScreener::from_env();
    p2p_screener.spawn();
    // P2P paper bots replay every scan through each active bot's simulated
    // lifecycle. Guarded by their own advisory lock, not the trading leader's,
    // so they run without live trading enabled.
    if crate::p2p_paper::paper_bots_enabled() {
        crate::p2p_paper::spawn_paper_runner(pg.clone(), p2p_screener.clone());
    }
    // Funding-rate arbitrage across every perp venue (CEX and on-chain).
    let funding_screener = crate::funding_screener::FundingScreener::from_env();
    funding_screener.spawn();
    let triangular_screener = crate::triangular_screener::TriangularScreener::from_env();
    triangular_screener.spawn();
    let dex_cex_screener = crate::dex_cex_screener::DexCexScreener::from_env();
    dex_cex_screener.spawn();

    // Two layers of safety against double-trading across replicas:
    //   1. ARB_RUN_PROFILES — operator intent (per Dokploy service)
    //   2. Postgres advisory lock — hard guarantee even if (1) is misset
    let wants_to_trade = profiles_enabled(std::env::var("ARB_RUN_PROFILES").ok().as_deref());

    if wants_to_trade {
        match pg.try_become_leader(BOT_LEADER_LOCK_KEY).await? {
            Some(handle) => {
                tracing::info!("acquired trading leader lock — starting profile workers");
                // Race exchange/RPC endpoints once *before* constructing any
                // trading adapter, so the first profile workers already adopt
                // the fastest reachable hosts. Bounded by the probe timeouts.
                crate::latency::prime_endpoints().await;
                manager.start_active_profiles().await?;
                spawn_leader_keepalive(handle);

                // Auto-sweep runs only on the leader replica — otherwise two
                // replicas would each try to convert the same balance and one
                // would race the other to a "insufficient funds" error.
                let (_sweep_shutdown_tx, sweep_shutdown_rx) = watch::channel(false);
                // Hold the sender forever so the worker only stops when the
                // process exits. Future cleanup work could thread this through
                // a shared shutdown signal alongside the leader keepalive.
                std::mem::forget(_sweep_shutdown_tx);
                auto_sweep::spawn_worker(pg.clone(), sweep_shutdown_rx);

                // Polymarket prediction-arb scanner — leader-only so
                // opportunities aren't double-recorded. Opt-in via
                // POLYMARKET_SCANNER_ENABLED; paper-only (never places orders).
                let (_pred_shutdown_tx, pred_shutdown_rx) = watch::channel(false);
                std::mem::forget(_pred_shutdown_tx);
                crate::prediction::spawn_scanner(pg.clone(), pred_shutdown_rx);

                // Per-user prediction bots (opt-in POLYMARKET_BOTS_ENABLED). Runs
                // each active bot's engine over one shared market snapshot.
                let (_pbot_shutdown_tx, pbot_shutdown_rx) = watch::channel(false);
                std::mem::forget(_pbot_shutdown_tx);
                crate::prediction::spawn_bot_manager(pg.clone(), pbot_shutdown_rx);

                // The three non-arb Polymarket strategies. Each is separately
                // opt-in and paper by default; each additionally needs its own
                // *_LIVE_ENABLED switch on top of POLYMARKET_LIVE_ENABLED, so
                // turning on live arb execution can never silently turn on a
                // strategy that carries directional risk.
                let (_dip_shutdown_tx, dip_shutdown_rx) = watch::channel(false);
                std::mem::forget(_dip_shutdown_tx);
                crate::dip_arb::spawn_dip_arb(pg.clone(), dip_shutdown_rx);

                let (_copy_shutdown_tx, copy_shutdown_rx) = watch::channel(false);
                std::mem::forget(_copy_shutdown_tx);
                crate::smart_money::spawn_copy_trader(pg.clone(), copy_shutdown_rx);

                let (_direct_shutdown_tx, direct_shutdown_rx) = watch::channel(false);
                std::mem::forget(_direct_shutdown_tx);
                crate::polymarket_direct::spawn_direct_trader(pg.clone(), direct_shutdown_rx);
            }
            None => {
                tracing::warn!(
                    "another replica owns the trading leader lock — running as API-only standby"
                );
            }
        }
    } else {
        tracing::warn!("trading disabled (ARB_RUN_PROFILES=false) — running as API-only standby");
    }

    // Background partition rollover so writes near month boundary always
    // land in a pre-created partition.
    {
        let pg = pg.clone();
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(Duration::from_secs(6 * 3600));
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                interval.tick().await;
                if let Err(error) = pg.ensure_recent_partitions().await {
                    tracing::warn!(?error, "failed to ensure recent partitions");
                }
            }
        });
    }

    // Exchange/RPC latency monitor — probes public CEX endpoints + blockchain
    // RPCs from this replica's vantage point so the dashboard can show which
    // venues are fastest to reach. Read-only (no trading), so it runs on every
    // replica unless explicitly disabled.
    let latency = crate::latency::LatencyMonitor::from_env();
    if crate::latency::LatencyMonitor::is_disabled() {
        tracing::info!("latency monitor disabled (ARB_LATENCY_DISABLED)");
    } else {
        latency.clone().spawn();
    }

    let state = ApiState {
        pg,
        redis,
        auth,
        rate_limiter: RateLimiter::new(),
        manager,
        latency,
        stablecoin_screener,
        volatile_screener,
        perp_spread_screener,
        p2p_screener,
        funding_screener,
        triangular_screener,
        dex_cex_screener,
    };

    serve(state, &bind_addr).await
}

/// Profile workers own long-lived market-data streams. Treat the absence of an
/// explicit operator choice as API-only mode: a missing/trimmed Dokploy value
/// must never silently start every active profile after a deploy.
pub fn profiles_enabled(value: Option<&str>) -> bool {
    matches!(
        value.map(str::trim).map(str::to_ascii_lowercase).as_deref(),
        Some("1" | "true" | "yes")
    )
}

/// Pings the leader connection periodically. If it ever fails (network
/// blip, Postgres restart, lock revoked), abort the process so Docker
/// restarts us and we either re-acquire or correctly hand off to a peer.
/// Crashing is the safe response: trading without lock confirmation could
/// cause double-fills.
fn spawn_leader_keepalive(mut handle: LeaderHandle) {
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(Duration::from_secs(15));
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            interval.tick().await;
            if let Err(error) = handle.ping().await {
                tracing::error!(?error, "leader lock connection lost — exiting to fail over");
                std::process::exit(1);
            }
        }
    });
}

#[cfg(test)]
mod tests {
    use super::profiles_enabled;

    #[test]
    fn profile_workers_are_explicitly_opt_in() {
        for value in [
            None,
            Some(""),
            Some("false"),
            Some("0"),
            Some("no"),
            Some("junk"),
        ] {
            assert!(!profiles_enabled(value), "{value:?} must remain API-only");
        }
        for value in [Some("1"), Some("true"), Some(" YES ")] {
            assert!(profiles_enabled(value), "{value:?} must opt in");
        }
    }
}
