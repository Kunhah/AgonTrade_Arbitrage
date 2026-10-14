use anyhow::Result;
use epochalquant_arbitrage::{
    app, backtest, config::BotConfig, import, polymarket_deposit_probe, polymarket_verify, record,
    service,
};
use tracing_subscriber::EnvFilter;

// Use jemalloc rather than glibc malloc.
//
// This process churns threads hard - Tokio's blocking pool, where every DNS
// lookup for an outbound connect runs, was measured oscillating between 15 and
// 130 threads - and glibc responds by minting a 64 MB arena per thread and
// never handing the memory back. Measured on a 16 GB host: 213 arenas holding
// ~12 GB, plus a main heap grown to 10.2 GB, for a live set of a few hundred
// MB. The total sat flat at ~21.8 GB, which is the signature of allocator
// retention rather than a leak: the memory is written once, freed, and kept.
// It drove the host into swap thrash (load 30+, memory fully stalled ~70% of
// the time) and took every other service on the box down with it.
//
// `MALLOC_ARENA_MAX` / `GLIBC_TUNABLES=glibc.malloc.arena_max` is the usual
// answer and does work in a standalone test against this same image, but it
// did *not* hold in this process - 213 arenas with the tunable verifiably set
// in /proc/1/environ. Rather than keep chasing why, switch allocators.
//
// The decay settings are the point of the change, not an incidental tuning:
// jemalloc's defaults keep dirty pages for 10 s and muzzy pages indefinitely,
// so a background thread plus short decay is what actually returns pages to
// the OS after a burst.
#[cfg(not(target_env = "msvc"))]
#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

#[cfg(not(target_env = "msvc"))]
#[allow(non_upper_case_globals)]
#[unsafe(export_name = "malloc_conf")]
pub static malloc_conf: &[u8] = b"background_thread:true,dirty_decay_ms:5000,muzzy_decay_ms:5000\0";

/// Runtime sized from the container's CPU quota rather than the host core
/// count — see `epochalquant_arbitrage::cpu_budget`. `#[tokio::main]` cannot
/// express that, so the runtime is built by hand and `run` holds what used to
/// be `main`'s body.
fn main() -> Result<()> {
    // Tracing first, so the runtime builder's sizing decision is logged.
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| EnvFilter::new("epochalquant_arbitrage=info")),
        )
        .with_target(false)
        .compact()
        .init();
    epochalquant_arbitrage::cpu_budget::build()?.block_on(run())
}

async fn run() -> Result<()> {
    match std::env::var("ARB_RUN_MODE")
        .unwrap_or_else(|_| "service".to_string())
        .as_str()
    {
        "single-run" => {
            let config = BotConfig::from_env()?.ok_or_else(|| {
                anyhow::anyhow!(
                    "ARB_RUN_MODE=single-run requires ARB_PROFILE to be set (demo, stablecoin, or dex). \
                     Set ARB_PROFILE=demo explicitly to run with the in-memory mock exchanges."
                )
            })?;
            app::run(config).await
        }
        "record" => {
            // Prefer a custom (venues, symbol) recording when ARB_RECORD_VENUES
            // is set; otherwise fall back to a fixed ARB_PROFILE preset.
            let config = match BotConfig::record_custom_from_env()? {
                Some(custom) => custom,
                None => BotConfig::from_env()?.ok_or_else(|| {
                    anyhow::anyhow!(
                        "ARB_RUN_MODE=record needs either ARB_RECORD_VENUES + ARB_RECORD_SYMBOL \
                         (custom capture) or ARB_PROFILE (e.g. stablecoin)."
                    )
                })?,
            };
            record::run(config).await
        }
        "backtest" => {
            let config = BotConfig::from_env()?.ok_or_else(|| {
                anyhow::anyhow!(
                    "ARB_RUN_MODE=backtest requires ARB_PROFILE to be set (defines symbols, fees, \
                     and scoring used to replay) plus ARB_BACKTEST_IN=<recording.jsonl>."
                )
            })?;
            backtest::run(config)
        }
        // Pure file transform - needs no profile/venues, just the CSV paths.
        "import" => import::run(),
        // Phase-1 live-path verification: one tiny order through a throwaway
        // wallet to prove signing + settlement against the real venue. Hard-
        // gated (POLYMARKET_VERIFY_LIVE + ack phrase); spends real funds.
        "verify-polymarket" => polymarket_verify::run_from_env().await,
        // Phase-2 custody forensics: read a deposit wallet's Safe config
        // (fallback handler, owners, guard) to resolve whether withdraw-safe
        // non-owner order-signer delegation is possible. Read-only, no funds.
        "probe-deposit-wallet" => polymarket_deposit_probe::run_from_env().await,
        // Read-only standalone discovery. Useful for validating public venue
        // coverage before running the full service; needs no DB or API keys.
        "screen-stablecoins" => {
            let snapshot =
                epochalquant_arbitrage::stablecoin_screener::StablecoinScreener::from_env()
                    .screen_once()
                    .await;
            println!("{}", serde_json::to_string_pretty(&snapshot)?);
            Ok(())
        }
        // Read-only cross-exchange volatile spot discovery. Requires no DB,
        // API keys, balances, or trading profile and never places an order.
        "screen-volatile" => {
            let snapshot =
                epochalquant_arbitrage::stablecoin_screener::VolatileScreener::from_env()
                    .screen_once()
                    .await;
            println!("{}", serde_json::to_string_pretty(&snapshot)?);
            Ok(())
        }
        // Read-only cross-venue perpetual discovery. Needs no DB, keys, or
        // profile. One cycle can never *qualify* a route - every pair's
        // baseline starts cold and warming it is the whole discipline - so use
        // this to confirm venue reachability and see the raw spreads.
        "screen-perp-spread" => {
            let snapshot =
                epochalquant_arbitrage::perp_spread_screener::PerpSpreadScreener::from_env()
                    .screen_once()
                    .await;
            println!("{}", serde_json::to_string_pretty(&snapshot)?);
            Ok(())
        }
        // Read-only P2P ad-book discovery across Binance, Bybit and OKX. Needs
        // no DB or keys. Prints the view for each configured fiat at the
        // default ticket (P2P_SCREENER_FIATS / P2P_SCREENER_TICKET_USDT).
        "screen-p2p" => {
            let screener = epochalquant_arbitrage::p2p_screener::P2pScreener::from_env();
            let first = screener
                .screen_once(&epochalquant_arbitrage::p2p_screener::P2pQuery::default())
                .await;
            println!("{}", serde_json::to_string_pretty(&first)?);
            for fiat in screener.config().fiats.iter().skip(1) {
                let view = screener
                    .view(&epochalquant_arbitrage::p2p_screener::P2pQuery {
                        fiat: Some(fiat.clone()),
                        ..Default::default()
                    })
                    .await;
                println!("{}", serde_json::to_string_pretty(&view)?);
            }
            Ok(())
        }
        // Read-only funding-rate arbitrage discovery across every perp venue.
        // Needs no DB or keys; reads a week of funding for the top routes.
        "screen-funding" => {
            let view = epochalquant_arbitrage::funding_screener::FundingScreener::from_env()
                .screen_once(&epochalquant_arbitrage::funding_screener::FundingQuery {
                    include_unverified: Some(true),
                    ..Default::default()
                })
                .await;
            println!("{}", serde_json::to_string_pretty(&view)?);
            Ok(())
        }
        // Read-only single-venue triangular loops across the spot venues.
        "screen-triangular" => {
            let snapshot =
                epochalquant_arbitrage::triangular_screener::TriangularScreener::from_env()
                    .screen_once()
                    .await;
            println!("{}", serde_json::to_string_pretty(&snapshot)?);
            Ok(())
        }
        // Read-only DEX-vs-CEX discovery through public DEX aggregators.
        "screen-dex-cex" => {
            let snapshot = epochalquant_arbitrage::dex_cex_screener::DexCexScreener::from_env()
                .screen_once()
                .await;
            println!("{}", serde_json::to_string_pretty(&snapshot)?);
            Ok(())
        }
        // Replay a P2P recording (P2P_RECORD_OUT) through the paper engine with
        // one bot's rules. Needs no DB or network.
        "backtest-p2p" => epochalquant_arbitrage::p2p_paper::run_backtest_from_env(),
        _ => service::run_from_env().await,
    }
}
