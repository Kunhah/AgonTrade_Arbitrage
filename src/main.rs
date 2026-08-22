use anyhow::Result;
use epochalquant_arbitrage::{
    app, backtest, config::BotConfig, import, polymarket_deposit_probe, polymarket_verify, record,
    service,
};
use tracing_subscriber::EnvFilter;

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("epochalquant_arbitrage=info")),
        )
        .with_target(false)
        .compact()
        .init();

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
            let snapshot = epochalquant_arbitrage::stablecoin_screener::StablecoinScreener::from_env()
                .screen_once()
                .await;
            println!("{}", serde_json::to_string_pretty(&snapshot)?);
            Ok(())
        }
        // Read-only cross-exchange volatile spot discovery. Requires no DB,
        // API keys, balances, or trading profile and never places an order.
        "screen-volatile" => {
            let snapshot = epochalquant_arbitrage::stablecoin_screener::VolatileScreener::from_env()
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
            let snapshot = epochalquant_arbitrage::perp_spread_screener::PerpSpreadScreener::from_env()
                .screen_once()
                .await;
            println!("{}", serde_json::to_string_pretty(&snapshot)?);
            Ok(())
        }
        _ => service::run_from_env().await,
    }
}
