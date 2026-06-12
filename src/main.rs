use anyhow::Result;
use epochalquant_arbitrage::{app, backtest, config::BotConfig, import, record, service};
use tracing_subscriber::EnvFilter;

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| EnvFilter::new("epochalquant_arbitrage=info")),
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
        // Pure file transform — needs no profile/venues, just the CSV paths.
        "import" => import::run(),
        _ => service::run_from_env().await,
    }
}
