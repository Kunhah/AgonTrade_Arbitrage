use crate::exchanges::{
    binance_futures::BinanceFuturesExchange, binance_spot::BinanceSpotExchange,
    bingx::BingXExchange, bitfinex::BitfinexExchange, bitget::BitgetExchange,
    bitmart::BitMartExchange, bitstamp::BitstampExchange, bybit::BybitExchange,
    bybit_futures::BybitFuturesExchange, pacifica::PacificaExchange, coinbase::CoinbaseExchange, coinex::CoinExExchange,
    coinw::CoinWExchange, cryptocom::CryptoComExchange, gate::GateExchange,
    gemini::GeminiExchange, gmx_v2::GmxV2Exchange, htx::HtxExchange, kraken::KrakenExchange,
    kraken_futures::KrakenFuturesExchange, kucoin::KuCoinExchange, mexc::MexcExchange,
    mexc_futures::MexcFuturesExchange, okx::OkxExchange, onchain::OnChainConfig,
    onchain::OnChainDexExchange, pancakeswap::PancakeSwapExchange, polymarket::PolymarketExchange,
    poloniex::PoloniexExchange, sushiswap::SushiSwapExchange, traits::*,
    whitebit::WhiteBitExchange, xt::XtExchange,
};
use serde::{Deserialize, Serialize};
use std::sync::Arc;

/// Split `BASE<sep>QUOTE` (any of `/`, `-`, `_`) or a concatenated `BASEQUOTE`
/// against a known set of quote tickers. Returns (base, quote) uppercased.
/// Falls back to (whole, "") so callers can pass through opaque symbols.
fn split_pair(canonical: &str) -> (String, String) {
    let upper = canonical.trim().to_uppercase();
    for sep in ['/', '-', '_'] {
        if let Some((base, quote)) = upper.split_once(sep) {
            return (base.to_string(), quote.to_string());
        }
    }
    for quote in [
        "USDT", "USDC", "BUSD", "TUSD", "FDUSD", "DAI", "USD", "EUR", "GBP", "BTC", "ETH",
    ] {
        if upper.len() > quote.len() && upper.ends_with(quote) {
            let split = upper.len() - quote.len();
            return (upper[..split].to_string(), upper[split..].to_string());
        }
    }
    (upper, String::new())
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ExchangeConfig {
    pub exchange_type: ExchangeType,
    pub api_key: String,
    pub secret_key: String,
    pub passphrase: Option<String>, // For Coinbase
    pub is_testnet: bool,
    pub onchain: Option<OnChainConfig>,
    /// For GMX V2: which EVM chain (Arbitrum=42161, Avalanche=43114).
    /// Defaults to Arbitrum.
    #[serde(default)]
    pub gmx_chain_id: Option<u64>,
}

pub struct ExchangeFactory;

impl ExchangeFactory {
    /// Create a new exchange instance based on the configuration
    pub fn create_exchange(
        config: ExchangeConfig,
    ) -> Result<Arc<dyn Exchange>, Box<dyn std::error::Error + Send + Sync>> {
        let exchange: Arc<dyn Exchange> = match config.exchange_type {
            ExchangeType::BinanceSpot => {
                if config.is_testnet {
                    Arc::new(BinanceSpotExchange::new_testnet(
                        config.api_key,
                        config.secret_key,
                    ))
                } else {
                    Arc::new(BinanceSpotExchange::new(config.api_key, config.secret_key))
                }
            }
            ExchangeType::BinanceFutures => {
                if config.is_testnet {
                    Arc::new(BinanceFuturesExchange::new_testnet(
                        config.api_key,
                        config.secret_key,
                    ))
                } else {
                    Arc::new(BinanceFuturesExchange::new(
                        config.api_key,
                        config.secret_key,
                    ))
                }
            }
            ExchangeType::Bybit => Arc::new(BybitExchange::new(config.api_key, config.secret_key)),
            ExchangeType::BybitFutures => {
                if config.is_testnet {
                    Arc::new(BybitFuturesExchange::new_demo(
                        config.api_key,
                        config.secret_key,
                    ))
                } else {
                    Arc::new(BybitFuturesExchange::new(config.api_key, config.secret_key))
                }
            }
            // api_key = the user's Solana wallet address, secret_key = the
            // bound agent's secret key (signs orders for that account).
            ExchangeType::Pacifica => Arc::new(PacificaExchange::new(
                config.api_key,
                config.secret_key,
                config.is_testnet,
            )?),
            ExchangeType::Coinbase => {
                let passphrase = config
                    .passphrase
                    .ok_or("Passphrase required for Coinbase")?;

                if config.is_testnet {
                    Arc::new(CoinbaseExchange::new_sandbox(
                        config.api_key,
                        config.secret_key,
                        passphrase,
                    )?)
                } else {
                    Arc::new(CoinbaseExchange::new(
                        config.api_key,
                        config.secret_key,
                        passphrase,
                    )?)
                }
            }
            ExchangeType::MEXC => Arc::new(MexcExchange::new(config.api_key, config.secret_key)),
            // Public contract endpoints only - the adapter takes no credentials
            // because MEXC won't accept contract orders from ordinary keys.
            ExchangeType::MEXCFutures => Arc::new(MexcFuturesExchange::new()),
            ExchangeType::OKX => {
                let passphrase = config.passphrase.ok_or("Passphrase required for OKX")?;
                if config.is_testnet {
                    Arc::new(OkxExchange::new_demo(
                        config.api_key,
                        config.secret_key,
                        passphrase,
                    ))
                } else {
                    Arc::new(OkxExchange::new(
                        config.api_key,
                        config.secret_key,
                        passphrase,
                    ))
                }
            }
            ExchangeType::BloFin => {
                let passphrase = config.passphrase.ok_or("Passphrase required for BloFin")?;
                if config.is_testnet {
                    Arc::new(crate::exchanges::blofin::BloFinExchange::new_demo(
                        config.api_key,
                        config.secret_key,
                        passphrase,
                    ))
                } else {
                    Arc::new(crate::exchanges::blofin::BloFinExchange::new(
                        config.api_key,
                        config.secret_key,
                        passphrase,
                    ))
                }
            }
            ExchangeType::Kraken => {
                Arc::new(KrakenExchange::new(config.api_key, config.secret_key))
            }
            ExchangeType::KrakenFutures => {
                if config.is_testnet {
                    Arc::new(KrakenFuturesExchange::new_demo(
                        config.api_key,
                        config.secret_key,
                    ))
                } else {
                    Arc::new(KrakenFuturesExchange::new(
                        config.api_key,
                        config.secret_key,
                    ))
                }
            }
            ExchangeType::KuCoin => {
                let passphrase = config.passphrase.ok_or("Passphrase required for KuCoin")?;
                Arc::new(KuCoinExchange::new(
                    config.api_key,
                    config.secret_key,
                    passphrase,
                ))
            }
            ExchangeType::CoinEx => {
                Arc::new(CoinExExchange::new(config.api_key, config.secret_key))
            }
            ExchangeType::CoinW => Arc::new(CoinWExchange::new(config.api_key, config.secret_key)),
            ExchangeType::Gate => Arc::new(GateExchange::new(config.api_key, config.secret_key)),
            ExchangeType::Bitget => {
                let passphrase = config.passphrase.ok_or("Passphrase required for Bitget")?;
                Arc::new(BitgetExchange::new(
                    config.api_key,
                    config.secret_key,
                    passphrase,
                ))
            }
            ExchangeType::HTX => Arc::new(HtxExchange::new(config.api_key, config.secret_key)),
            ExchangeType::Bitfinex => {
                Arc::new(BitfinexExchange::new(config.api_key, config.secret_key))
            }
            ExchangeType::Bitstamp => {
                Arc::new(BitstampExchange::new(config.api_key, config.secret_key))
            }
            ExchangeType::Gemini => {
                Arc::new(GeminiExchange::new(config.api_key, config.secret_key))
            }
            ExchangeType::CryptoCom => {
                Arc::new(CryptoComExchange::new(config.api_key, config.secret_key))
            }
            ExchangeType::BingX => Arc::new(BingXExchange::new(config.api_key, config.secret_key)),
            ExchangeType::BitMart => {
                // BitMart calls it the key's "memo"; it is signed like a passphrase.
                let memo = config.passphrase.ok_or("API memo required for BitMart")?;
                Arc::new(BitMartExchange::new(config.api_key, config.secret_key, memo))
            }
            ExchangeType::Poloniex => {
                Arc::new(PoloniexExchange::new(config.api_key, config.secret_key))
            }
            ExchangeType::XT => Arc::new(XtExchange::new(config.api_key, config.secret_key)),
            ExchangeType::WhiteBIT => {
                Arc::new(WhiteBitExchange::new(config.api_key, config.secret_key))
            }
            ExchangeType::GmxV2 => {
                // GMX V2 signs on the user's wallet - no api_key/secret needed,
                // just the target chain.
                let chain_id = config.gmx_chain_id.unwrap_or(42161);
                Arc::new(GmxV2Exchange::new(chain_id))
            }
            ExchangeType::PancakeSwap => Arc::new(PancakeSwapExchange::new(
                config
                    .onchain
                    .clone()
                    .ok_or("On-chain config required for PancakeSwap")?,
            )?),
            ExchangeType::SushiSwap => Arc::new(SushiSwapExchange::new(
                config
                    .onchain
                    .clone()
                    .ok_or("On-chain config required for SushiSwap")?,
            )?),
            ExchangeType::OnChain => Arc::new(OnChainDexExchange::new(
                "OnChain",
                ExchangeType::OnChain,
                config
                    .onchain
                    .ok_or("On-chain config required for OnChain")?,
            )?),
            ExchangeType::Polymarket => {
                // Read-only data source: public CLOB/Gamma endpoints, no creds.
                Arc::new(PolymarketExchange::new())
            }
        };

        Ok(exchange)
    }

    /// Every exchange type we know how to instantiate - including ones that
    /// can't trade yet. Use [`Self::trading_exchanges`] for the user-facing list.
    pub fn all_exchanges() -> Vec<ExchangeType> {
        vec![
            ExchangeType::BinanceSpot,
            ExchangeType::BinanceFutures,
            ExchangeType::Bybit,
            ExchangeType::BybitFutures,
            ExchangeType::Pacifica,
            ExchangeType::Coinbase,
            ExchangeType::MEXC,
            ExchangeType::MEXCFutures,
            ExchangeType::OKX,
            ExchangeType::BloFin,
            ExchangeType::Kraken,
            ExchangeType::KuCoin,
            ExchangeType::CoinEx,
            ExchangeType::CoinW,
            ExchangeType::Gate,
            ExchangeType::Bitget,
            ExchangeType::HTX,
            ExchangeType::Bitfinex,
            ExchangeType::Bitstamp,
            ExchangeType::Gemini,
            ExchangeType::CryptoCom,
            ExchangeType::BingX,
            ExchangeType::BitMart,
            ExchangeType::Poloniex,
            ExchangeType::XT,
            ExchangeType::WhiteBIT,
            ExchangeType::PancakeSwap,
            ExchangeType::SushiSwap,
            ExchangeType::GmxV2,
            ExchangeType::Polymarket,
        ]
    }

    /// Exchanges whose place/cancel/balances triad is implemented - i.e. those
    /// the dashboard can offer as live or simulated trading targets.
    pub fn trading_exchanges() -> Vec<ExchangeType> {
        Self::all_exchanges()
            .into_iter()
            // can_trade() requires place/cancel/balances. On-chain DEX swaps are atomic and
            // can't be canceled, so they fail that triad despite being valid arb targets.
            // Add OnChain explicitly rather than relaxing the global predicate.
            .filter(|t| Self::capabilities(t).can_trade() || matches!(t, ExchangeType::OnChain))
            .collect()
    }

    /// Backwards-compatible alias. The "supported" surface area now means
    /// "supported for trading" - half-implemented adapters are hidden.
    pub fn get_supported_exchanges() -> Vec<ExchangeType> {
        Self::trading_exchanges()
    }

    /// Static capability table. Update this when implementing or removing
    /// a method on a exchange adapter.
    pub fn capabilities(exchange_type: &ExchangeType) -> ExchangeCapabilities {
        let futures = Self::supports_futures(exchange_type);

        match exchange_type {
            ExchangeType::BinanceSpot
            | ExchangeType::BinanceFutures
            | ExchangeType::Coinbase
            | ExchangeType::Kraken => ExchangeCapabilities {
                place_order: true,
                cancel_order: true,
                get_order: true,
                get_balances: true,
                get_positions: futures,
                klines: true,
                kline_websocket: true,
                quote_websocket: matches!(
                    exchange_type,
                    ExchangeType::BinanceSpot | ExchangeType::BinanceFutures
                ),
                futures,
                leverage: futures,
                // Sweep is only meaningful on a spot venue - futures balances
                // are quote-collateral only, not separate volatile assets.
                can_convert: !futures,
            },
            ExchangeType::Bybit => ExchangeCapabilities {
                place_order: true,
                cancel_order: true,
                get_order: true,
                get_balances: true,
                get_positions: false,
                klines: true,
                kline_websocket: true,
                quote_websocket: true,
                futures: false,
                leverage: false,
                can_convert: true,
            },
            ExchangeType::KuCoin => ExchangeCapabilities {
                place_order: true,
                cancel_order: true,
                get_order: true,
                get_balances: true,
                get_positions: false,
                klines: true,
                kline_websocket: true,
                quote_websocket: true,
                futures: false,
                leverage: false,
                can_convert: true,
            },
            ExchangeType::OKX => ExchangeCapabilities {
                place_order: true,
                cancel_order: true,
                get_order: true,
                get_balances: true,
                get_positions: false,
                klines: true,
                kline_websocket: true,
                quote_websocket: true,
                futures: false,
                leverage: false,
                can_convert: true,
            },
            // BloFin is perps-only, so unlike the OKX adapter (spot-wired) it
            // reports positions/futures/leverage. `can_convert` is false: a
            // futures balance is quote collateral, not a volatile asset the
            // auto-sweep worker could swap.
            ExchangeType::BloFin => ExchangeCapabilities {
                place_order: true,
                cancel_order: true,
                get_order: true,
                get_balances: true,
                get_positions: true,
                klines: true,
                kline_websocket: true,
                quote_websocket: true,
                futures: true,
                leverage: true,
                can_convert: false,
            },
            ExchangeType::MEXC => ExchangeCapabilities {
                place_order: true,
                cancel_order: true,
                get_order: true,
                get_balances: true,
                get_positions: false,
                klines: true,
                kline_websocket: true,
                quote_websocket: true,
                futures: false,
                leverage: false,
                can_convert: true,
            },
            ExchangeType::CoinW => ExchangeCapabilities {
                place_order: true,
                cancel_order: true,
                get_order: true,
                get_balances: true,
                get_positions: false,
                klines: true,
                kline_websocket: true,
                quote_websocket: true,
                futures: false,
                leverage: false,
                can_convert: true,
            },
            ExchangeType::CoinEx => ExchangeCapabilities {
                place_order: true,
                cancel_order: true,
                get_order: true,
                get_balances: true,
                get_positions: false,
                klines: true,
                kline_websocket: true,
                quote_websocket: true,
                futures: false,
                leverage: false,
                can_convert: true,
            },
            // The long-tail spot venues share one shape: full REST trading,
            // REST klines, and a combined quote stream. None wires a kline
            // stream (candles are polled), and none is a derivative venue.
            ExchangeType::Gate
            | ExchangeType::Bitget
            | ExchangeType::HTX
            | ExchangeType::Bitfinex
            | ExchangeType::Bitstamp
            | ExchangeType::Gemini
            | ExchangeType::CryptoCom
            | ExchangeType::BingX
            | ExchangeType::BitMart
            | ExchangeType::Poloniex
            | ExchangeType::XT
            | ExchangeType::WhiteBIT => ExchangeCapabilities {
                place_order: true,
                cancel_order: true,
                get_order: true,
                get_balances: true,
                get_positions: false,
                klines: true,
                kline_websocket: false,
                quote_websocket: true,
                futures: false,
                leverage: false,
                // The default sweep is a market SELL, which every one of these
                // accepts in base units - except Gemini, which has no market
                // orders at all.
                can_convert: !matches!(exchange_type, ExchangeType::Gemini),
            },
            ExchangeType::PancakeSwap | ExchangeType::SushiSwap => ExchangeCapabilities {
                place_order: true,
                cancel_order: false,
                get_order: false,
                get_balances: true,
                get_positions: false,
                klines: false,
                kline_websocket: false,
                quote_websocket: false,
                futures: false,
                leverage: false,
                // DEX swaps would need the on-chain router path; out of scope
                // for the auto-sweep MVP.
                can_convert: false,
            },
            ExchangeType::GmxV2 => ExchangeCapabilities {
                // The trade triad runs through prepare_evm_order on the frontend, not the CEX
                // path, so flag the CEX-shaped capabilities false to keep GMX V2 out of the
                // dashboard's can_trade() filter.
                place_order: false,
                cancel_order: false,
                get_order: false,
                get_balances: false,
                get_positions: false,
                klines: false,
                kline_websocket: false,
                quote_websocket: false,
                futures: true,
                leverage: true,
                can_convert: false,
            },
            ExchangeType::BybitFutures => ExchangeCapabilities {
                place_order: true,
                cancel_order: true,
                get_order: true,
                get_balances: true,
                get_positions: true,
                klines: true,
                kline_websocket: true,
                quote_websocket: true,
                futures: true,
                leverage: true,
                // Perp balances are quote collateral, not separate volatile
                // assets, so there is nothing for the sweeper to convert.
                can_convert: false,
            },
            ExchangeType::Pacifica => ExchangeCapabilities {
                place_order: true,
                cancel_order: true,
                get_order: true,
                get_balances: true,
                get_positions: true,
                klines: true,
                // Quotes are polled over REST; no stream is wired here.
                kline_websocket: false,
                quote_websocket: false,
                futures: true,
                leverage: true,
                // The balance is USDC collateral: nothing to convert.
                can_convert: false,
            },
            ExchangeType::MEXCFutures => ExchangeCapabilities {
                // Data-only: MEXC restricts contract order placement to
                // approved accounts, so every trading method errors and the
                // venue must not reach the dashboard's trading targets. See
                // `exchanges/mexc_futures.rs`.
                place_order: false,
                cancel_order: false,
                get_order: false,
                get_balances: false,
                get_positions: false,
                klines: true,
                kline_websocket: false,
                quote_websocket: true,
                futures: true,
                leverage: false,
                can_convert: false,
            },
            ExchangeType::KrakenFutures => ExchangeCapabilities {
                place_order: true,
                cancel_order: true,
                get_order: true,
                get_balances: true,
                get_positions: true,
                // Quotes stream over the Kraken Futures public WS ticker
                // feed. Klines/kline-WS aren't wired into our adapter yet,
                // so candle data still falls back to REST polling.
                klines: false,
                kline_websocket: false,
                quote_websocket: true,
                futures: true,
                leverage: true,
                can_convert: false,
            },
            ExchangeType::OnChain => ExchangeCapabilities {
                // Live swaps (UniV2 router) plus ERC-20 balance and pool price reads. Swaps are
                // atomic, so cancel/get_order stay false; trading_exchanges whitelists OnChain.
                place_order: true,
                cancel_order: false,
                get_order: false,
                get_balances: true,
                get_positions: false,
                klines: false,
                kline_websocket: false,
                quote_websocket: false,
                futures: false,
                leverage: false,
                can_convert: false,
            },
            ExchangeType::Polymarket => ExchangeCapabilities {
                // Read-only data source: serves the public CLOB order book but places no orders
                // yet, so it surfaces in the catalog as a source rather than a trading target.
                place_order: false,
                cancel_order: false,
                get_order: false,
                get_balances: false,
                get_positions: false,
                klines: false,
                kline_websocket: false,
                quote_websocket: false,
                futures: false,
                leverage: false,
                can_convert: false,
            },
        }
    }

    /// Check if a exchange supports futures trading
    pub fn supports_futures(exchange_type: &ExchangeType) -> bool {
        matches!(
            exchange_type,
            ExchangeType::BinanceFutures
                | ExchangeType::BybitFutures
                | ExchangeType::Pacifica
                | ExchangeType::MEXCFutures
                | ExchangeType::GmxV2
        )
    }

    /// Check if a exchange supports leverage
    pub fn supports_leverage(exchange_type: &ExchangeType) -> bool {
        Self::supports_futures(exchange_type)
    }

    /// Get default leverage limits for a exchange
    pub fn get_leverage_limits(exchange_type: &ExchangeType) -> Option<(u32, u32)> {
        match exchange_type {
            ExchangeType::BinanceFutures => Some((1, 125)),
            ExchangeType::BybitFutures => Some((1, 100)),
            // Per-market caps (50x BTC, 20x SOL); the adapter clamps to each.
            ExchangeType::Pacifica => Some((1, 50)),
            // GMX V2 leverage caps vary per market; 50x is the practical ceiling.
            ExchangeType::GmxV2 => Some((1, 50)),
            _ => None,
        }
    }

    /// Map a canonical "BASE/QUOTE" pair to the symbol form a given exchange
    /// expects on the wire. Operators enter `BTC/USDT` once and the bot rewrites
    /// it for each venue (Binance `BTCUSDT`, KuCoin `BTC-USDT`, CoinW `BTC_USDT`,
    /// Kraken `BTC/USDT` for WS - the Kraken adapter converts to `XBTUSDT`
    /// internally for REST).
    pub fn canonical_exchange_symbol(exchange_type: &ExchangeType, canonical: &str) -> String {
        let (base, quote) = split_pair(canonical);
        if quote.is_empty() {
            return base;
        }
        match exchange_type {
            ExchangeType::BinanceSpot
            | ExchangeType::BinanceFutures
            | ExchangeType::Bybit
            | ExchangeType::BybitFutures
            | ExchangeType::MEXC
            | ExchangeType::CoinEx => format!("{base}{quote}"),
            // MEXC's contract API keeps the separator its spot API drops.
            ExchangeType::MEXCFutures => format!("{base}_{quote}"),
            ExchangeType::KuCoin
            | ExchangeType::OKX
            | ExchangeType::BloFin
            | ExchangeType::BingX
            | ExchangeType::Coinbase => {
                format!("{base}-{quote}")
            }
            ExchangeType::CoinW
            | ExchangeType::Gate
            | ExchangeType::CryptoCom
            | ExchangeType::BitMart
            | ExchangeType::Poloniex
            | ExchangeType::WhiteBIT => format!("{base}_{quote}"),
            ExchangeType::Bitget => format!("{base}{quote}"),
            ExchangeType::HTX | ExchangeType::Bitstamp | ExchangeType::Gemini => {
                format!("{base}{quote}").to_lowercase()
            }
            ExchangeType::XT => format!("{base}_{quote}").to_lowercase(),
            // `tBTCUST`: Bitfinex's own currency codes, colon for long tickers.
            ExchangeType::Bitfinex => crate::exchanges::bitfinex::bitfinex_symbol(&base, &quote),
            ExchangeType::Kraken | ExchangeType::KrakenFutures => format!("{base}/{quote}"),
            ExchangeType::PancakeSwap
            | ExchangeType::SushiSwap
            | ExchangeType::OnChain
            | ExchangeType::GmxV2 => format!("{base}/{quote}"),
            // Markets are named by their base (BTC, kPEPE), whatever the quote.
            ExchangeType::Pacifica => crate::exchanges::pacifica::market_for_symbol(canonical),
            // Polymarket "symbols" are opaque CLOB token ids, not BASE/QUOTE
            // pairs - pass them through unchanged.
            ExchangeType::Polymarket => canonical.trim().to_string(),
        }
    }

    /// Validate exchange configuration
    pub fn validate_config(config: &ExchangeConfig) -> Result<(), String> {
        match config.exchange_type {
            ExchangeType::GmxV2 => {
                // GMX V2 signs on the user's wallet (frontend MetaMask/WalletConnect),
                // so the bot does not need an API key/secret. Just validate the chain.
                match config.gmx_chain_id.unwrap_or(42161) {
                    42161 | 43114 => {}
                    other => {
                        return Err(format!(
                            "GMX V2 supports Arbitrum (42161) and Avalanche (43114), got chain_id={}",
                            other
                        ));
                    }
                }
            }
            ExchangeType::Pacifica => {
                // A Solana address is 32 bytes in base58.
                let is_address = bs58::decode(config.api_key.trim())
                    .into_vec()
                    .is_ok_and(|bytes| bytes.len() == 32);
                if !is_address {
                    return Err("Solana Perps needs the Solana wallet address of the account to trade".to_string());
                }
                if config.secret_key.trim().is_empty() {
                    return Err("Solana Perps needs a bound agent wallet key".to_string());
                }
            }
            ExchangeType::PancakeSwap | ExchangeType::SushiSwap => {
                let Some(onchain) = config.onchain.as_ref() else {
                    return Err("On-chain config is required for DEX exchanges".to_string());
                };

                if onchain.rpc_url.is_empty() {
                    return Err("RPC URL is required for DEX exchanges".to_string());
                }
            }
            ExchangeType::Polymarket => {
                // Read-only public data source - no API key/secret required.
            }
            _ => {
                if config.api_key.is_empty() {
                    return Err("API key is required".to_string());
                }

                if config.secret_key.is_empty() {
                    return Err("Secret key is required".to_string());
                }

                if matches!(
                    config.exchange_type,
                    ExchangeType::Coinbase
                        | ExchangeType::OKX
                        | ExchangeType::KuCoin
                        | ExchangeType::Bitget
                        | ExchangeType::BitMart
                        | ExchangeType::BloFin
                ) {
                    if config.passphrase.is_none() || config.passphrase.as_ref().unwrap().is_empty()
                    {
                        return Err("Passphrase is required for this exchange".to_string());
                    }
                }
            }
        }

        Ok(())
    }
}
