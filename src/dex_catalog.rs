//! Built-in catalog of chains, tokens and DEX venues.
//!
//! # Why this exists
//!
//! Adding a CEX venue to a bot is one dropdown. Adding a DEX venue used to mean
//! hand-writing a JSON blob with an RPC URL, a chain id, a router or pool
//! address, a quoter address, a fee tier, and every traded token's address and
//! decimals - roughly a dozen values that are individually easy to get wrong and
//! whose failure mode is *silence*: a wrong address makes `eth_call` revert, the
//! adapter logs a miss, and the venue simply never quotes. The bot looks healthy
//! and finds nothing.
//!
//! This module is the fix. It turns "configure a DEX" into three choices -
//! chain, venue, pair - and derives everything else. The frontend renders it as
//! dropdowns; [`build_onchain_config`] lowers a selection into the
//! [`OnChainConfig`] the adapter already understands, so nothing downstream
//! changes.
//!
//! # Trust model - read this before adding entries
//!
//! Every address below is a *starting point*, not an oracle. Contracts get
//! redeployed, chains fork their canonical tokens (Polygon and Arbitrum both
//! ship a bridged *and* a native USDC, which are different tokens at different
//! addresses with different liquidity), and a catalog entry that was right last
//! year can quietly rot. Because the failure mode is silence, a stale entry is
//! worse than a missing one.
//!
//! So the catalog is deliberately **not** treated as authoritative anywhere in
//! the system. [`crate::dex_verify`] quotes a selection against a live RPC
//! before it is ever saved, and the frontend refuses to create a venue that
//! fails that check. That is what makes shipping a broad table safe: an entry
//! that is wrong shows up as an immediate, legible error at setup time instead
//! of a bot that runs for a week and finds nothing.

use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use serde::{Deserialize, Serialize};

use crate::exchanges::{MevProtection, OnChainConfig, OnChainToken, PoolKind};

/// A supported EVM chain, with the cost/latency facts the paper simulator needs
/// to price an on-chain leg honestly.
#[derive(Debug, Clone, Serialize)]
pub struct ChainInfo {
    pub chain_id: u64,
    pub name: &'static str,
    /// Ticker of the gas token. Gas is paid in this, so converting a gas
    /// estimate into USD needs its price - see [`native_price_symbol`].
    pub native_symbol: &'static str,
    /// Approximate block time (ms). Used as the venue's simulated
    /// detect-to-fill latency: a swap lands a block later, not a CEX round
    /// trip later. This is a *floor* - it ignores mempool queueing and assumes
    /// the transaction is not reordered around.
    pub block_latency_ms: u64,
    /// Fallback per-swap gas cost (USD) used when live gas pricing is
    /// unavailable. Deliberately pessimistic: a paper run that under-promises
    /// is recoverable, one that over-promises is not.
    pub fallback_gas_cost_usd: Decimal,
}

/// The CEX symbol whose mid-price converts this chain's gas token into USD.
/// `None` for chains whose gas token has no obvious liquid USD pair in the
/// venues the bot already streams (the caller then falls back to the static
/// per-chain gas estimate).
pub fn native_price_symbol(chain_id: u64) -> Option<&'static str> {
    match chain_id {
        // The L2s below all pay gas in ETH, so they price off the same pair.
        1 | 10 | 8453 | 42161 => Some("ETH/USDT"),
        56 => Some("BNB/USDT"),
        137 => Some("POL/USDT"),
        43114 => Some("AVAX/USDT"),
        _ => None,
    }
}

pub const CHAINS: &[ChainInfo] = &[
    ChainInfo {
        chain_id: 1,
        name: "Ethereum",
        native_symbol: "ETH",
        block_latency_ms: 12_000,
        fallback_gas_cost_usd: dec!(3.00),
    },
    ChainInfo {
        chain_id: 42161,
        name: "Arbitrum One",
        native_symbol: "ETH",
        block_latency_ms: 250,
        fallback_gas_cost_usd: dec!(0.03),
    },
    ChainInfo {
        chain_id: 8453,
        name: "Base",
        native_symbol: "ETH",
        block_latency_ms: 2_000,
        fallback_gas_cost_usd: dec!(0.02),
    },
    ChainInfo {
        chain_id: 10,
        name: "Optimism",
        native_symbol: "ETH",
        block_latency_ms: 2_000,
        fallback_gas_cost_usd: dec!(0.03),
    },
    ChainInfo {
        chain_id: 56,
        name: "BNB Chain",
        native_symbol: "BNB",
        block_latency_ms: 750,
        fallback_gas_cost_usd: dec!(0.15),
    },
    ChainInfo {
        chain_id: 137,
        name: "Polygon PoS",
        native_symbol: "POL",
        block_latency_ms: 2_000,
        fallback_gas_cost_usd: dec!(0.01),
    },
    ChainInfo {
        chain_id: 43114,
        name: "Avalanche C-Chain",
        native_symbol: "AVAX",
        block_latency_ms: 2_000,
        fallback_gas_cost_usd: dec!(0.10),
    },
];

pub fn chain(chain_id: u64) -> Option<&'static ChainInfo> {
    CHAINS.iter().find(|entry| entry.chain_id == chain_id)
}

/// An ERC-20 the catalog can trade, on one specific chain.
#[derive(Debug, Clone, Serialize)]
pub struct CatalogToken {
    pub chain_id: u64,
    /// Canonical ticker as the bot's symbols use it (`WETH`, `USDC`).
    pub symbol: &'static str,
    pub address: &'static str,
    pub decimals: u8,
    /// Human note for the disambiguating cases. The bridged/native USDC split
    /// is the one that bites: they are separate tokens with separate pools, and
    /// picking the illiquid one produces a venue that quotes but never fills.
    pub note: Option<&'static str>,
}

pub const TOKENS: &[CatalogToken] = &[
    // ---- Ethereum ----
    CatalogToken {
        chain_id: 1,
        symbol: "WETH",
        address: "0xC02aaA39b223FE8D0A0e5C4F27eAD9083C756Cc2",
        decimals: 18,
        note: None,
    },
    CatalogToken {
        chain_id: 1,
        symbol: "USDC",
        address: "0xA0b86991c6218b36c1d19D4a2e9Eb0cE3606eB48",
        decimals: 6,
        note: None,
    },
    CatalogToken {
        chain_id: 1,
        symbol: "USDT",
        address: "0xdAC17F958D2ee523a2206206994597C13D831ec7",
        decimals: 6,
        note: None,
    },
    CatalogToken {
        chain_id: 1,
        symbol: "DAI",
        address: "0x6B175474E89094C44Da98b954EedeAC495271d0F",
        decimals: 18,
        note: None,
    },
    CatalogToken {
        chain_id: 1,
        symbol: "WBTC",
        address: "0x2260FAC5E5542a773Aa44fBCfeDf7C193bc2C599",
        decimals: 8,
        note: None,
    },
    CatalogToken {
        chain_id: 1,
        symbol: "LDO",
        address: "0x5A98FcBEA516Cf06857215779Fd812CA3beF1B32",
        decimals: 18,
        note: Some("Lido DAO governance token - not wstETH/stETH."),
    },
    CatalogToken {
        chain_id: 1,
        symbol: "AAVE",
        address: "0x7Fc66500c84A76Ad7e9c93437bFc5Ac33E2DDaE9",
        decimals: 18,
        note: None,
    },
    CatalogToken {
        chain_id: 1,
        symbol: "POL",
        address: "0x455e53CBB86018Ac2B8092FdCd39d8444aFFC3F6",
        decimals: 18,
        note: Some(
            "Polygon's migrated token on Ethereum (successor to MATIC), not the \
             WPOL wrapper on Polygon itself. Nearly all POL liquidity sits on \
             Polygon; the Ethereum pools are thin, so expect verification to \
             reject some pairs here on depth rather than on address.",
        ),
    },
    CatalogToken {
        chain_id: 1,
        symbol: "CRV",
        address: "0xD533a949740bb3306d119CC777fa900bA034cd52",
        decimals: 18,
        note: Some("Curve DAO's governance token - not a Curve LP token."),
    },
    CatalogToken {
        chain_id: 1,
        symbol: "PENDLE",
        address: "0x808507121B80c02388fAd14726482e061B8da827",
        decimals: 18,
        note: None,
    },
    CatalogToken {
        chain_id: 1,
        symbol: "ENS",
        address: "0xC18360217D8F7Ab5e7c516566761Ea12Ce7F9D72",
        decimals: 18,
        note: None,
    },
    CatalogToken {
        chain_id: 1,
        symbol: "CVX",
        address: "0x4e3FBD56CD56c3e72c1403e103b45Db9da5B9D2B",
        decimals: 18,
        note: None,
    },
    CatalogToken {
        chain_id: 1,
        symbol: "GNO",
        address: "0x6810e776880C02933D47DB1b9fc05908e5386b96",
        decimals: 18,
        note: Some(
            "Gnosis DAO token as deployed on Ethereum - a different contract than GNO on Gnosis Chain.",
        ),
    },
    CatalogToken {
        chain_id: 1,
        symbol: "LQTY",
        address: "0x6DEA81C8171D0bA574754EF6F8b412F2Ed88c54D",
        decimals: 18,
        note: Some("Liquity's secondary token, not LUSD its stablecoin."),
    },
    CatalogToken {
        chain_id: 1,
        symbol: "RSR",
        address: "0x320623b8E4fF03373931769A31Fc52A4E78B5d70",
        decimals: 18,
        note: None,
    },
    CatalogToken {
        chain_id: 1,
        symbol: "ALCX",
        address: "0xdBdb4d16EdA451D0503b854CF79D55697F90c8DF",
        decimals: 18,
        note: None,
    },
    CatalogToken {
        chain_id: 1,
        symbol: "SPELL",
        address: "0x090185f2135308BaD17527004364eBcC2D37e5F6",
        decimals: 18,
        note: None,
    },
    CatalogToken {
        chain_id: 1,
        symbol: "FRAX",
        address: "0x853d955aCEf822Db058eb8505911ED77F175b99e",
        decimals: 18,
        note: Some(
            "Frax's stablecoin. It trades near a dollar rather than at one - a visible discount has persisted, so do not treat the peg as given.",
        ),
    },
    CatalogToken {
        chain_id: 1,
        symbol: "crvUSD",
        address: "0xf939E0A03FB07F59A73314E73794Be0E57ac1b4E",
        decimals: 18,
        note: Some(
            "Curve's overcollateralized stablecoin. Its depth is in Curve pools, not Uniswap.",
        ),
    },
    CatalogToken {
        chain_id: 1,
        symbol: "GHO",
        address: "0x40D16FC0246aD3160Ccc09B8D0D3A2cD28aE6C2f",
        decimals: 18,
        note: Some(
            "Aave's stablecoin. Only Uniswap V3 quotes it here and no CEX lists it, so it \
             currently has no second venue to arbitrage against - browsable, not tradeable, \
             until one of those changes.",
        ),
    },
    CatalogToken {
        chain_id: 1,
        symbol: "USDe",
        address: "0x4c9EDD5852cd905f086C759E8383e09bff1E68B3",
        decimals: 18,
        note: Some(
            "Ethena's SYNTHETIC dollar - delta-hedged, not fiat-backed. Its peg rests on funding rates and exchange health.",
        ),
    },
    // ---- Arbitrum One ----
    CatalogToken {
        chain_id: 42161,
        symbol: "WETH",
        address: "0x82aF49447D8a07e3bd95BD0d56f35241523fBab1",
        decimals: 18,
        note: None,
    },
    CatalogToken {
        chain_id: 42161,
        symbol: "USDC",
        address: "0xaf88d065e77c8cC2239327C5EDb3A432268e5831",
        decimals: 6,
        note: Some("Native (Circle-issued) USDC. Deeper than bridged USDC.e."),
    },
    CatalogToken {
        chain_id: 42161,
        symbol: "USDC.e",
        address: "0xFF970A61A04b1cA14834A43f5dE4533eBDDB5CC8",
        decimals: 6,
        note: Some("Bridged USDC. Still where several Curve pools live."),
    },
    CatalogToken {
        chain_id: 42161,
        symbol: "USDT",
        address: "0xFd086bC7CD5C481DCC9C85ebE478A1C0b69FCbb9",
        decimals: 6,
        note: None,
    },
    CatalogToken {
        chain_id: 42161,
        symbol: "DAI",
        address: "0xDA10009cBd5D07dd0CeCc66161FC93D7c9000da1",
        decimals: 18,
        note: None,
    },
    CatalogToken {
        chain_id: 42161,
        symbol: "WBTC",
        address: "0x2f2a2543B76A4166549F7aaB2e75Bef0aefC5B0f",
        decimals: 8,
        note: None,
    },
    CatalogToken {
        chain_id: 42161,
        symbol: "ARB",
        address: "0x912CE59144191C1204E64559FE8253a0e49E6548",
        decimals: 18,
        note: Some("Arbitrum DAO governance token."),
    },
    CatalogToken {
        chain_id: 42161,
        symbol: "GMX",
        address: "0xfc5A1A6EB076a2C7aD06eD22C90d7E710E35ad0a",
        decimals: 18,
        note: Some("Its liquid pool is quoted in native USDC; there is no usable USDT pool."),
    },
    CatalogToken {
        chain_id: 42161,
        symbol: "MAGIC",
        address: "0x539bdE0d7Dbd336b79148AA742883198BBF60342",
        decimals: 18,
        note: None,
    },
    CatalogToken {
        chain_id: 42161,
        symbol: "PENDLE",
        address: "0x0c880f6761F1af8d9Aa9C466984b80DAb9a8c9e8",
        decimals: 18,
        note: Some(
            "The same asset as PENDLE on Ethereum, bridged - a separate contract at a separate address.",
        ),
    },
    CatalogToken {
        chain_id: 42161,
        symbol: "GNS",
        address: "0x18c11FD286C5EC11c3b683Caa813B77f5163A122",
        decimals: 18,
        note: None,
    },
    // ---- Base ----
    CatalogToken {
        chain_id: 8453,
        symbol: "WETH",
        address: "0x4200000000000000000000000000000000000006",
        decimals: 18,
        note: None,
    },
    CatalogToken {
        chain_id: 8453,
        symbol: "USDC",
        address: "0x833589fCD6eDb6E08f4c7C32D4f71b54bdA02913",
        decimals: 6,
        note: Some("Native USDC on Base."),
    },
    CatalogToken {
        chain_id: 8453,
        symbol: "DAI",
        address: "0x50c5725949A6F0c72E6C4a641F24049A917DB0Cb",
        decimals: 18,
        note: None,
    },
    CatalogToken {
        chain_id: 8453,
        symbol: "cbBTC",
        address: "0xcbB7C0000aB88B473b1f5aFd9ef808440eed33Bf",
        decimals: 8,
        note: None,
    },
    CatalogToken {
        chain_id: 8453,
        symbol: "USDT",
        address: "0xfde4C96c8593536E31F229EA8f37b2ADa2699bb2",
        decimals: 6,
        note: None,
    },
    CatalogToken {
        chain_id: 8453,
        symbol: "AERO",
        address: "0x940181a94A35A4569E4529A3CDfB74e38FD98631",
        decimals: 18,
        note: Some(
            "Aerodrome's token. Aerodrome itself is a Solidly fork this adapter cannot quote, but AERO trades in Base's Uniswap and PancakeSwap pools.",
        ),
    },
    CatalogToken {
        chain_id: 8453,
        symbol: "DEGEN",
        address: "0x4ed4E862860beD51a9570b96d89aF5E1B0Efefed",
        decimals: 18,
        note: None,
    },
    CatalogToken {
        chain_id: 8453,
        symbol: "BRETT",
        address: "0x532f27101965dd16442E59d40670FaF5eBB142E4",
        decimals: 18,
        note: None,
    },
    CatalogToken {
        chain_id: 8453,
        symbol: "TOSHI",
        address: "0xAC1Bd2486aAf3B5C0fc3Fd868558b082a531B2B4",
        decimals: 18,
        note: None,
    },
    // ---- Optimism ----
    CatalogToken {
        chain_id: 10,
        symbol: "WETH",
        address: "0x4200000000000000000000000000000000000006",
        decimals: 18,
        note: None,
    },
    CatalogToken {
        chain_id: 10,
        symbol: "USDC",
        address: "0x0b2C639c533813f4Aa9D7837CAf62653d097Ff85",
        decimals: 6,
        note: Some("Native USDC on Optimism."),
    },
    CatalogToken {
        chain_id: 10,
        symbol: "USDC.e",
        address: "0x7F5c764cBc14f9669B88837ca1490cCa17c31607",
        decimals: 6,
        note: Some("Bridged USDC. Optimism's Curve 3pool holds this, not native USDC."),
    },
    CatalogToken {
        chain_id: 10,
        symbol: "USDT",
        address: "0x94b008aA00579c1307B0EF2c499aD98a8ce58e58",
        decimals: 6,
        note: None,
    },
    CatalogToken {
        chain_id: 10,
        symbol: "DAI",
        address: "0xDA10009cBd5D07dd0CeCc66161FC93D7c9000da1",
        decimals: 18,
        note: None,
    },
    CatalogToken {
        chain_id: 10,
        symbol: "WBTC",
        address: "0x68f180fcCe6836688e9084f035309E29Bf0A2095",
        decimals: 8,
        note: None,
    },
    CatalogToken {
        chain_id: 10,
        symbol: "OP",
        address: "0x4200000000000000000000000000000000000042",
        decimals: 18,
        note: Some("Optimism governance token predeploy."),
    },
    CatalogToken {
        chain_id: 10,
        symbol: "VELO",
        address: "0x9560e827aF36c94D2Ac33a39bCE1Fe78631088Db",
        decimals: 18,
        note: Some(
            "Velodrome V2's token. Velodrome is a Solidly fork this adapter cannot quote; VELO's quotable pool is Optimism's Uniswap V3.",
        ),
    },
    CatalogToken {
        chain_id: 10,
        symbol: "WLD",
        address: "0xdC6fF44d5d932Cbd77B52E5612Ba0529DC6226F1",
        decimals: 18,
        note: Some("Worldcoin's Optimism-native deployment."),
    },
    // ---- BNB Chain ----
    CatalogToken {
        chain_id: 56,
        symbol: "WBNB",
        address: "0xbb4CdB9CBd36B01bD1cBaEBF2De08d9173bc095c",
        decimals: 18,
        note: None,
    },
    CatalogToken {
        chain_id: 56,
        symbol: "USDT",
        address: "0x55d398326f99059fF775485246999027B3197955",
        decimals: 18,
        note: Some("18 decimals on BNB Chain, not 6."),
    },
    CatalogToken {
        chain_id: 56,
        symbol: "USDC",
        address: "0x8AC76a51cc950d9822D68b83fE1Ad97B32Cd580d",
        decimals: 18,
        note: Some("18 decimals on BNB Chain, not 6."),
    },
    CatalogToken {
        chain_id: 56,
        symbol: "WETH",
        address: "0x2170Ed0880ac9A755fd29B2688956BD959F933F8",
        decimals: 18,
        note: Some("Binance-pegged ETH."),
    },
    CatalogToken {
        chain_id: 56,
        symbol: "CAKE",
        address: "0x0E09FaBB73Bd3Ade0a17ECC321fD13a19e81cE82",
        decimals: 18,
        note: None,
    },
    CatalogToken {
        chain_id: 56,
        symbol: "TWT",
        address: "0x4B0F1812e5Df2A09796481Ff14017e6005508003",
        decimals: 18,
        note: None,
    },
    CatalogToken {
        chain_id: 56,
        symbol: "XVS",
        address: "0xcF6BB5389c92Bdda8a3747Ddb454cB7a64626C63",
        decimals: 18,
        note: Some("Venus's governance token. Its depth is against WBNB rather than the stables."),
    },
    CatalogToken {
        chain_id: 56,
        symbol: "ALPACA",
        address: "0x8F0528cE5eF7B51152A59745bEfDD91D97091d2F",
        decimals: 18,
        note: None,
    },
    CatalogToken {
        chain_id: 56,
        symbol: "FDUSD",
        address: "0xc5f0f7b66764F6ec8C8Dff7BA683102295E16409",
        decimals: 18,
        note: Some("First Digital's stablecoin. 18 decimals on BNB Chain, not 6."),
    },
    // ---- Polygon PoS ----
    CatalogToken {
        chain_id: 137,
        symbol: "WPOL",
        address: "0x0d500B1d8E8eF31E21C99d1Db9A6444d3ADf1270",
        decimals: 18,
        note: Some("Formerly WMATIC; same contract."),
    },
    CatalogToken {
        chain_id: 137,
        symbol: "USDC",
        address: "0x3c499c542cEF5E3811e1192ce70d8cC03d5c3359",
        decimals: 6,
        note: Some("Native USDC on Polygon."),
    },
    CatalogToken {
        chain_id: 137,
        symbol: "USDC.e",
        address: "0x2791Bca1f2de4661ED88A30C99A7a9449Aa84174",
        decimals: 6,
        note: Some("Bridged USDC. Older pools still quote against this."),
    },
    CatalogToken {
        chain_id: 137,
        symbol: "USDT",
        address: "0xc2132D05D31c914a87C6611C10748AEb04B58e8F",
        decimals: 6,
        note: None,
    },
    CatalogToken {
        chain_id: 137,
        symbol: "DAI",
        address: "0x8f3Cf7ad23Cd3CaDbD9735AFf958023239c6A063",
        decimals: 18,
        note: None,
    },
    CatalogToken {
        chain_id: 137,
        symbol: "WETH",
        address: "0x7ceB23fD6bC0adD59E62ac25578270cFf1b9f619",
        decimals: 18,
        note: None,
    },
    CatalogToken {
        chain_id: 137,
        symbol: "QUICK",
        address: "0xB5C064F955D8e7F38fE0460C556a72987494eE17",
        decimals: 18,
        note: Some(
            "QuickSwap's *new* token. The original QUICK contract is a separate, 1000x-denominated asset that still trades.",
        ),
    },
    CatalogToken {
        chain_id: 137,
        symbol: "GHST",
        address: "0x385Eeac5cB85A38A9a07A70c73e0a3271CfB54A7",
        decimals: 18,
        note: None,
    },
    CatalogToken {
        chain_id: 137,
        symbol: "STG",
        address: "0x2F6F07CDcf3588944Bf4C42aC74ff24bF56e7590",
        decimals: 18,
        note: Some(
            "Stargate's token. Its Polygon depth sits against bridged USDC.e, not native USDC.",
        ),
    },
    CatalogToken {
        chain_id: 137,
        symbol: "AAVE",
        address: "0xD6DF932A45C0f255f85145f286eA0b292B21C90B",
        decimals: 18,
        note: Some("Bridged AAVE - a separate contract from AAVE on Ethereum."),
    },
    // ---- Avalanche C-Chain ----
    CatalogToken {
        chain_id: 43114,
        symbol: "WAVAX",
        address: "0xB31f66AA3C1e785363F0875A1B74E27b85FD66c7",
        decimals: 18,
        note: None,
    },
    CatalogToken {
        chain_id: 43114,
        symbol: "USDC",
        address: "0xB97EF9Ef8734C71904D8002F8b6Bc66Dd9c48a6E",
        decimals: 6,
        note: Some("Native (Circle-issued) USDC on Avalanche."),
    },
    CatalogToken {
        chain_id: 43114,
        symbol: "USDT",
        address: "0x9702230A8Ea53601f5cD2dc00fDBc13d4dF4A8c7",
        decimals: 6,
        note: None,
    },
    CatalogToken {
        chain_id: 43114,
        symbol: "WETH.e",
        address: "0x49D5c2BdFfac6CE2BFdB6640F4F80f226bc10bAB",
        decimals: 18,
        note: Some(
            "Bridged ether, not Ethereum's WETH. It crosses the Avalanche Bridge, which is a custody assumption of its own.",
        ),
    },
    CatalogToken {
        chain_id: 43114,
        symbol: "BTC.b",
        address: "0x152b9d0FdC40C096757F570A51E494bd4b943E50",
        decimals: 8,
        note: Some(
            "Bridged bitcoin via the Avalanche Bridge - a different custody model again from WBTC or cbBTC.",
        ),
    },
    CatalogToken {
        chain_id: 43114,
        symbol: "JOE",
        address: "0x6e84a6216eA6dACC71eE8E6b0a5B7322EEbC0fDd",
        decimals: 18,
        note: None,
    },
    CatalogToken {
        chain_id: 43114,
        symbol: "PNG",
        address: "0x60781C2586D68229fde47564546784ab3fACA982",
        decimals: 18,
        note: Some(
            "Pangolin's token. Only MEXC lists it, so a DEX/CEX pairing has one venue on the CEX side.",
        ),
    },
    CatalogToken {
        chain_id: 43114,
        symbol: "sAVAX",
        address: "0x2b2C81e08f1Af8835a78Bb2A90AE924ACE0eA4bE",
        decimals: 18,
        note: Some(
            "Benqi's liquid-staked AVAX. It trades at a premium to AVAX that grows with accrued rewards - NOT a 1:1 peg - and no CEX lists it.",
        ),
    },
];

pub fn token(chain_id: u64, symbol: &str) -> Option<&'static CatalogToken> {
    TOKENS
        .iter()
        .find(|entry| entry.chain_id == chain_id && entry.symbol.eq_ignore_ascii_case(symbol))
}

/// How a catalog venue prices, before it is lowered to a [`PoolKind`].
///
/// The distinction that matters here is *address-addressed* vs
/// *index-addressed*. Uniswap V2 and V3 take token addresses, so a pair is
/// unambiguous. Curve's `get_dy` takes **coin indices**, which are a property
/// of the pool, not of the tokens - which is exactly why the Curve variant
/// carries `coins` in the pool's on-chain order rather than letting the caller
/// guess. Get that order wrong and the pool quotes a real number for the wrong
/// pair, which is the one failure in this module that is not self-announcing.
#[derive(Debug, Clone, Serialize)]
#[serde(tag = "kind")]
pub enum CatalogPoolKind {
    UniV2Router {
        router: &'static str,
    },
    UniswapV3 {
        quoter: &'static str,
        /// Selectable fee tiers, in hundredths of a bp (100 = 0.01%).
        /// Ordered cheapest-first; the cheapest tier that actually has
        /// liquidity for a pair is normally the right one, which is what the
        /// verification step resolves.
        fee_tiers: &'static [u32],
    },
    CurveStableSwap {
        pool: &'static str,
        /// Coin symbols in the pool's on-chain `coins(i)` order.
        coins: &'static [&'static str],
    },
}

/// A concrete DEX deployment: one protocol, on one chain.
#[derive(Debug, Clone, Serialize)]
pub struct CatalogVenue {
    /// Stable slug used as the venue id prefix (`univ3`, `sushi`).
    pub key: &'static str,
    pub name: &'static str,
    pub chain_id: u64,
    pub pool: CatalogPoolKind,
    /// Typical gas used by one swap on this venue. Multiplied by the live gas
    /// price to produce the per-swap cost charged against the edge.
    pub gas_limit: u64,
}

pub const VENUES: &[CatalogVenue] = &[
    // ---------------- Uniswap V3 ----------------
    // The QuoterV2 address is the same on most chains it was deployed to from
    // the canonical factory; Base is the notable exception.
    CatalogVenue {
        key: "univ3",
        name: "Uniswap V3",
        chain_id: 1,
        pool: CatalogPoolKind::UniswapV3 {
            quoter: "0x61fFE014bA17989E743c5F6cB21bF9697530B21e",
            fee_tiers: &[100, 500, 3000, 10000],
        },
        gas_limit: 180_000,
    },
    CatalogVenue {
        key: "univ3",
        name: "Uniswap V3",
        chain_id: 42161,
        pool: CatalogPoolKind::UniswapV3 {
            quoter: "0x61fFE014bA17989E743c5F6cB21bF9697530B21e",
            fee_tiers: &[100, 500, 3000, 10000],
        },
        gas_limit: 180_000,
    },
    CatalogVenue {
        key: "univ3",
        name: "Uniswap V3",
        chain_id: 10,
        pool: CatalogPoolKind::UniswapV3 {
            quoter: "0x61fFE014bA17989E743c5F6cB21bF9697530B21e",
            fee_tiers: &[100, 500, 3000, 10000],
        },
        gas_limit: 180_000,
    },
    CatalogVenue {
        key: "univ3",
        name: "Uniswap V3",
        chain_id: 137,
        pool: CatalogPoolKind::UniswapV3 {
            quoter: "0x61fFE014bA17989E743c5F6cB21bF9697530B21e",
            fee_tiers: &[100, 500, 3000, 10000],
        },
        gas_limit: 180_000,
    },
    CatalogVenue {
        key: "univ3",
        name: "Uniswap V3",
        chain_id: 8453,
        pool: CatalogPoolKind::UniswapV3 {
            quoter: "0x3d4e44Eb1374240CE5F1B871ab261CD16335B76a",
            fee_tiers: &[100, 500, 3000, 10000],
        },
        gas_limit: 180_000,
    },
    CatalogVenue {
        key: "univ3",
        name: "Uniswap V3",
        chain_id: 56,
        pool: CatalogPoolKind::UniswapV3 {
            quoter: "0x78D78E420Da98ad378D7799bE8f4AF69033EB077",
            fee_tiers: &[100, 500, 2500, 10000],
        },
        gas_limit: 180_000,
    },
    // ---------------- SushiSwap V2 ----------------
    CatalogVenue {
        key: "sushi",
        name: "SushiSwap V2",
        chain_id: 1,
        pool: CatalogPoolKind::UniV2Router {
            router: "0xd9e1cE17f2641f24aE83637ab66a2cca9C378B9F",
        },
        gas_limit: 150_000,
    },
    // ---------------- PancakeSwap V2 ----------------
    CatalogVenue {
        key: "pancake",
        name: "PancakeSwap V2",
        chain_id: 56,
        pool: CatalogPoolKind::UniV2Router {
            router: "0x10ED43C718714eb63d5aA57B78B54704E256024E",
        },
        gas_limit: 150_000,
    },
    CatalogVenue {
        key: "pancake",
        name: "PancakeSwap V2",
        chain_id: 1,
        pool: CatalogPoolKind::UniV2Router {
            router: "0xEfF92A263d31888d860bD50809A8D171709b7b1c",
        },
        gas_limit: 150_000,
    },
    // Avalanche got its own QuoterV2 deployment, like Base did.
    CatalogVenue {
        key: "univ3",
        name: "Uniswap V3",
        chain_id: 43114,
        pool: CatalogPoolKind::UniswapV3 {
            quoter: "0xbe0F5544EC67e9B3b2D979aaA43f18Fd87E6257F",
            fee_tiers: &[100, 500, 3000, 10000],
        },
        gas_limit: 180000,
    },
    // ---------------- Uniswap V2 ----------------
    // Uniswap's original router, still deployed on five of these chains. It is
    // the deepest V2-style venue on Ethereum and a near-empty one on Optimism -
    // which is exactly the per-pair question live verification answers.
    CatalogVenue {
        key: "univ2",
        name: "Uniswap V2",
        chain_id: 1,
        pool: CatalogPoolKind::UniV2Router {
            router: "0x7a250d5630B4cF539739dF2C5dAcb4c659F2488D",
        },
        gas_limit: 150000,
    },
    CatalogVenue {
        key: "univ2",
        name: "Uniswap V2",
        chain_id: 8453,
        pool: CatalogPoolKind::UniV2Router {
            router: "0x4752ba5DBc23f44D87826276BF6Fd6b1C372aD24",
        },
        gas_limit: 150000,
    },
    CatalogVenue {
        key: "univ2",
        name: "Uniswap V2",
        chain_id: 10,
        pool: CatalogPoolKind::UniV2Router {
            router: "0x4A7b5Da61326A6379179b40d00F57E5bbDC962c2",
        },
        gas_limit: 150000,
    },
    CatalogVenue {
        key: "univ2",
        name: "Uniswap V2",
        chain_id: 137,
        pool: CatalogPoolKind::UniV2Router {
            router: "0xedf6066a2b290C185783862C7F4776A2C8077AD1",
        },
        gas_limit: 150000,
    },
    // ---------------- SushiSwap V2, beyond Ethereum ----------------
    // Sushi deployed the same router bytecode at the same address on most
    // chains; Base and Optimism are the exceptions.
    CatalogVenue {
        key: "sushi",
        name: "SushiSwap V2",
        chain_id: 42161,
        pool: CatalogPoolKind::UniV2Router {
            router: "0x1b02dA8Cb0d097eB8D57A175b88c7D8b47997506",
        },
        gas_limit: 150000,
    },
    CatalogVenue {
        key: "sushi",
        name: "SushiSwap V2",
        chain_id: 137,
        pool: CatalogPoolKind::UniV2Router {
            router: "0x1b02dA8Cb0d097eB8D57A175b88c7D8b47997506",
        },
        gas_limit: 150000,
    },
    // ---------------- PancakeSwap V3 ----------------
    // Same QuoterV2 call shape as Uniswap V3, and the same address on every
    // chain, but a different fee ladder: 0.25% where Uniswap has 0.30%.
    CatalogVenue {
        key: "pancakev3",
        name: "PancakeSwap V3",
        chain_id: 56,
        pool: CatalogPoolKind::UniswapV3 {
            quoter: "0xB048Bbc1Ee6b733FFfCFb9e9CeF7375518e25997",
            fee_tiers: &[100, 500, 2500, 10000],
        },
        gas_limit: 180000,
    },
    CatalogVenue {
        key: "pancakev3",
        name: "PancakeSwap V3",
        chain_id: 1,
        pool: CatalogPoolKind::UniswapV3 {
            quoter: "0xB048Bbc1Ee6b733FFfCFb9e9CeF7375518e25997",
            fee_tiers: &[100, 500, 2500, 10000],
        },
        gas_limit: 180000,
    },
    CatalogVenue {
        key: "pancakev3",
        name: "PancakeSwap V3",
        chain_id: 42161,
        pool: CatalogPoolKind::UniswapV3 {
            quoter: "0xB048Bbc1Ee6b733FFfCFb9e9CeF7375518e25997",
            fee_tiers: &[100, 500, 2500, 10000],
        },
        gas_limit: 180000,
    },
    CatalogVenue {
        key: "pancakev3",
        name: "PancakeSwap V3",
        chain_id: 8453,
        pool: CatalogPoolKind::UniswapV3 {
            quoter: "0xB048Bbc1Ee6b733FFfCFb9e9CeF7375518e25997",
            fee_tiers: &[100, 500, 2500, 10000],
        },
        gas_limit: 180000,
    },
    // ---------------- Chain-native V2 forks ----------------
    // The long tail. Each is the venue where its own chain's community tokens
    // actually trade, which is the point: a token with one deep pool has no
    // DEX/DEX arb, and these are what give the smaller assets a second quote.
    CatalogVenue {
        key: "quickswap",
        name: "QuickSwap V2",
        chain_id: 137,
        pool: CatalogPoolKind::UniV2Router {
            router: "0xa5E0829CaCEd8fFDD4De3c43696c57F7D7A678ff",
        },
        gas_limit: 150000,
    },
    CatalogVenue {
        key: "biswap",
        name: "Biswap",
        chain_id: 56,
        pool: CatalogPoolKind::UniV2Router {
            router: "0x3a6d8cA21D1CF76F653A67577FA0D27453350dD8",
        },
        gas_limit: 150000,
    },
    CatalogVenue {
        key: "apeswap",
        name: "ApeSwap",
        chain_id: 56,
        pool: CatalogPoolKind::UniV2Router {
            router: "0xcF0feBd3f17CEf5b47b0cD257aCf6025c5BFf3b7",
        },
        gas_limit: 150000,
    },
    CatalogVenue {
        key: "mdex",
        name: "MDEX",
        chain_id: 56,
        pool: CatalogPoolKind::UniV2Router {
            router: "0x7DAe51BD3E3376B8c7c4900E9107f12Be3AF1bA8",
        },
        gas_limit: 150000,
    },
    // Trader Joe's V1 router. Its newer Liquidity Book venue is bin-based and does not answer getAmountsOut, so only V1 is quotable here.
    CatalogVenue {
        key: "traderjoe",
        name: "Trader Joe V1",
        chain_id: 43114,
        pool: CatalogPoolKind::UniV2Router {
            router: "0x60aE616a2155Ee3d9A68541Ba4544862310933d4",
        },
        gas_limit: 150000,
    },
    CatalogVenue {
        key: "pangolin",
        name: "Pangolin",
        chain_id: 43114,
        pool: CatalogPoolKind::UniV2Router {
            router: "0xE54Ca86531e17Ef3616d22Ca28b0D458b6C89106",
        },
        gas_limit: 150000,
    },
    // ---------------- Curve StableSwap ----------------
    // `coins` is the pool's on-chain coin order. It is *declared* here and
    // *verified* on-chain by `dex_verify`, which reads `coins(i)` and refuses
    // the venue on a mismatch - see this module's header.
    CatalogVenue {
        key: "curve3pool",
        name: "Curve 3pool (DAI/USDC/USDT)",
        chain_id: 1,
        pool: CatalogPoolKind::CurveStableSwap {
            pool: "0xbEbc44782C7dB0a1A60Cb6fe97d0b483032FF1C7",
            coins: &["DAI", "USDC", "USDT"],
        },
        gas_limit: 250_000,
    },
    CatalogVenue {
        key: "curve2pool",
        name: "Curve 2pool (USDC.e/USDT)",
        chain_id: 42161,
        pool: CatalogPoolKind::CurveStableSwap {
            pool: "0x7f90122BF0700F9E7e1F688fe926940E8839F353",
            coins: &["USDC.e", "USDT"],
        },
        gas_limit: 250_000,
    },
    CatalogVenue {
        key: "curve3pool",
        name: "Curve 3pool (DAI/USDC/USDT)",
        chain_id: 10,
        pool: CatalogPoolKind::CurveStableSwap {
            // Verified on-chain: coin 1 is bridged USDC.e, not native USDC.
            pool: "0x1337BedC9D22ecbe766dF105c9623922A27963EC",
            coins: &["DAI", "USDC.e", "USDT"],
        },
        gas_limit: 250_000,
    },
    CatalogVenue {
        key: "curvefraxbp",
        name: "Curve FraxBP (FRAX/USDC)",
        chain_id: 1,
        pool: CatalogPoolKind::CurveStableSwap {
            pool: "0xDcEF968d416a41Cdac0ED8702fAC8128A64241A2",
            coins: &["FRAX", "USDC"],
        },
        gas_limit: 250000,
    },
    CatalogVenue {
        key: "curvecrvusdusdc",
        name: "Curve crvUSD/USDC",
        chain_id: 1,
        pool: CatalogPoolKind::CurveStableSwap {
            pool: "0x4DEcE678ceceb27446b35C672dC7d61F30bAD69E",
            coins: &["USDC", "crvUSD"],
        },
        gas_limit: 250000,
    },
    CatalogVenue {
        key: "curvecrvusdusdt",
        name: "Curve crvUSD/USDT",
        chain_id: 1,
        pool: CatalogPoolKind::CurveStableSwap {
            pool: "0x390f3595bCa2Df7d23783dFd126427CCeb997BF4",
            coins: &["USDT", "crvUSD"],
        },
        gas_limit: 250000,
    },
];

/// Every venue deployed on `chain_id`.
pub fn venues_for_chain(chain_id: u64) -> impl Iterator<Item = &'static CatalogVenue> {
    VENUES
        .iter()
        .filter(move |venue| venue.chain_id == chain_id)
}

pub fn venue(chain_id: u64, key: &str) -> Option<&'static CatalogVenue> {
    VENUES
        .iter()
        .find(|entry| entry.chain_id == chain_id && entry.key == key)
}

/// A user's venue selection, as the frontend sends it.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DexVenueSelection {
    pub chain_id: u64,
    /// Catalog venue key (`univ3`, `curve2pool`, ...).
    pub venue_key: String,
    /// Canonical pair, e.g. `WETH/USDC`. Both sides must be catalog tokens on
    /// this chain.
    pub symbol: String,
    /// Uniswap-V3 fee tier. Ignored by the other pool kinds; defaults to the
    /// venue's cheapest tier when absent.
    #[serde(default)]
    pub fee_tier: Option<u32>,
    /// Nominal trade size in **base** units. Sets the centre of the AMM depth
    /// ladder, so it should be near the size actually traded - the ladder is
    /// exact at its sample points.
    #[serde(default)]
    pub quote_amount: Option<Decimal>,
    /// Per-swap gas cost (USD). Normally left unset so live gas pricing fills
    /// it in; an explicit value pins it (useful for reproducing a backtest).
    #[serde(default)]
    pub gas_cost_usd: Option<Decimal>,
    /// RPC endpoint. Absent means "use the bot's public endpoint for this
    /// chain", which is what makes preset setup keyless.
    #[serde(default)]
    pub rpc_url: Option<String>,
}

/// Tickers that trade at (or very near) one dollar. A pair of these belongs on
/// Uniswap's narrowest fee tier; anything else does not.
const STABLE_TICKERS: &[&str] = &[
    "USDC", "USDC.E", "USDT", "DAI", "BUSD", "TUSD", "USDE", "FDUSD", "FRAX", "CRVUSD", "GHO",
    "PYUSD", "LUSD",
];

fn is_stable_ticker(ticker: &str) -> bool {
    STABLE_TICKERS.contains(&ticker.to_ascii_uppercase().as_str())
}

/// The Uniswap V3 fee tier to default a pair to.
///
/// Picking the *cheapest available* tier is wrong, and wrong in a way that
/// looks like a broken address rather than a bad default: the 0.01% tier exists
/// almost exclusively for stablecoin pairs, so defaulting WETH/USDC to it lands
/// on a pool with essentially no liquidity. It still quotes - AMM math is happy
/// to price a nearly empty pool - so the venue comes up "working" with a
/// six-figure-bps spread and a price hundreds of dollars off the market.
///
/// So the default follows the pair: stable/stable takes the narrow tier, and
/// everything else starts at 0.05%, which is where major volatile pairs
/// concentrate. The operator can still choose any tier the venue offers, and
/// verification checks whichever one they land on.
pub fn default_fee_tier(symbol: &str, fee_tiers: &[u32]) -> Option<u32> {
    let stable_pair = split_symbol(symbol)
        .map(|(base, quote)| is_stable_ticker(base) && is_stable_ticker(quote))
        .unwrap_or(false);

    if stable_pair {
        // Narrowest available.
        fee_tiers.iter().copied().min()
    } else {
        // Cheapest tier at or above 0.05%, else whatever is widest.
        fee_tiers
            .iter()
            .copied()
            .filter(|tier| *tier >= 500)
            .min()
            .or_else(|| fee_tiers.iter().copied().max())
    }
}

/// Split `BASE/QUOTE` into its two tickers.
pub fn split_symbol(symbol: &str) -> Option<(&str, &str)> {
    let mut parts = symbol.split('/');
    let base = parts.next()?.trim();
    let quote = parts.next()?.trim();
    if base.is_empty() || quote.is_empty() || parts.next().is_some() {
        return None;
    }
    Some((base, quote))
}

/// Lower a catalog selection into the [`OnChainConfig`] the adapter consumes.
///
/// Deliberately produces a **read-only, keyless** config: no
/// `wallet_private_key`, no beneficiary. Such a venue prices via RPC and cannot
/// sign anything, which is precisely what a paper venue should be - there is no
/// path from "I clicked three dropdowns" to "I signed a swap". Going live is a
/// separate, explicit act that attaches a wallet.
pub fn build_onchain_config(selection: &DexVenueSelection) -> Result<OnChainConfig, String> {
    let chain = chain(selection.chain_id)
        .ok_or_else(|| format!("unsupported chain id {}", selection.chain_id))?;
    let venue = venue(selection.chain_id, &selection.venue_key).ok_or_else(|| {
        format!(
            "no catalog venue '{}' on {}",
            selection.venue_key, chain.name
        )
    })?;
    let (base, quote) = split_symbol(&selection.symbol)
        .ok_or_else(|| format!("expected a BASE/QUOTE pair, got '{}'", selection.symbol))?;

    // Curve is index-addressed, so its token list must be the *pool's* coin
    // order - not the pair's. The other kinds are address-addressed and only
    // need the two traded tokens.
    let token_symbols: Vec<&str> = match &venue.pool {
        CatalogPoolKind::CurveStableSwap { coins, .. } => coins.to_vec(),
        _ => vec![base, quote],
    };

    let mut tokens = Vec::with_capacity(token_symbols.len());
    for symbol in &token_symbols {
        let found = token(selection.chain_id, symbol).ok_or_else(|| {
            format!(
                "token '{symbol}' is not in the catalog for {} - add it before using this venue",
                chain.name
            )
        })?;
        tokens.push(OnChainToken {
            symbol: found.symbol.to_string(),
            address: found.address.to_string(),
            decimals: found.decimals,
        });
    }
    // For Curve the pair still has to be *in* the pool, which the loop above
    // does not check (it walked the pool's coins, not the pair's).
    for side in [base, quote] {
        if !token_symbols.iter().any(|s| s.eq_ignore_ascii_case(side)) {
            return Err(format!(
                "{} does not hold {side}; it trades {}",
                venue.name,
                token_symbols.join("/")
            ));
        }
    }

    let pool_kind = match &venue.pool {
        // The adapter's V2 variant is parameterless: the router travels on
        // `OnChainConfig::router_address`, set below.
        CatalogPoolKind::UniV2Router { .. } => PoolKind::UniV2Router,
        CatalogPoolKind::UniswapV3 { quoter, fee_tiers } => {
            let fee = selection
                .fee_tier
                .or_else(|| default_fee_tier(&selection.symbol, fee_tiers))
                .ok_or_else(|| format!("{} declares no fee tiers", venue.name))?;
            if !fee_tiers.contains(&fee) {
                return Err(format!(
                    "{} has no {fee} fee tier (available: {})",
                    venue.name,
                    fee_tiers
                        .iter()
                        .map(|tier| tier.to_string())
                        .collect::<Vec<_>>()
                        .join(", ")
                ));
            }
            PoolKind::UniswapV3 {
                quoter_address: quoter.to_string(),
                fee,
            }
        }
        CatalogPoolKind::CurveStableSwap { pool, .. } => PoolKind::CurveStableSwap {
            pool_address: pool.to_string(),
        },
    };

    // `router_address` doubles as "the contract this venue talks to". V2 uses
    // it as the actual router; the other kinds carry their address in the
    // PoolKind and only need this non-empty for construction.
    let router_address = match &venue.pool {
        CatalogPoolKind::UniV2Router { router } => router.to_string(),
        CatalogPoolKind::UniswapV3 { quoter, .. } => quoter.to_string(),
        CatalogPoolKind::CurveStableSwap { pool, .. } => pool.to_string(),
    };

    let rpc_url = selection
        .rpc_url
        .clone()
        .filter(|url| !url.trim().is_empty())
        .unwrap_or_else(|| default_rpc_url(selection.chain_id).to_string());

    Ok(OnChainConfig {
        chain_id: selection.chain_id,
        rpc_url: rpc_url.clone(),
        // Keyless by construction - see this function's docs.
        wallet_private_key: None,
        router_address,
        beneficiary: String::new(),
        supported_pairs: vec![format!("{base}/{quote}")],
        quote_amount: selection.quote_amount.unwrap_or(dec!(1)),
        slippage_bps: 50,
        gas_limit: venue.gas_limit,
        tokens,
        mev_protection: MevProtection::PrivateTxRpc {
            rpc_url,
            send_transaction_method: "eth_sendRawTransaction".to_string(),
        },
        pool_kind,
        gas_cost_usd: selection
            .gas_cost_usd
            .unwrap_or(chain.fallback_gas_cost_usd),
    })
}

/// First public endpoint the bot knows for `chain_id`. The adapter re-races
/// these at construction anyway (see `endpoints::resolve_rpc_url`), so this is
/// only the seed value.
pub fn default_rpc_url(chain_id: u64) -> &'static str {
    match chain_id {
        1 => "https://ethereum-rpc.publicnode.com",
        10 => "https://optimism-rpc.publicnode.com",
        56 => "https://bsc-rpc.publicnode.com",
        137 => "https://polygon-bor-rpc.publicnode.com",
        8453 => "https://base-rpc.publicnode.com",
        42161 => "https://arb1.arbitrum.io/rpc",
        43114 => "https://avalanche-c-chain-rpc.publicnode.com",
        _ => "",
    }
}

/// Resolve a *canonical* ticker (as the bot's symbols and every CEX name it)
/// to the catalog token that represents it on `chain_id`.
///
/// This exists because the two sides of a DEX↔CEX pair do not spell the same
/// asset the same way. Binance quotes `ETH/USDC`; a pool cannot hold ether at
/// all, only its ERC-20 wrapper, so the same market on Uniswap is
/// `WETH/USDC`. Left unmapped, an on-chain venue configured for `ETH/USDC`
/// looks up "ETH" in its token map, misses, and never quotes - the silent
/// failure this whole module exists to prevent.
///
/// Returns the catalog token plus whether the match was exact. A non-exact
/// match is still a real market, but the caller should show it: `BTC` on Base
/// resolves to `cbBTC`, which tracks bitcoin through a different custodian
/// than `WBTC` does, and an operator deserves to see which one they are about
/// to trade rather than discover it from a fill.
pub fn resolve_token(chain_id: u64, ticker: &str) -> Option<(&'static CatalogToken, bool)> {
    if let Some(found) = token(chain_id, ticker) {
        return Some((found, true));
    }
    for candidate in wrapped_forms(ticker) {
        if let Some(found) = token(chain_id, candidate) {
            return Some((found, false));
        }
    }
    None
}

/// Chain names (other than `chain_id`) where the catalog *can* resolve
/// `ticker`, best-known first.
///
/// This exists to turn a dead end into a next step. "OP has no token in the
/// catalog on this chain" is true on Ethereum and leaves the operator to guess
/// whether the asset is missing from the catalog entirely or simply lives
/// somewhere else - and OP lives on Optimism, one dropdown away. Naming the
/// chains that would work costs one pass over a static table and turns the
/// message into an instruction.
pub fn other_chains_with_token(chain_id: u64, ticker: &str) -> Vec<&'static str> {
    let mut names = Vec::new();
    for chain in CHAINS {
        if chain.chain_id == chain_id {
            continue;
        }
        if resolve_token(chain.chain_id, ticker).is_some() {
            names.push(chain.name);
        }
    }
    names
}

/// On-chain spellings of a native/unwrapped asset, best match first. Only
/// covers assets that genuinely cannot exist as an ERC-20 in their native form
/// - this is a wrapping table, not a similarity table, so it must never be
/// extended with assets that merely trade near each other (USDC and USDC.e are
/// separate tokens with separate liquidity, and quietly swapping one for the
/// other would hand the operator a venue that quotes a market they did not
/// pick).
fn wrapped_forms(ticker: &str) -> &'static [&'static str] {
    match ticker.trim().to_ascii_uppercase().as_str() {
        // Ordered best-match-first: a chain's own canonical wrapper before any
        // bridged representation of the same asset, since the bridge is an
        // extra custody assumption the operator should be told about rather
        // than handed silently.
        "ETH" => &["WETH", "WETH.e"],
        "BTC" => &["WBTC", "cbBTC", "BTC.b"],
        "BNB" => &["WBNB"],
        // Polygon's gas token was renamed MATIC -> POL; the ERC-20 wrapper is
        // deployed under both names on different chains.
        "MATIC" | "POL" => &["WPOL", "WMATIC"],
        "AVAX" => &["WAVAX"],
        _ => &[],
    }
}

/// The tokens a venue can actually trade, as catalog tickers.
///
/// Curve is index-addressed, so it trades exactly its own coins and nothing
/// else. The address-addressed kinds (V2 router, V3 quoter) can quote any pair
/// the chain has tokens for - whether that specific pool exists is what live
/// verification answers.
pub fn venue_tradable_tickers(venue: &CatalogVenue) -> Option<&'static [&'static str]> {
    match &venue.pool {
        CatalogPoolKind::CurveStableSwap { coins, .. } => Some(coins),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn venue_keys_are_unique_per_chain() {
        // `venue()` finds by (chain, key) and returns the *first* match, so a
        // duplicated key does not error - it silently shadows the second entry,
        // and the shadowed venue can never be selected from the UI.
        let mut seen = std::collections::HashSet::new();
        for venue in VENUES {
            assert!(
                seen.insert((venue.chain_id, venue.key)),
                "venue key '{}' appears twice on chain {}",
                venue.key,
                venue.chain_id
            );
        }
    }

    #[test]
    fn token_symbols_and_addresses_are_unique_per_chain() {
        // Two tickers sharing an address, or one ticker listed twice, is a
        // copy-paste slip whose failure mode is a venue quoting a market the
        // operator did not pick.
        let mut symbols = std::collections::HashSet::new();
        let mut addresses = std::collections::HashSet::new();
        for token in TOKENS {
            assert!(
                symbols.insert((token.chain_id, token.symbol.to_ascii_uppercase())),
                "{} is listed twice on chain {}",
                token.symbol,
                token.chain_id
            );
            assert!(
                addresses.insert((token.chain_id, token.address.to_ascii_lowercase())),
                "{} on chain {} reuses another token's address",
                token.symbol,
                token.chain_id
            );
        }
    }

    #[test]
    fn every_venue_sits_on_a_known_chain() {
        for venue in VENUES {
            assert!(
                chain(venue.chain_id).is_some(),
                "venue {} references unknown chain {}",
                venue.name,
                venue.chain_id
            );
        }
    }

    #[test]
    fn every_curve_coin_resolves_to_a_catalog_token() {
        // A Curve pool whose declared coin order names a token the catalog
        // cannot resolve would build a config with the wrong number of tokens,
        // silently shifting every coin index past the gap.
        for venue in VENUES {
            if let CatalogPoolKind::CurveStableSwap { coins, .. } = &venue.pool {
                for coin in *coins {
                    assert!(
                        token(venue.chain_id, coin).is_some(),
                        "{} lists coin {coin} with no catalog token on chain {}",
                        venue.name,
                        venue.chain_id
                    );
                }
            }
        }
    }

    #[test]
    fn every_chain_has_at_least_one_venue() {
        for chain in CHAINS {
            assert!(
                venues_for_chain(chain.chain_id).next().is_some(),
                "{} has no DEX venues - it would render as an empty dropdown",
                chain.name
            );
        }
    }

    #[test]
    fn token_addresses_are_well_formed() {
        for token in TOKENS {
            assert!(
                token.address.len() == 42 && token.address.starts_with("0x"),
                "{} on chain {} has a malformed address",
                token.symbol,
                token.chain_id
            );
            assert!(
                token.address[2..].chars().all(|c| c.is_ascii_hexdigit()),
                "{} on chain {} has a non-hex address",
                token.symbol,
                token.chain_id
            );
        }
    }

    #[test]
    fn builds_a_keyless_config_for_a_v3_pair() {
        let config = build_onchain_config(&DexVenueSelection {
            chain_id: 42161,
            venue_key: "univ3".to_string(),
            symbol: "WETH/USDC".to_string(),
            fee_tier: Some(500),
            quote_amount: Some(dec!(1)),
            gas_cost_usd: None,
            rpc_url: None,
        })
        .expect("catalog should build a WETH/USDC venue on Arbitrum");

        // Keyless is the property that makes preset setup safe to expose.
        assert!(config.wallet_private_key.is_none());
        assert!(config.beneficiary.is_empty());
        assert_eq!(config.supported_pairs, vec!["WETH/USDC".to_string()]);
        assert_eq!(config.tokens.len(), 2);
        assert!(matches!(
            config.pool_kind,
            PoolKind::UniswapV3 { fee: 500, .. }
        ));
        // Gas must never default to zero - a free swap is the lie that makes
        // on-chain paper trading read as profitable.
        assert!(config.gas_cost_usd > Decimal::ZERO);
    }

    #[test]
    fn curve_config_carries_the_pools_full_coin_order() {
        let config = build_onchain_config(&DexVenueSelection {
            chain_id: 1,
            venue_key: "curve3pool".to_string(),
            symbol: "USDC/USDT".to_string(),
            fee_tier: None,
            quote_amount: Some(dec!(1000)),
            gas_cost_usd: None,
            rpc_url: None,
        })
        .expect("3pool should build a USDC/USDT venue");

        // The adapter derives coin indices from token *position*, so the list
        // has to be the pool's coins, not the pair's - DAI included.
        let symbols: Vec<_> = config.tokens.iter().map(|t| t.symbol.as_str()).collect();
        assert_eq!(symbols, vec!["DAI", "USDC", "USDT"]);
    }

    #[test]
    fn rejects_a_pair_the_pool_does_not_hold() {
        let error = build_onchain_config(&DexVenueSelection {
            chain_id: 42161,
            venue_key: "curve2pool".to_string(),
            symbol: "WETH/USDC".to_string(),
            fee_tier: None,
            quote_amount: None,
            gas_cost_usd: None,
            rpc_url: None,
        })
        .expect_err("2pool holds no WETH");
        assert!(error.contains("does not hold"), "unhelpful error: {error}");
    }

    #[test]
    fn rejects_an_unavailable_v3_fee_tier() {
        let error = build_onchain_config(&DexVenueSelection {
            chain_id: 42161,
            venue_key: "univ3".to_string(),
            symbol: "WETH/USDC".to_string(),
            fee_tier: Some(1234),
            quote_amount: None,
            gas_cost_usd: None,
            rpc_url: None,
        })
        .expect_err("1234 is not a Uniswap fee tier");
        assert!(error.contains("fee tier"), "unhelpful error: {error}");
    }

    #[test]
    fn volatile_pairs_do_not_default_to_the_stablecoin_fee_tier() {
        let tiers = [100u32, 500, 3000, 10000];
        // The regression: defaulting to the cheapest tier put WETH/USDC on the
        // 0.01% pool, which is a stables tier and effectively empty for this
        // pair. It quoted happily - at a price hundreds of dollars off market.
        assert_eq!(default_fee_tier("WETH/USDC", &tiers), Some(500));
        assert_eq!(default_fee_tier("WBTC/WETH", &tiers), Some(500));
        // Stable/stable is exactly what the narrow tier is for.
        assert_eq!(default_fee_tier("USDC/USDT", &tiers), Some(100));
        assert_eq!(default_fee_tier("DAI/USDC", &tiers), Some(100));
        // Bridged variants are still stablecoins.
        assert_eq!(default_fee_tier("USDC.e/USDT", &tiers), Some(100));
    }

    #[test]
    fn fee_tier_default_copes_with_venues_missing_the_usual_tiers() {
        // PancakeSwap's V3 ladder uses 2500 rather than 3000.
        assert_eq!(
            default_fee_tier("WBNB/USDT", &[100, 500, 2500, 10000]),
            Some(500)
        );
        // A venue offering only a narrow tier still has to return something.
        assert_eq!(default_fee_tier("WETH/USDC", &[100]), Some(100));
        assert_eq!(default_fee_tier("WETH/USDC", &[]), None);
    }

    #[test]
    fn the_catalog_serializes_to_the_shape_the_frontend_reads() {
        // The picker's dropdowns are typed against these exact field names in
        // the other repo. A rename here is invisible to `cargo test` and shows
        // up as an empty dropdown there, so pin the wire shape.
        let chain = serde_json::to_value(&CHAINS[0]).unwrap();
        for key in [
            "chain_id",
            "name",
            "native_symbol",
            "block_latency_ms",
            "fallback_gas_cost_usd",
        ] {
            assert!(chain.get(key).is_some(), "chain is missing `{key}`");
        }

        let token = serde_json::to_value(&TOKENS[0]).unwrap();
        for key in ["chain_id", "symbol", "address", "decimals", "note"] {
            assert!(token.get(key).is_some(), "token is missing `{key}`");
        }

        let venue = serde_json::to_value(&VENUES[0]).unwrap();
        for key in ["key", "name", "chain_id", "pool", "gas_limit"] {
            assert!(venue.get(key).is_some(), "venue is missing `{key}`");
        }

        // The pool variants are a discriminated union on the client, keyed by
        // `kind`, and each arm's payload is read by name.
        let mut seen = std::collections::HashSet::new();
        for venue in VENUES {
            let value = serde_json::to_value(&venue.pool).unwrap();
            let kind = value.get("kind").and_then(|k| k.as_str()).unwrap();
            seen.insert(kind.to_string());
            match kind {
                "UniV2Router" => assert!(value.get("router").is_some()),
                "UniswapV3" => {
                    assert!(value.get("quoter").is_some());
                    assert!(value.get("fee_tiers").and_then(|t| t.as_array()).is_some());
                }
                "CurveStableSwap" => {
                    assert!(value.get("pool").is_some());
                    assert!(value.get("coins").and_then(|c| c.as_array()).is_some());
                }
                other => panic!("unhandled pool kind `{other}` - the client cannot render it"),
            }
        }
        assert_eq!(
            seen.len(),
            3,
            "expected all three pool kinds in the catalog"
        );
    }

    #[test]
    fn every_chain_has_a_seed_rpc() {
        for chain in CHAINS {
            assert!(
                !default_rpc_url(chain.chain_id).is_empty(),
                "{} has no seed RPC, so preset setup would not be keyless",
                chain.name
            );
        }
    }

    /// A ticker missing here but present elsewhere should say where. OP is the
    /// case that motivated it: on Ethereum it is a dead end, on Optimism it is
    /// the whole point.
    #[test]
    fn missing_ticker_points_at_the_chains_that_have_it() {
        let elsewhere = other_chains_with_token(1, "OP");
        assert!(
            elsewhere.contains(&"Optimism"),
            "expected Optimism in {elsewhere:?}"
        );
        assert!(
            other_chains_with_token(1, "OP")
                .iter()
                .all(|n| *n != "Ethereum")
        );
        assert!(
            other_chains_with_token(1, "NOTATOKEN").is_empty(),
            "an unknown ticker has nowhere to point"
        );
    }

    /// POL is a real ERC-20 on Ethereum (the MATIC successor), so the catalog
    /// resolves it there rather than reporting the asset as unknown - whether
    /// a given POL pool has depth is verification's question, not the
    /// catalog's.
    #[test]
    fn pol_resolves_on_ethereum_and_polygon() {
        let (mainnet, exact) = resolve_token(1, "POL").expect("POL on Ethereum");
        assert!(exact);
        assert_eq!(mainnet.symbol, "POL");
        assert_eq!(mainnet.decimals, 18);

        // On Polygon itself POL is the gas token, so it resolves to the
        // wrapper - a non-exact match the operator gets told about.
        let (polygon, exact) = resolve_token(137, "POL").expect("POL on Polygon");
        assert!(!exact);
        assert_eq!(polygon.symbol, "WPOL");
    }
}
