use crate::exchanges::http_client::build_onchain_rpc_client;
use crate::exchanges::traits::*;
use async_trait::async_trait;
use reqwest::Client;
use rlp::RlpStream;
use rust_decimal::Decimal;
use rust_decimal::prelude::{FromPrimitive, ToPrimitive};
use secp256k1::ecdsa::RecoverableSignature;
use secp256k1::{Message, PublicKey, Secp256k1, SecretKey};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha3::{Digest, Keccak256};
use std::collections::HashMap;
use std::time::{Duration, Instant};
use tokio::sync::broadcast;
use uuid::Uuid;

tokio::task_local! {
    /// Which endpoint in the chain's pool this task should *start* its
    /// failover walk from.
    ///
    /// # Why a rotation rather than a shared front of the queue
    ///
    /// A depth ladder is twelve independent quotes and a fee-tier sweep is
    /// eight; none of them needs another's answer. Run sequentially they cost
    /// twenty round trips, which is what made a four-venue plan take minutes
    /// on a host with ordinary latency to these providers. Run concurrently
    /// they cost two - but only if they do not all pile onto the same
    /// endpoint, because a dozen simultaneous calls to one free provider is
    /// the textbook way to earn a 429 and turn a healthy venue into a false
    /// "does not quote".
    ///
    /// So concurrency is spread over the pool instead: task *n* starts at
    /// endpoint *n*. The pool exists to survive a dead provider, and this
    /// spends the same depth a second time as throughput. Nothing is skipped -
    /// the walk still wraps around the whole list, so a task whose starting
    /// endpoint is down fails over exactly as before.
    ///
    /// Unset (the trading path, and any single call) means slot 0: the
    /// configured endpoint first, unchanged.
    static RPC_START_SLOT: usize;
}

/// Run `future` with its RPC failover walk starting at endpoint `slot`.
///
/// Used to fan out reads that are independent of each other. Callers outside
/// this module get it for the fee-tier sweep, which builds one exchange per
/// tier and so cannot share an instance to rotate.
/// Nested scopes *add*, so a caller can reserve a slice of the pool for one
/// unit of work and let that unit fan out inside it. Verifying three pairs at
/// once gives each pair its own band of endpoints, and each pair's ladder
/// spreads within its band - rather than all three landing on endpoint 0.
pub async fn with_rpc_slot<F: std::future::Future>(slot: usize, future: F) -> F::Output {
    let base = RPC_START_SLOT.try_with(|current| *current).unwrap_or(0);
    RPC_START_SLOT.scope(base.wrapping_add(slot), future).await
}

/// How many endpoints from the head of the candidate list concurrent work is
/// spread over - the configured endpoint plus the fastest-measured fallbacks
/// behind it.
///
/// Not the whole pool, which is the mistake that made spreading cost more than
/// it saved. A fan-out finishes no sooner than its slowest member, so sending
/// one call to each of fifteen endpoints means every round pays the fifteenth-
/// fastest - and a pool deep enough to survive an outage necessarily has a
/// slow tail. Spreading over the head of the list instead keeps rounds near
/// the fast end while still putting several providers between us and a rate
/// limit.
///
/// Small on purpose. This is a load-spreading window, not a failover budget:
/// a call that fails still walks the entire pool from wherever it started.
const RPC_SPREAD_WINDOW: usize = 4;

/// Endpoints to try for one JSON-RPC call before giving up. Four covers the
/// realistic case (one provider down, one rate-limiting) without letting a
/// chain-wide outage cost the caller the whole pool.
const RPC_MAX_ATTEMPTS: usize = 4;
/// Wall-clock ceiling for one call including all its failover attempts.
const RPC_FAILOVER_BUDGET: Duration = Duration::from_secs(6);

/// How hard one JSON-RPC call should try before it reports failure.
///
/// Exists because the trading loop and a venue check disagree about what a
/// timeout is *for*. Trading wants to abandon a slow endpoint immediately - a
/// quote it waited on is stale by the time it arrives, so patience actively
/// costs money. A verification is the opposite: an operator asked a direct
/// question and is waiting for the answer, so giving up early does not save
/// them anything, it just answers wrongly. Sharing one budget between the two
/// meant the stricter need silently set the policy for both, and every
/// too-slow endpoint became "this venue is unusable".
#[derive(Debug, Clone, Copy)]
pub struct RpcPatience {
    /// Endpoints to try. `usize::MAX` means "every candidate".
    max_attempts: usize,
    /// Wall-clock ceiling across all attempts for one call.
    budget: Duration,
}

impl RpcPatience {
    /// The hot path: fail fast, because a late answer is a useless answer.
    pub const fn trading() -> Self {
        Self {
            max_attempts: RPC_MAX_ATTEMPTS,
            budget: RPC_FAILOVER_BUDGET,
        }
    }

    /// An operator-initiated check: walk the pool rather than stopping at the
    /// first slow host. Reporting a venue dead because the 4th endpoint was
    /// slow - while untried endpoints would have answered - is a false negative
    /// on the one question this path exists to answer correctly.
    ///
    /// Attempts are unbounded and the wall clock is what actually limits the
    /// walk. That budget got *shorter* when the pools got deeper, which reads
    /// backwards until you count what a plan really costs: a single Uniswap V3
    /// pair is a four-tier sweep plus two fourteen-rung depth ladders, so this
    /// budget is paid dozens of times over per venue, not once. Against a
    /// fifteen-endpoint pool the old 90 s ceiling let one blackholed chain
    /// consume the caller's entire HTTP deadline before a single venue
    /// reported. The marginal endpoint is worth much less than the marginal
    /// answer, and endpoints that fail here are benched for the pairs behind
    /// this one - so the first pair pays for the whole plan's failover.
    pub const fn verification() -> Self {
        Self {
            max_attempts: usize::MAX,
            budget: Duration::from_secs(45),
        }
    }
}

impl Default for RpcPatience {
    fn default() -> Self {
        Self::trading()
    }
}

const ERC20_BALANCE_OF_SELECTOR: [u8; 4] = [0x70, 0xa0, 0x82, 0x31];
const ERC20_ALLOWANCE_SELECTOR: [u8; 4] = [0xdd, 0x62, 0xed, 0x3e];
const ERC20_APPROVE_SELECTOR: [u8; 4] = [0x09, 0x5e, 0xa7, 0xb3];
const ROUTER_GET_AMOUNTS_OUT_SELECTOR: [u8; 4] = [0xd0, 0x6c, 0xa6, 0x1f];
const ROUTER_GET_AMOUNTS_IN_SELECTOR: [u8; 4] = [0x1f, 0x00, 0xca, 0x74];
const ROUTER_SWAP_EXACT_TOKENS_FOR_TOKENS_SELECTOR: [u8; 4] = [0x38, 0xed, 0x17, 0x39];
const ROUTER_SWAP_TOKENS_FOR_EXACT_TOKENS_SELECTOR: [u8; 4] = [0x88, 0x03, 0xdb, 0xee];
/// `get_dy(int128,int128,uint256)` on Curve StableSwap pools. Returns the
/// output amount net of the pool fee. (Verify against the target chain on
/// first run - a wrong selector reverts the eth_call and yields no quote.)
const CURVE_GET_DY_SELECTOR: [u8; 4] = [0x5e, 0x0d, 0x44, 0x3f];
/// `quoteExactInputSingle((address,address,uint256,uint24,uint160))` on the
/// Uniswap V3 QuoterV2. First return word is `amountOut` (net of fee).
const UNIV3_QUOTE_EXACT_INPUT_SINGLE_SELECTOR: [u8; 4] = [0xc6, 0xa5, 0x02, 0x6a];

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OnChainToken {
    pub symbol: String,
    pub address: String,
    pub decimals: u8,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OnChainConfig {
    pub chain_id: u64,
    pub rpc_url: String,
    /// Custodial wallet key for the legacy direct-swap path. **Optional**: a
    /// non-custodial ("keyless") on-chain account omits it. Such an account is
    /// a price-feed-only venue - it quotes via RPC but cannot place a direct
    /// swap; execution for it flows through the operator-run, non-custodial
    /// `AtomicArbExecutor` instead (the user authorized that contract from
    /// their own wallet).
    #[serde(default)]
    pub wallet_private_key: Option<String>,
    pub router_address: String,
    pub beneficiary: String,
    pub supported_pairs: Vec<String>,
    pub quote_amount: Decimal,
    pub slippage_bps: u32,
    pub gas_limit: u64,
    pub tokens: Vec<OnChainToken>,
    pub mev_protection: MevProtection,
    /// Which AMM math this venue prices against. Defaults to the
    /// Uniswap-V2 router path (existing behaviour) for back-compat. Curve
    /// and Uniswap-V3 are read-only price sources today (used for the
    /// CEX↔DEX stablecoin strategy in paper mode); live swap execution for
    /// them is not wired yet.
    #[serde(default)]
    pub pool_kind: PoolKind,
    /// Operator's estimate of the gas cost of one swap on this venue, in
    /// quote currency (~ USD). Converted to bps against the trade notional
    /// and charged against the edge for the on-chain leg - without this, the
    /// bot would treat a gas-losing trade as profitable. ~0.03 on Arbitrum,
    /// dollars on mainnet. Zero for CEX venues (they have no gas).
    #[serde(default)]
    pub gas_cost_usd: Decimal,
}

/// The AMM pricing model a DEX venue uses. The variants carry the
/// venue-specific addresses/params needed to read a price via `eth_call`.
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub enum PoolKind {
    /// Uniswap-V2-style router (`getAmountsOut`/`getAmountsIn`) - the
    /// original behaviour, 0.3% pools. Bad for stablecoins (fee dwarfs the
    /// edge); kept for volatile pairs.
    #[default]
    UniV2Router,
    /// Curve StableSwap pool. `pool_address` is the pool contract; a token's
    /// coin index is its position in `OnChainConfig.tokens` (list tokens in
    /// the pool's coin order). Prices via `get_dy` (output is net of the
    /// pool fee). The canonical low-fee stablecoin venue.
    CurveStableSwap { pool_address: String },
    /// Uniswap V3. `quoter_address` is the QuoterV2 contract; `fee` is the
    /// pool fee tier (100 = 0.01%, 500 = 0.05%). Prices via
    /// `quoteExactInputSingle` (output net of fee).
    UniswapV3 { quoter_address: String, fee: u32 },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum MevProtection {
    FlashbotsBundle {
        relay_url: String,
        signer_private_key: Option<String>,
    },
    SignedBundleRelay {
        relay_url: String,
        signer_private_key: String,
        send_bundle_method: String,
    },
    PrivateTxRpc {
        rpc_url: String,
        send_transaction_method: String,
    },
}

#[derive(Clone)]
pub struct OnChainDexExchange {
    dex_name: &'static str,
    exchange_type: ExchangeType,
    client: Client,
    /// How hard RPC calls from this instance try before failing. See
    /// [`RpcPatience`] - the trading default is deliberately impatient.
    patience: RpcPatience,
    config: OnChainConfig,
    token_map: HashMap<String, OnChainToken>,
    /// `None` for a keyless (non-custodial) account - see `wallet_private_key`.
    wallet_address: Option<[u8; 20]>,
    wallet_secret_key: Option<SecretKey>,
    mev_signer_key: Option<SecretKey>,
    mev_signer_address: Option<[u8; 20]>,
}

impl OnChainDexExchange {
    pub fn new(
        dex_name: &'static str,
        exchange_type: ExchangeType,
        config: OnChainConfig,
    ) -> ExchangeResult<Self> {
        // Route reads/nonce/receipts through the fastest reachable RPC for this chain
        // (the user's configured RPC is preferred, displaced only by a clearly faster
        // one). The MEV relay URL is left untouched. No-op when racing is disabled.
        let mut config = config;
        config.rpc_url =
            crate::exchanges::endpoints::resolve_rpc_url(config.chain_id, &config.rpc_url);

        // Keyless (non-custodial) accounts omit the private key entirely. They
        // still price via RPC; only the direct custodial swap path is gated.
        let wallet_secret_key = match config.wallet_private_key.as_deref() {
            Some(key) if !key.trim().is_empty() => Some(parse_secret_key(key)?),
            _ => None,
        };
        let wallet_address = wallet_secret_key.as_ref().map(secret_key_to_address);
        let (mev_signer_key, mev_signer_address) = mev_signer_from_config(&config)?;
        let token_map = config
            .tokens
            .iter()
            .cloned()
            .map(|token| (normalize_token_symbol(&token.symbol), token))
            .collect();

        Ok(Self {
            dex_name,
            exchange_type,
            client: build_onchain_rpc_client(),
            patience: RpcPatience::trading(),
            config,
            token_map,
            wallet_address,
            wallet_secret_key,
            mev_signer_key,
            mev_signer_address,
        })
    }

    /// Re-tune this instance for an operator-initiated venue check: a patient
    /// HTTP client and a failover policy that exhausts the endpoint pool.
    ///
    /// Deliberately a separate opt-in rather than a wider default, so the
    /// trading loop cannot inherit verification's patience by accident.
    pub fn verifying(mut self) -> Self {
        self.client = crate::exchanges::http_client::build_patient_client();
        self.patience = RpcPatience::verification();
        self
    }

    /// The wallet address, or a clear error for a keyless account. Used by the
    /// balance/nonce/custodial-swap paths that need an EOA to act as.
    fn require_wallet_address(&self) -> ExchangeResult<[u8; 20]> {
        self.wallet_address.ok_or_else(|| {
            format!(
                "{} is a non-custodial (keyless) on-chain account - it has no wallet to query/sign with; \
                 execution runs through the atomic executor",
                self.dex_name
            )
            .into()
        })
    }

    fn require_secret_key(&self) -> ExchangeResult<&SecretKey> {
        self.wallet_secret_key.as_ref().ok_or_else(|| {
            format!(
                "{} is a non-custodial (keyless) on-chain account - direct swaps are disabled; \
                 execution runs through the atomic executor",
                self.dex_name
            )
            .into()
        })
    }

    async fn router_get_amounts_out(
        &self,
        amount_in: u128,
        path: &[[u8; 20]],
    ) -> ExchangeResult<u128> {
        self.router_amount_call(ROUTER_GET_AMOUNTS_OUT_SELECTOR, amount_in, path)
            .await
    }

    async fn router_get_amounts_in(
        &self,
        amount_out: u128,
        path: &[[u8; 20]],
    ) -> ExchangeResult<u128> {
        self.router_amount_call(ROUTER_GET_AMOUNTS_IN_SELECTOR, amount_out, path)
            .await
    }

    /// Call a `getAmounts{Out,In}` router method and pull the meaningful
    /// element out of the returned array.
    ///
    /// Which element that is depends on the direction: `getAmountsOut` answers
    /// at the end of the array, `getAmountsIn` at the start. See
    /// [`decode_first_uint256`].
    async fn router_amount_call(
        &self,
        selector: [u8; 4],
        amount: u128,
        path: &[[u8; 20]],
    ) -> ExchangeResult<u128> {
        let data = encode_amount_path_call(selector, amount, path);
        let result = self
            .eth_call(hex_address(&self.config.router_address)?, data)
            .await?;
        if selector == ROUTER_GET_AMOUNTS_IN_SELECTOR {
            decode_first_uint256(&result)
        } else {
            decode_last_uint256(&result)
        }
    }

    /// Uniswap-V2 router bid/ask for one base unit (existing behaviour).
    async fn univ2_bid_ask(
        &self,
        base: &OnChainToken,
        quote: &OnChainToken,
    ) -> ExchangeResult<(Decimal, Decimal)> {
        let one_base_units = decimal_to_units(Decimal::ONE, base.decimals)?;
        let bid_out = self
            .router_get_amounts_out(
                one_base_units,
                &[hex_address(&base.address)?, hex_address(&quote.address)?],
            )
            .await?;
        let ask_in = self
            .router_get_amounts_in(
                one_base_units,
                &[hex_address(&quote.address)?, hex_address(&base.address)?],
            )
            .await?;
        Ok((
            units_to_decimal(bid_out, quote.decimals)?,
            units_to_decimal(ask_in, quote.decimals)?,
        ))
    }

    /// Exact-input AMM quote at an arbitrary `amount_in` of `token_in`,
    /// returning the `token_out` received - the size-aware generalization of
    /// the 1-unit `*_bid_ask` helpers. This is the primitive that makes price
    /// impact honest: `getAmountsOut` / `get_dy` / `quoteExactInputSingle` are
    /// all curve-aware, so quoting at the *real* trade size returns a worse
    /// rate than the marginal (1-unit) price - exactly as a live swap fills.
    /// Routed per `pool_kind` so it works for Uniswap V2/V3 and Curve alike.
    async fn amount_out(
        &self,
        token_in: &OnChainToken,
        token_out: &OnChainToken,
        amount_in: Decimal,
    ) -> ExchangeResult<Decimal> {
        if amount_in <= Decimal::ZERO {
            return Ok(Decimal::ZERO);
        }
        let in_units = decimal_to_units(amount_in, token_in.decimals)?;
        if in_units == 0 {
            // Size rounded below one atomic unit of the input token - nothing
            // to quote. Treat as zero out rather than reverting the eth_call.
            return Ok(Decimal::ZERO);
        }
        let out_units = match &self.config.pool_kind {
            PoolKind::UniV2Router => {
                self.router_get_amounts_out(
                    in_units,
                    &[
                        hex_address(&token_in.address)?,
                        hex_address(&token_out.address)?,
                    ],
                )
                .await?
            }
            PoolKind::CurveStableSwap { pool_address } => {
                self.curve_get_dy(
                    hex_address(pool_address)?,
                    self.coin_index(token_in)?,
                    self.coin_index(token_out)?,
                    in_units,
                )
                .await?
            }
            PoolKind::UniswapV3 {
                quoter_address,
                fee,
            } => {
                self.univ3_quote(
                    hex_address(quoter_address)?,
                    hex_address(&token_in.address)?,
                    hex_address(&token_out.address)?,
                    in_units,
                    *fee,
                )
                .await?
            }
        };
        units_to_decimal(out_units, token_out.decimals)
    }

    /// A token's Curve coin index = its position in `config.tokens`.
    fn coin_index(&self, token: &OnChainToken) -> ExchangeResult<u128> {
        self.config
            .tokens
            .iter()
            .position(|t| {
                normalize_token_symbol(&t.symbol) == normalize_token_symbol(&token.symbol)
            })
            .map(|index| index as u128)
            .ok_or_else(|| {
                format!(
                    "token {} not found in pool coin list for {}",
                    token.symbol, self.dex_name
                )
                .into()
            })
    }

    /// Curve StableSwap bid/ask. `bid` = quote-out for selling 1 base;
    /// `ask` = 1 / (base-out for spending 1 quote). Both net of pool fee.
    async fn curve_bid_ask(
        &self,
        pool_address: &str,
        base: &OnChainToken,
        quote: &OnChainToken,
    ) -> ExchangeResult<(Decimal, Decimal)> {
        let pool = hex_address(pool_address)?;
        let base_idx = self.coin_index(base)?;
        let quote_idx = self.coin_index(quote)?;

        let quote_out = self
            .curve_get_dy(
                pool,
                base_idx,
                quote_idx,
                decimal_to_units(Decimal::ONE, base.decimals)?,
            )
            .await?;
        let bid = units_to_decimal(quote_out, quote.decimals)?;

        let base_out = self
            .curve_get_dy(
                pool,
                quote_idx,
                base_idx,
                decimal_to_units(Decimal::ONE, quote.decimals)?,
            )
            .await?;
        let base_per_quote = units_to_decimal(base_out, base.decimals)?;
        if base_per_quote <= Decimal::ZERO {
            return Err("curve get_dy returned zero base out".into());
        }
        Ok((bid, Decimal::ONE / base_per_quote))
    }

    async fn curve_get_dy(
        &self,
        pool: [u8; 20],
        i: u128,
        j: u128,
        dx: u128,
    ) -> ExchangeResult<u128> {
        let mut data = Vec::with_capacity(4 + 96);
        data.extend_from_slice(&CURVE_GET_DY_SELECTOR);
        data.extend_from_slice(&encode_uint256_word(i));
        data.extend_from_slice(&encode_uint256_word(j));
        data.extend_from_slice(&encode_uint256_word(dx));
        let result = self.eth_call(pool, data).await?;
        decode_uint256(&result)
    }

    /// Uniswap-V3 QuoterV2 bid/ask, same shape as `curve_bid_ask`.
    async fn univ3_bid_ask(
        &self,
        quoter_address: &str,
        fee: u32,
        base: &OnChainToken,
        quote: &OnChainToken,
    ) -> ExchangeResult<(Decimal, Decimal)> {
        let quoter = hex_address(quoter_address)?;
        let base_addr = hex_address(&base.address)?;
        let quote_addr = hex_address(&quote.address)?;

        let quote_out = self
            .univ3_quote(
                quoter,
                base_addr,
                quote_addr,
                decimal_to_units(Decimal::ONE, base.decimals)?,
                fee,
            )
            .await?;
        let bid = units_to_decimal(quote_out, quote.decimals)?;

        let base_out = self
            .univ3_quote(
                quoter,
                quote_addr,
                base_addr,
                decimal_to_units(Decimal::ONE, quote.decimals)?,
                fee,
            )
            .await?;
        let base_per_quote = units_to_decimal(base_out, base.decimals)?;
        if base_per_quote <= Decimal::ZERO {
            return Err("univ3 quoter returned zero base out".into());
        }
        Ok((bid, Decimal::ONE / base_per_quote))
    }

    async fn univ3_quote(
        &self,
        quoter: [u8; 20],
        token_in: [u8; 20],
        token_out: [u8; 20],
        amount_in: u128,
        fee: u32,
    ) -> ExchangeResult<u128> {
        // quoteExactInputSingle((tokenIn, tokenOut, amountIn, fee, sqrtPriceLimitX96)).
        // All struct members are static, so they encode inline after the selector.
        let mut data = Vec::with_capacity(4 + 160);
        data.extend_from_slice(&UNIV3_QUOTE_EXACT_INPUT_SINGLE_SELECTOR);
        data.extend_from_slice(&encode_address_word(token_in));
        data.extend_from_slice(&encode_address_word(token_out));
        data.extend_from_slice(&encode_uint256_word(amount_in));
        data.extend_from_slice(&encode_uint256_word(fee as u128));
        data.extend_from_slice(&encode_uint256_word(0)); // sqrtPriceLimitX96 = no limit
        let result = self.eth_call(quoter, data).await?;
        decode_uint256(&result)
    }

    async fn eth_call(&self, to: [u8; 20], data: Vec<u8>) -> ExchangeResult<String> {
        let params = json!([
            {
                "to": to_prefixed_hex(&to),
                "data": format!("0x{}", hex::encode(data)),
            },
            "latest"
        ]);
        let response = self.rpc("eth_call", params).await?;
        response
            .as_str()
            .map(str::to_string)
            .ok_or_else(|| "eth_call did not return a hex payload".into())
    }

    async fn eth_get_balance(&self, address: [u8; 20]) -> ExchangeResult<u128> {
        let response = self
            .rpc(
                "eth_getBalance",
                json!([to_prefixed_hex(&address), "latest"]),
            )
            .await?;
        parse_hex_u128(
            response
                .as_str()
                .ok_or_else(|| "eth_getBalance did not return a hex value")?,
        )
    }

    async fn erc20_balance_of(&self, token: &OnChainToken) -> ExchangeResult<u128> {
        let mut data = Vec::with_capacity(36);
        data.extend_from_slice(&ERC20_BALANCE_OF_SELECTOR);
        data.extend_from_slice(&encode_address_word(self.require_wallet_address()?));
        let result = self.eth_call(hex_address(&token.address)?, data).await?;
        decode_uint256(&result)
    }

    async fn erc20_allowance(
        &self,
        token: &OnChainToken,
        spender: [u8; 20],
    ) -> ExchangeResult<u128> {
        let mut data = Vec::with_capacity(68);
        data.extend_from_slice(&ERC20_ALLOWANCE_SELECTOR);
        data.extend_from_slice(&encode_address_word(self.require_wallet_address()?));
        data.extend_from_slice(&encode_address_word(spender));
        let result = self.eth_call(hex_address(&token.address)?, data).await?;
        decode_uint256(&result)
    }

    async fn next_nonce(&self) -> ExchangeResult<u128> {
        let response = self
            .rpc_pinned(
                "eth_getTransactionCount",
                json!([to_prefixed_hex(&self.require_wallet_address()?), "pending"]),
            )
            .await?;
        parse_hex_u128(
            response
                .as_str()
                .ok_or_else(|| "eth_getTransactionCount did not return a hex value")?,
        )
    }

    async fn current_block_number(&self) -> ExchangeResult<u128> {
        let response = self.rpc("eth_blockNumber", json!([])).await?;
        parse_hex_u128(
            response
                .as_str()
                .ok_or_else(|| "eth_blockNumber did not return a hex value")?,
        )
    }

    async fn gas_price(&self) -> ExchangeResult<u128> {
        let response = self.rpc("eth_gasPrice", json!([])).await?;
        parse_hex_u128(
            response
                .as_str()
                .ok_or_else(|| "eth_gasPrice did not return a hex value")?,
        )
    }

    /// Current gas price in wei, straight from the node.
    ///
    /// Public because gas is a *cost of the strategy*, not an implementation
    /// detail of swapping: the edge gate and the paper P&L both need it in USD,
    /// and a static per-chain guess is only ever right by accident. See
    /// [`crate::gas_oracle`], which polls this and converts it through the gas
    /// token's CEX price.
    pub async fn live_gas_price_wei(&self) -> ExchangeResult<u128> {
        self.gas_price().await
    }

    /// The token address at Curve coin index `index`, via `coins(i)`.
    ///
    /// Curve prices by **coin index**, and the index of a token is a property
    /// of the pool rather than of the pair. The adapter derives indices from
    /// the position of each token in `OnChainConfig::tokens`, so a config that
    /// lists them in the wrong order does not error - it quotes a real,
    /// plausible number for the wrong pair. That is the one on-chain
    /// misconfiguration in this codebase that does not announce itself, which
    /// is why verification reads the true order back off the chain.
    ///
    /// Pools disagree on the argument type: older ones declare
    /// `coins(int128)`, newer ones `coins(uint256)`. The ABI encoding of the
    /// value is identical for small indices, so only the selector differs and
    /// we simply try both.
    pub async fn curve_coin_address(&self, pool: &str, index: u8) -> ExchangeResult<String> {
        const COINS_UINT256_SELECTOR: [u8; 4] = [0xc6, 0x61, 0x06, 0x57];
        const COINS_INT128_SELECTOR: [u8; 4] = [0x23, 0x74, 0x6e, 0xb8];

        let pool_address = hex_address(pool)?;
        let mut last_error = String::new();
        for selector in [COINS_UINT256_SELECTOR, COINS_INT128_SELECTOR] {
            let mut data = Vec::with_capacity(36);
            data.extend_from_slice(&selector);
            data.extend_from_slice(&encode_uint256_word(index as u128));
            match self.eth_call(pool_address, data).await {
                // The return word is a left-padded address: take the low 20 bytes.
                Ok(result) => {
                    let trimmed = result.trim_start_matches("0x");
                    if trimmed.len() >= 64 {
                        return Ok(format!("0x{}", &trimmed[24..64]));
                    }
                    last_error = format!("coins({index}) returned a short word: {result}");
                }
                Err(error) => last_error = error.to_string(),
            }
        }
        Err(format!("could not read Curve coins({index}): {last_error}").into())
    }

    /// The configured RPC URL first, then the chain's other free public
    /// endpoints as fallbacks (deduped) - so one dead/unreachable provider
    /// (e.g. a `publicnode.com` outage) doesn't take the whole chain offline.
    ///
    /// Endpoints that failed within the last cooldown window are moved to the
    /// back, not dropped: a depth ladder is ~14 sequential calls, and without
    /// this every one of them re-pays the timeout of the same dead host before
    /// reaching a live one.
    fn rpc_candidates(&self) -> Vec<String> {
        // The configured endpoint keeps the front of the queue. Measured speed
        // orders the *fallbacks* behind it, and never displaces it: on a
        // trading config that endpoint is frequently the operator's own paid
        // node, and a public one that answers 50ms sooner can still be a block
        // behind - which is a worse quote, not a better one. Verification's
        // concurrent fan-out reaches the fast fallbacks by starting at a
        // different slot, so it loses nothing here.
        let mut fallbacks: Vec<String> = Vec::with_capacity(6);
        for candidate in crate::exchanges::endpoints::rpc_pool(self.config.chain_id) {
            if candidate != self.config.rpc_url && !fallbacks.contains(&candidate) {
                fallbacks.push(candidate);
            }
        }
        let mut urls = Vec::with_capacity(fallbacks.len() + 1);
        urls.push(self.config.rpc_url.clone());
        urls.extend(crate::exchanges::endpoints::order_by_latency(fallbacks));

        // Failures to the back, after ordering: a benched endpoint belongs
        // behind every healthy one regardless of how fast it used to be.
        let mut urls = crate::exchanges::endpoints::deprioritize_benched(urls);
        // Concurrent siblings each start somewhere else in the pool. The
        // rotation is applied *after* benching so a known-bad endpoint is
        // still last for everyone, not merely last for slot 0.
        let window = RPC_SPREAD_WINDOW.min(urls.len());
        if let Ok(slot) = RPC_START_SLOT.try_with(|slot| *slot) {
            if slot > 0 && window > 0 {
                urls.rotate_left(slot % window);
            }
        }
        urls
    }

    async fn rpc(&self, method: &str, params: Value) -> ExchangeResult<Value> {
        self.rpc_with(method, params, self.rpc_candidates()).await
    }

    /// A call that must go to *this* endpoint and no other.
    ///
    /// Failover is right for reads that every node answers identically (a
    /// quote, a block number, a mined receipt) and wrong for reads that are
    /// node-local. The pending nonce is the case that matters: it counts the
    /// transactions *that node* has seen, so answering it from a fallback node
    /// that never saw our in-flight swap returns a nonce we already used, and
    /// the next swap either replaces the pending one or is rejected outright.
    /// Failing the call is the better outcome - a swap not sent costs an
    /// opportunity, a swap sent on a stale nonce costs a position.
    async fn rpc_pinned(&self, method: &str, params: Value) -> ExchangeResult<Value> {
        self.rpc_with(method, params, vec![self.config.rpc_url.clone()])
            .await
    }

    async fn rpc_with(
        &self,
        method: &str,
        params: Value,
        candidates: Vec<String>,
    ) -> ExchangeResult<Value> {
        let body = json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": method,
            "params": params,
        });

        // Failover is bounded in both attempts and wall clock. Unbounded, a
        // chain whose whole pool is unreachable would multiply one dead call
        // by every endpoint on it - and this same helper runs ~14 times per
        // depth ladder, so the trading loop would stall on a chain it cannot
        // read either way. Better to give up quickly and let the venue report
        // itself unquotable.
        let deadline = Instant::now() + self.patience.budget;
        // One line per candidate, so the report names the endpoint that failed
        // *and* why. Reporting only the last error made every chain-wide
        // outage read as a fault of whichever endpoint happened to sort last,
        // which sent operators to fix a healthy host.
        let mut failures: Vec<String> = Vec::with_capacity(candidates.len());
        let mut attempted = 0usize;
        for url in &candidates {
            // Always try the first candidate; only the *extra* attempts are
            // subject to the budget.
            if attempted > 0
                && (attempted >= self.patience.max_attempts || Instant::now() >= deadline)
            {
                failures.push(format!(
                    "gave up after {attempted} of {} endpoint(s)",
                    candidates.len()
                ));
                break;
            }
            attempted += 1;
            let started = Instant::now();
            let response = match self.client.post(url).json(&body).send().await {
                Ok(response) => response,
                Err(error) => {
                    failures.push(rpc_failure(url, &transport_failure(&error)));
                    crate::exchanges::endpoints::bench_rpc_endpoint(url);
                    continue;
                }
            };

            // A non-2xx status is the endpoint refusing to serve *us* (429 rate
            // limit, 401 "API key disabled", 5xx), never a verdict on the call.
            // Some of those bodies are valid JSON-RPC error objects, so this
            // has to be checked before the body is interpreted - otherwise a
            // rate-limit reply aborts the whole failover chain.
            let status = response.status();
            if !status.is_success() {
                let body_hint = response
                    .text()
                    .await
                    .unwrap_or_default()
                    .trim()
                    .chars()
                    .take(120)
                    .collect::<String>();
                failures.push(rpc_failure(url, &format!("HTTP {status}: {body_hint}")));
                crate::exchanges::endpoints::bench_rpc_endpoint(url);
                continue;
            }

            let response: Value = match response.json().await {
                Ok(value) => value,
                Err(error) => {
                    failures.push(rpc_failure(url, &transport_failure(&error)));
                    crate::exchanges::endpoints::bench_rpc_endpoint(url);
                    continue;
                }
            };

            // The node answered - a JSON-RPC application error (e.g. a
            // revert) means the call itself is bad, not the endpoint, so
            // another candidate would just say the same thing. The exception
            // is an error that describes the *node's* refusal to answer
            // (quota, missing method, internal fault): a different provider
            // genuinely can answer those.
            if let Some(error) = response.get("error") {
                let rendered = error.to_string();
                if is_endpoint_fault(error) {
                    failures.push(rpc_failure(url, &rendered));
                    crate::exchanges::endpoints::bench_rpc_endpoint(url);
                    continue;
                }
                crate::exchanges::endpoints::unbench_rpc_endpoint(url);
                crate::exchanges::endpoints::record_rpc_latency(url, started.elapsed());
                return Err(format!("rpc {method} failed: {rendered}").into());
            }

            crate::exchanges::endpoints::unbench_rpc_endpoint(url);
            // Timed only on the way out with an answer in hand. A failure's
            // duration measures our own timeout, not the endpoint's speed,
            // and would teach the pool that every dead host is exactly as
            // slow as the budget.
            crate::exchanges::endpoints::record_rpc_latency(url, started.elapsed());
            return response
                .get("result")
                .cloned()
                .ok_or_else(|| format!("rpc {method} returned no result").into());
        }

        Err(format!(
            "rpc {method} failed on all {} candidate endpoint(s) for chain {}: {}",
            candidates.len(),
            self.config.chain_id,
            if failures.is_empty() {
                "no candidates configured".to_string()
            } else {
                failures.join("; ")
            }
        )
        .into())
    }

    /// Poll `eth_getTransactionReceipt` until the swap is mined, returning the
    /// confirmed receipt. **Live-safety critical**: a swap must never be
    /// reported as filled until the chain confirms it actually executed - a
    /// reverted tx (status `0x0`) means *no* fill, and reporting it as filled
    /// would book a phantom position. Returns `Err` on revert or if the tx
    /// isn't mined within the budget (the executor then treats the leg as a
    /// miss and hedges/aborts as it would for any failed leg).
    async fn wait_for_receipt(&self, tx_hash: &str) -> ExchangeResult<Value> {
        use tokio::time::{Duration, sleep};
        let hash = if tx_hash.starts_with("0x") {
            tx_hash.to_string()
        } else {
            format!("0x{tx_hash}")
        };
        // ~45s budget: comfortably covers slow L1 block times; L2s confirm far
        // faster. Private/bundle txs surface here once included in a block.
        for _ in 0..30 {
            let receipt = self.rpc("eth_getTransactionReceipt", json!([hash])).await?;
            if !receipt.is_null() {
                let status = receipt
                    .get("status")
                    .and_then(Value::as_str)
                    .unwrap_or("0x0");
                if status == "0x1" {
                    return Ok(receipt);
                }
                return Err(format!(
                    "swap reverted on-chain (tx {hash}, status {status}) - no fill"
                )
                .into());
            }
            sleep(Duration::from_millis(1500)).await;
        }
        Err(format!("swap not confirmed within timeout (tx {hash}); treating as unfilled").into())
    }

    fn parse_pair(&self, symbol: &str) -> ExchangeResult<(OnChainToken, OnChainToken)> {
        let normalized = symbol.replace('-', "/").replace('_', "/");
        let mut parts = normalized.split('/');
        let base = parts.next().ok_or("missing base asset")?;
        let quote = parts.next().ok_or("missing quote asset")?;
        if parts.next().is_some() {
            return Err(format!("unsupported DEX symbol format: {symbol}").into());
        }

        let base_token = self
            .token_map
            .get(&normalize_token_symbol(base))
            .cloned()
            .ok_or_else(|| format!("unknown token {base} for {}", self.dex_name))?;
        let quote_token = self
            .token_map
            .get(&normalize_token_symbol(quote))
            .cloned()
            .ok_or_else(|| format!("unknown token {quote} for {}", self.dex_name))?;

        Ok((base_token, quote_token))
    }

    async fn submit_private_swap(
        &self,
        symbol: &str,
        side: OrderSide,
        quantity: Decimal,
        limit_price: Decimal,
    ) -> ExchangeResult<OrderResponse> {
        let (base_token, quote_token) = self.parse_pair(symbol)?;
        let deadline = (chrono::Utc::now().timestamp() + 30) as u128;
        let slip_down = 10_000u32.saturating_sub(self.config.slippage_bps);
        let slip_up = 10_000u32 + self.config.slippage_bps;
        let beneficiary = hex_address(&self.config.beneficiary)?;

        // Per pool kind, resolve the contract to call, the approval spender, the input
        // token, the amount to approve, and the swap calldata. V2/V3 routers pull the
        // input token; Curve pools pull it directly. Sell is exact-in, Buy exact-out,
        // except Curve which has no exact-out and is modelled exact-in on the notional.
        let (call_to, spender, input_token, allowance_needed, data): (
            [u8; 20],
            [u8; 20],
            OnChainToken,
            u128,
            Vec<u8>,
        ) = match &self.config.pool_kind {
            PoolKind::UniV2Router => {
                let router = hex_address(&self.config.router_address)?;
                match side {
                    OrderSide::Sell => {
                        let amount_in = decimal_to_units(quantity, base_token.decimals)?;
                        let min_out = apply_bps(
                            decimal_to_units(quantity * limit_price, quote_token.decimals)?,
                            slip_down,
                        );
                        let path = vec![
                            hex_address(&base_token.address)?,
                            hex_address(&quote_token.address)?,
                        ];
                        let data = encode_swap_exact_tokens_for_tokens(
                            amount_in,
                            min_out,
                            &path,
                            beneficiary,
                            deadline,
                        );
                        (router, router, base_token.clone(), amount_in, data)
                    }
                    OrderSide::Buy => {
                        let amount_out = decimal_to_units(quantity, base_token.decimals)?;
                        let max_in = apply_bps(
                            decimal_to_units(quantity * limit_price, quote_token.decimals)?,
                            slip_up,
                        );
                        let path = vec![
                            hex_address(&quote_token.address)?,
                            hex_address(&base_token.address)?,
                        ];
                        let data = encode_swap_tokens_for_exact_tokens(
                            amount_out,
                            max_in,
                            &path,
                            beneficiary,
                            deadline,
                        );
                        (router, router, quote_token.clone(), max_in, data)
                    }
                }
            }
            PoolKind::CurveStableSwap { pool_address } => {
                let pool = hex_address(pool_address)?;
                let base_idx = self.coin_index(&base_token)?;
                let quote_idx = self.coin_index(&quote_token)?;
                match side {
                    OrderSide::Sell => {
                        let dx = decimal_to_units(quantity, base_token.decimals)?;
                        let min_dy = apply_bps(
                            decimal_to_units(quantity * limit_price, quote_token.decimals)?,
                            slip_down,
                        );
                        let data = encode_curve_exchange(base_idx, quote_idx, dx, min_dy);
                        (pool, pool, base_token.clone(), dx, data)
                    }
                    OrderSide::Buy => {
                        // Curve `exchange` is exact-input only: spend the quote
                        // notional, require >= `quantity` base out.
                        let dx = decimal_to_units(quantity * limit_price, quote_token.decimals)?;
                        let min_dy =
                            apply_bps(decimal_to_units(quantity, base_token.decimals)?, slip_down);
                        let data = encode_curve_exchange(quote_idx, base_idx, dx, min_dy);
                        (pool, pool, quote_token.clone(), dx, data)
                    }
                }
            }
            PoolKind::UniswapV3 { fee, .. } => {
                // `router_address` must be the V3 SwapRouter for live swaps
                // (the read path uses the QuoterV2 in `pool_kind`).
                let router = hex_address(&self.config.router_address)?;
                let base_addr = hex_address(&base_token.address)?;
                let quote_addr = hex_address(&quote_token.address)?;
                match side {
                    OrderSide::Sell => {
                        let amount_in = decimal_to_units(quantity, base_token.decimals)?;
                        let min_out = apply_bps(
                            decimal_to_units(quantity * limit_price, quote_token.decimals)?,
                            slip_down,
                        );
                        let data = encode_univ3_exact_input_single(
                            base_addr,
                            quote_addr,
                            *fee,
                            beneficiary,
                            deadline,
                            amount_in,
                            min_out,
                        );
                        (router, router, base_token.clone(), amount_in, data)
                    }
                    OrderSide::Buy => {
                        let amount_out = decimal_to_units(quantity, base_token.decimals)?;
                        let max_in = apply_bps(
                            decimal_to_units(quantity * limit_price, quote_token.decimals)?,
                            slip_up,
                        );
                        let data = encode_univ3_exact_output_single(
                            quote_addr,
                            base_addr,
                            *fee,
                            beneficiary,
                            deadline,
                            amount_out,
                            max_in,
                        );
                        (router, router, quote_token.clone(), max_in, data)
                    }
                }
            }
        };

        // Direct custodial swaps need the wallet key. A keyless (non-custodial)
        // account fails fast here - its trades go through the atomic executor.
        let wallet_secret_key = self.require_secret_key()?;

        // Three independent JSON-RPC round trips on the order path. Issuing
        // them sequentially adds ~2 RPC RTTs of pure latency to every swap;
        // try_join lets them overlap on the same HTTP connection pool.
        let (nonce, gas_price, allowance) = tokio::try_join!(
            self.next_nonce(),
            self.gas_price(),
            self.erc20_allowance(&input_token, spender),
        )?;
        let mut raw_txs = Vec::new();
        let mut swap_nonce = nonce;
        if allowance < allowance_needed {
            let approval_tx = sign_legacy_transaction(
                wallet_secret_key,
                LegacyTransaction {
                    chain_id: self.config.chain_id,
                    nonce,
                    gas_price,
                    gas_limit: self.config.gas_limit as u128 / 2,
                    to: hex_address(&input_token.address)?,
                    value: 0,
                    data: encode_approve(spender, u128::MAX),
                },
            )?;
            raw_txs.push(approval_tx);
            swap_nonce += 1;
        }
        let raw_tx = sign_legacy_transaction(
            wallet_secret_key,
            LegacyTransaction {
                chain_id: self.config.chain_id,
                nonce: swap_nonce,
                gas_price,
                gas_limit: self.config.gas_limit as u128,
                to: call_to,
                value: 0,
                data,
            },
        )?;
        raw_txs.push(raw_tx.clone());
        let tx_hash = keccak_hex(&raw_tx);
        self.submit_protected_transactions(raw_txs).await?;

        // Block until the chain confirms the swap actually executed. A revert
        // or timeout returns Err, which the executor handles like any failed
        // leg (hedge the CEX side back / abort) - never a phantom fill.
        self.wait_for_receipt(&tx_hash).await?;

        Ok(OrderResponse {
            id: tx_hash,
            symbol: symbol.to_string(),
            side,
            quantity,
            filled_quantity: quantity,
            price: limit_price,
            // Confirmed on-chain (status 0x1) before we report the fill.
            status: OrderStatus::Filled,
            created_at: chrono::Utc::now(),
        })
    }

    async fn submit_protected_transactions(&self, raw_txs: Vec<Vec<u8>>) -> ExchangeResult<()> {
        match &self.config.mev_protection {
            MevProtection::FlashbotsBundle { relay_url, .. } => {
                let target_block_number = self.current_block_number().await? + 1;
                self.send_signed_bundle(relay_url, "eth_sendBundle", raw_txs, target_block_number)
                    .await
            }
            MevProtection::SignedBundleRelay {
                relay_url,
                send_bundle_method,
                ..
            } => {
                let target_block_number = self.current_block_number().await? + 1;
                self.send_signed_bundle(relay_url, send_bundle_method, raw_txs, target_block_number)
                    .await
            }
            MevProtection::PrivateTxRpc {
                rpc_url,
                send_transaction_method,
            } => {
                for raw_tx in raw_txs {
                    self.send_private_raw_transaction(rpc_url, send_transaction_method, raw_tx)
                        .await?;
                }
                Ok(())
            }
        }
    }

    async fn send_signed_bundle(
        &self,
        relay_url: &str,
        send_bundle_method: &str,
        raw_txs: Vec<Vec<u8>>,
        target_block_number: u128,
    ) -> ExchangeResult<()> {
        let body = json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": send_bundle_method,
            "params": [{
                "txs": raw_txs
                    .into_iter()
                    .map(|raw_tx| format!("0x{}", hex::encode(raw_tx)))
                    .collect::<Vec<_>>(),
                "blockNumber": format!("0x{:x}", target_block_number),
            }]
        });
        let body_text = body.to_string();
        let header_signature = flashbots_header_signature(
            self.mev_signer_key
                .as_ref()
                .ok_or("missing bundle relay signer key")?,
            self.mev_signer_address
                .ok_or("missing bundle relay signer address")?,
            body_text.as_bytes(),
        )?;

        let response: Value = self
            .client
            .post(relay_url)
            .header("Content-Type", "application/json")
            .header("X-Flashbots-Signature", header_signature)
            .body(body_text)
            .send()
            .await?
            .json()
            .await?;

        if let Some(error) = response.get("error") {
            return Err(format!("flashbots relay rejected bundle: {error}").into());
        }

        Ok(())
    }

    async fn send_private_raw_transaction(
        &self,
        rpc_url: &str,
        send_transaction_method: &str,
        raw_tx: Vec<u8>,
    ) -> ExchangeResult<()> {
        let response: Value = self
            .client
            .post(rpc_url)
            .json(&json!({
                "jsonrpc": "2.0",
                "id": 1,
                "method": send_transaction_method,
                "params": [format!("0x{}", hex::encode(raw_tx))],
            }))
            .send()
            .await?
            .json()
            .await?;

        if let Some(error) = response.get("error") {
            return Err(format!("private tx relay rejected transaction: {error}").into());
        }

        if response.get("result").is_none() {
            return Err("private tx relay returned no result".into());
        }

        Ok(())
    }
}

#[async_trait]
impl Exchange for OnChainDexExchange {
    fn get_type(&self) -> ExchangeType {
        self.exchange_type.clone()
    }

    async fn get_symbols(&self) -> ExchangeResult<Vec<String>> {
        Ok(self.config.supported_pairs.clone())
    }

    async fn get_market_data(&self, symbol: &str) -> ExchangeResult<MarketData> {
        let (base_token, quote_token) = self.parse_pair(symbol)?;
        let (bid_price, ask_price) = match &self.config.pool_kind {
            PoolKind::UniV2Router => self.univ2_bid_ask(&base_token, &quote_token).await?,
            PoolKind::CurveStableSwap { pool_address } => {
                self.curve_bid_ask(pool_address, &base_token, &quote_token)
                    .await?
            }
            PoolKind::UniswapV3 {
                quoter_address,
                fee,
            } => {
                self.univ3_bid_ask(quoter_address, *fee, &base_token, &quote_token)
                    .await?
            }
        };

        Ok(MarketData {
            symbol: symbol.to_string(),
            price: (bid_price + ask_price) / Decimal::from(2u32),
            bid_price,
            ask_price,
            // The configured nominal trade size stands in for top-of-book
            // depth; the maker/taker depth clamp uses it as the lean-on size.
            volume: self.config.quote_amount,
            timestamp: chrono::Utc::now(),
        })
    }

    /// Synthesize an L2-style depth ladder from the AMM bonding curve so the
    /// shadow (paper) and backtest fill simulators model real price impact
    /// instead of filling the whole order at the marginal 1-unit price. This
    /// is the method that closes the DEX paper-trading honesty gap: without
    /// it the shadow layer falls back to a single top-of-book level and every
    /// swap fills with zero slippage regardless of size - the lie that makes
    /// AMM paper results look profitable and then bleed on-chain.
    ///
    /// Each side is sampled at a geometric ladder of cumulative sizes centred
    /// on the configured nominal trade size. A level's price is the *marginal*
    /// rate of its tranche (`delta quote / delta base`) and its quantity the tranche's
    /// base size, so walking the levels with `simulate_taker_fill` reproduces
    /// the curve's VWAP - exact at the sampled sizes, piecewise-linear between.
    /// A taker SELL eats the bids (rate worsens downward as size grows); a
    /// taker BUY eats the asks (rate worsens upward). That widening *is* the
    /// price impact. Both sides use only exact-input quotes (`amount_out`),
    /// which every pool kind supports, so V2/V3/Curve all work. `depth` is
    /// advisory - AMM liquidity is continuous, not a discrete book.
    fn supports_order_book(&self) -> bool {
        true
    }

    async fn get_order_book(&self, symbol: &str, _depth: u32) -> ExchangeResult<OrderBookData> {
        let (base, quote) = self.parse_pair(symbol)?;

        // Cumulative base sizes to sample, as fractions/multiples of the
        // nominal trade size - a quarter of nominal up to 8x, so realistic arb
        // sizes land on or between sampled points (VWAP is exact on a point).
        let nominal = if self.config.quote_amount > Decimal::ZERO {
            self.config.quote_amount
        } else {
            Decimal::ONE
        };
        const LADDER: [(i64, i64); 6] = [(1, 4), (1, 2), (1, 1), (2, 1), (4, 1), (8, 1)];
        let cum_base: Vec<Decimal> = LADDER
            .iter()
            .map(|(num, den)| nominal * Decimal::from(*num) / Decimal::from(*den))
            .collect();

        // BID side: a taker SELL of s base receives amount_out(base->quote). amm_levels
        // diffs the cumulative samples into per-tranche marginal rates. The rate falls
        // as s grows, so bids come out descending as simulate_taker_fill expects.
        //
        // The rungs are independent quotes, so they go out together, each on
        // its own endpoint - see `RPC_START_SLOT`. Sequentially this side
        // alone cost six round trips, paid twice per pair (the ladder is
        // rebuilt once the real trade size is known) on every venue in a plan.
        let (base, quote) = (&base, &quote);
        let bid_quotes = futures_util::future::join_all(cum_base.iter().enumerate().map(
            |(slot, &s)| async move {
                let quote_out = with_rpc_slot(slot, self.amount_out(base, quote, s)).await?;
                Ok::<_, Box<dyn std::error::Error + Send + Sync>>((s, quote_out))
            },
        ))
        .await;
        let bid_samples: Vec<(Decimal, Decimal)> =
            bid_quotes.into_iter().collect::<Result<_, _>>()?;
        let bids = amm_levels(&bid_samples);
        if bids.is_empty() {
            // No liquidity quotable at any sampled size - surface as an error
            // so the adapter falls back to top-of-book rather than serving an
            // empty (always-misses) book.
            return Err(format!(
                "{}: AMM returned no quotable depth for {symbol}",
                self.dex_name
            )
            .into());
        }

        // ASK side: a taker BUY pays quote for base. AMMs price by exact-input, so
        // sample by spending increasing quote notionals. Size the inputs from the best
        // bid rate so the ask ladder covers comparable base sizes.
        let spot = bids[0].0;
        // Samples are (cum_base_out, cum_quote_in), the same shape as the bid side.
        // base_out grows sublinearly in quote_in, so the marginal rate rises and asks
        // come out ascending.
        let ask_quotes = futures_util::future::join_all(cum_base.iter().enumerate().map(
            |(slot, &s)| async move {
                let quote_in = s * spot;
                let base_out = with_rpc_slot(slot, self.amount_out(quote, base, quote_in)).await?;
                Ok::<_, Box<dyn std::error::Error + Send + Sync>>((base_out, quote_in))
            },
        ))
        .await;
        let ask_samples: Vec<(Decimal, Decimal)> =
            ask_quotes.into_iter().collect::<Result<_, _>>()?;
        let asks = amm_levels(&ask_samples);

        Ok(OrderBookData {
            symbol: symbol.to_string(),
            bids,
            asks,
        })
    }

    async fn place_order(&self, order: OrderRequest) -> ExchangeResult<OrderResponse> {
        self.submit_private_swap(
            &order.symbol,
            order.side,
            order.quantity,
            order.price.unwrap_or_default(),
        )
        .await
    }

    async fn place_order_fast(&self, order: OrderRequest) -> ExchangeResult<OrderResponse> {
        self.place_order(order).await
    }

    async fn cancel_order(&self, _symbol: &str, _order_id: &str) -> ExchangeResult<()> {
        Err("private Flashbots swaps cannot be canceled after submission".into())
    }

    async fn get_order(&self, symbol: &str, order_id: &str) -> ExchangeResult<OrderResponse> {
        Err(format!(
            "order lookup is not implemented for {} private tx {} on {}",
            symbol, order_id, self.dex_name
        )
        .into())
    }

    async fn get_balances(&self) -> ExchangeResult<Vec<AccountBalance>> {
        // Keyless (non-custodial) account: no wallet to report balances for -
        // the user's funds live in their own wallet, not here.
        let wallet_address = match self.wallet_address {
            Some(address) => address,
            None => return Ok(Vec::new()),
        };
        let mut balances = Vec::with_capacity(self.config.tokens.len() + 1);
        let native_balance = self.eth_get_balance(wallet_address).await?;
        balances.push(AccountBalance {
            asset: "NATIVE".to_string(),
            free: units_to_decimal(native_balance, 18)?,
            locked: Decimal::ZERO,
        });

        for token in &self.config.tokens {
            let balance = self.erc20_balance_of(token).await?;
            balances.push(AccountBalance {
                asset: token.symbol.clone(),
                free: units_to_decimal(balance, token.decimals)?,
                locked: Decimal::ZERO,
            });
        }

        Ok(balances)
    }

    async fn get_positions(&self) -> ExchangeResult<Vec<Position>> {
        Ok(vec![])
    }

    async fn set_leverage(&self, _symbol: &str, _leverage: u32) -> ExchangeResult<()> {
        Err(format!("{} is spot-only", self.dex_name).into())
    }

    async fn get_klines(
        &self,
        _symbol: &str,
        _interval: &str,
        _limit: Option<u32>,
    ) -> ExchangeResult<Vec<Kline>> {
        Err(format!(
            "{} does not expose kline history through this adapter",
            self.dex_name
        )
        .into())
    }

    async fn start_kline_websocket(
        &self,
        _symbol: &str,
        _timeframe: &str,
        bot_id: Uuid,
        _signal_sender: broadcast::Sender<WebSocketSignal>,
    ) -> ExchangeResult<()> {
        Err(format!(
            "{} does not provide websocket klines through this adapter for bot {}",
            self.dex_name, bot_id
        )
        .into())
    }

    async fn stop_kline_websocket(&self, _bot_id: Uuid) -> ExchangeResult<()> {
        Ok(())
    }
}

/// Render a transport failure so it names *what went wrong*, not just what was
/// being attempted.
///
/// `reqwest::Error`'s `Display` prints only "error sending request for url
/// (...)": a DNS failure, a breached connect timeout, a breached read timeout
/// and a TLS handshake reset all render as the same string, because the cause
/// lives in the source chain and reqwest 0.12 does not walk it. That one
/// indistinguishable line is exactly what an operator is shown when a venue
/// reports itself unquotable, next to advice to "check that RPC is reachable" -
/// so a slow node and an unroutable one send them looking in the same place,
/// and a healthy endpoint takes the blame for whichever fault actually
/// occurred. Walking the chain is the difference between a report that can be
/// acted on and one that can only be retried.
fn transport_failure(error: &reqwest::Error) -> String {
    let label = if error.is_timeout() {
        "timed out"
    } else if error.is_connect() {
        "connect failed"
    } else if error.is_decode() {
        "malformed response body"
    } else if error.is_redirect() {
        "too many redirects"
    } else {
        "request failed"
    };

    // reqwest's own `Display` adds only the URL, and `rpc_failure` has already
    // tagged the host onto this line - so keep the causes and drop the repeat.
    let mut causes: Vec<String> = Vec::new();
    let mut source = std::error::Error::source(error);
    while let Some(cause) = source {
        let text = cause.to_string();
        if !text.is_empty() && !causes.iter().any(|seen| seen == &text) {
            causes.push(text);
        }
        source = cause.source();
    }

    if causes.is_empty() {
        format!("{label}: {error}")
    } else {
        format!("{label}: {}", causes.join(": "))
    }
}

/// One candidate's failure, tagged with the host so a multi-endpoint report
/// reads as "who failed and why" rather than one anonymous error string.
fn rpc_failure(url: &str, reason: &str) -> String {
    let host = url
        .split("://")
        .nth(1)
        .and_then(|rest| rest.split('/').next())
        .unwrap_or(url);
    format!("{host}: {reason}")
}

/// Whether a JSON-RPC error object describes the *endpoint* declining to serve
/// this request rather than a verdict on the request itself.
///
/// The distinction decides whether failover continues, and the two ways of
/// being wrong do not cost the same. Wrong in the permissive direction, a
/// genuine revert is retried against every endpoint in the pool: bounded
/// latency, spent on an answer that cannot change. Wrong in the strict
/// direction, one provider's refusal *stops* the walk while healthy providers
/// sit untried behind it, and the operator is told the pool did not answer -
/// which reads as a misconfigured venue. That is a wrong answer to the one
/// question this path exists to answer, so the asymmetry decides the default.
///
/// Hence: **call-level verdicts are the allow-list, and everything else is an
/// endpoint fault.** The previous shape was the other way round - a list of
/// refusal phrases, defaulting to "the call is bad" - and it could not be kept
/// current, because providers keep inventing wording and codes for the same
/// sentence. 1rpc.io answers `-32001` with "You've reached the usage limit for
/// your current plan"; zan.top answers `-32001` with "cu limit exceeded";
/// Tatum answers `-16401` with "available for paid plans only". None of those
/// matched, so a chain with one exhausted endpoint reported itself unquotable
/// while five working endpoints went unasked.
///
/// What *is* enumerable is the other side. A revert, an out-of-gas, a bad
/// nonce and a malformed request are things every node on earth would say
/// identically, because they are properties of the call.
fn is_endpoint_fault(error: &Value) -> bool {
    let message = error
        .get("message")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_ascii_lowercase();

    // Matched on wording first, because providers scatter these across codes:
    // a revert arrives as Geth's `3` on some nodes and the generic `-32000` on
    // others, and `-32000` is also the code half the pool uses for its own
    // faults.
    const CALL_VERDICT_PHRASES: &[&str] = &[
        "revert",
        "out of gas",
        "gas required exceeds",
        "intrinsic gas too low",
        "insufficient funds",
        "invalid opcode",
        "stack underflow",
        "nonce too low",
        "already known",
        "underpriced",
    ];
    if CALL_VERDICT_PHRASES
        .iter()
        .any(|phrase| message.contains(phrase))
    {
        return false;
    }

    match error.get("code").and_then(Value::as_i64) {
        // Geth's dedicated execution-reverted code, for the reverts that carry
        // only ABI-encoded `data` and no prose for the list above to match.
        Some(3) => false,
        // The standard JSON-RPC client errors say the *request* is malformed.
        // A different node would reject it the same way, and retrying a
        // request we built wrong hides our own bug behind a slow failover.
        Some(-32700) | Some(-32600) | Some(-32602) => false,
        // Everything else - including every code a provider invented for
        // "you are out of credit" - is worth asking someone else.
        _ => true,
    }
}

fn mev_signer_from_config(
    config: &OnChainConfig,
) -> ExchangeResult<(Option<SecretKey>, Option<[u8; 20]>)> {
    match &config.mev_protection {
        MevProtection::FlashbotsBundle {
            signer_private_key, ..
        } => {
            let signer_private_key = signer_private_key
                .as_deref()
                .or(config.wallet_private_key.as_deref())
                .ok_or("FlashbotsBundle MEV protection needs a signer key (set it explicitly or provide wallet_private_key)")?;
            let secret_key = parse_secret_key(signer_private_key)?;
            let address = secret_key_to_address(&secret_key);
            Ok((Some(secret_key), Some(address)))
        }
        MevProtection::SignedBundleRelay {
            signer_private_key, ..
        } => {
            let secret_key = parse_secret_key(signer_private_key)?;
            let address = secret_key_to_address(&secret_key);
            Ok((Some(secret_key), Some(address)))
        }
        MevProtection::PrivateTxRpc { .. } => Ok((None, None)),
    }
}

#[derive(Debug, Clone)]
pub(crate) struct LegacyTransaction {
    pub(crate) chain_id: u64,
    pub(crate) nonce: u128,
    pub(crate) gas_price: u128,
    pub(crate) gas_limit: u128,
    pub(crate) to: [u8; 20],
    pub(crate) value: u128,
    pub(crate) data: Vec<u8>,
}

pub(crate) fn sign_legacy_transaction(
    secret_key: &SecretKey,
    tx: LegacyTransaction,
) -> ExchangeResult<Vec<u8>> {
    let mut signing_stream = RlpStream::new_list(9);
    append_u128(&mut signing_stream, tx.nonce);
    append_u128(&mut signing_stream, tx.gas_price);
    append_u128(&mut signing_stream, tx.gas_limit);
    signing_stream.append(&tx.to.as_slice());
    append_u128(&mut signing_stream, tx.value);
    signing_stream.append(&tx.data.as_slice());
    append_u64(&mut signing_stream, tx.chain_id);
    signing_stream.append(&Vec::<u8>::new());
    signing_stream.append(&Vec::<u8>::new());

    let signing_payload = signing_stream.out().to_vec();
    let message_hash = keccak(&signing_payload);
    let (recovery_id, signature_bytes) = sign_hash(secret_key, &message_hash)?;

    let mut signed_stream = RlpStream::new_list(9);
    append_u128(&mut signed_stream, tx.nonce);
    append_u128(&mut signed_stream, tx.gas_price);
    append_u128(&mut signed_stream, tx.gas_limit);
    signed_stream.append(&tx.to.as_slice());
    append_u128(&mut signed_stream, tx.value);
    signed_stream.append(&tx.data.as_slice());
    append_u64(
        &mut signed_stream,
        tx.chain_id * 2 + 35 + u64::from(recovery_id),
    );
    signed_stream.append(&trim_numeric_bytes(&signature_bytes[..32]));
    signed_stream.append(&trim_numeric_bytes(&signature_bytes[32..]));
    Ok(signed_stream.out().to_vec())
}

pub(crate) fn flashbots_header_signature(
    secret_key: &SecretKey,
    signer_address: [u8; 20],
    body: &[u8],
) -> ExchangeResult<String> {
    let body_hash = keccak(body);
    let mut prefixed_message = Vec::with_capacity(60);
    prefixed_message.extend_from_slice(b"\x19Ethereum Signed Message:\n32");
    prefixed_message.extend_from_slice(&body_hash);
    let header_hash = keccak(&prefixed_message);
    let (recovery_id, signature_bytes) = sign_hash(secret_key, &header_hash)?;
    let mut signature = Vec::with_capacity(65);
    signature.extend_from_slice(&signature_bytes);
    signature.push(recovery_id + 27);
    Ok(format!(
        "{}:0x{}",
        to_prefixed_hex(&signer_address),
        hex::encode(signature)
    ))
}

fn sign_hash(secret_key: &SecretKey, hash: &[u8; 32]) -> ExchangeResult<(u8, [u8; 64])> {
    let secp = Secp256k1::new();
    let message = Message::from_digest(*hash);
    let signature: RecoverableSignature = secp.sign_ecdsa_recoverable(message, secret_key);
    let (recovery_id, bytes) = signature.serialize_compact();
    let recovery_id: i32 = recovery_id.into();
    Ok((recovery_id as u8, bytes))
}

pub(crate) fn secret_key_to_address(secret_key: &SecretKey) -> [u8; 20] {
    let secp = Secp256k1::new();
    let public_key = PublicKey::from_secret_key(&secp, secret_key);
    let serialized = public_key.serialize_uncompressed();
    let hash = keccak(&serialized[1..]);
    let mut address = [0u8; 20];
    address.copy_from_slice(&hash[12..]);
    address
}

pub(crate) fn parse_secret_key(value: &str) -> ExchangeResult<SecretKey> {
    let bytes = hex_to_bytes(value)?;
    let bytes: [u8; 32] = bytes
        .try_into()
        .map_err(|_| "private key must be exactly 32 bytes")?;
    SecretKey::from_byte_array(bytes).map_err(|error| error.into())
}

fn encode_amount_path_call(selector: [u8; 4], amount: u128, path: &[[u8; 20]]) -> Vec<u8> {
    let mut data = Vec::new();
    data.extend_from_slice(&selector);
    data.extend_from_slice(&encode_uint256_word(amount));
    data.extend_from_slice(&encode_uint256_word(64));
    data.extend_from_slice(&encode_uint256_word(path.len() as u128));
    for address in path {
        data.extend_from_slice(&encode_address_word(*address));
    }
    data
}

fn encode_swap_exact_tokens_for_tokens(
    amount_in: u128,
    amount_out_min: u128,
    path: &[[u8; 20]],
    to: [u8; 20],
    deadline: u128,
) -> Vec<u8> {
    encode_swap_call(
        ROUTER_SWAP_EXACT_TOKENS_FOR_TOKENS_SELECTOR,
        &[amount_in, amount_out_min],
        path,
        to,
        deadline,
    )
}

fn encode_swap_tokens_for_exact_tokens(
    amount_out: u128,
    amount_in_max: u128,
    path: &[[u8; 20]],
    to: [u8; 20],
    deadline: u128,
) -> Vec<u8> {
    encode_swap_call(
        ROUTER_SWAP_TOKENS_FOR_EXACT_TOKENS_SELECTOR,
        &[amount_out, amount_in_max],
        path,
        to,
        deadline,
    )
}

fn encode_swap_call(
    selector: [u8; 4],
    first_words: &[u128],
    path: &[[u8; 20]],
    to: [u8; 20],
    deadline: u128,
) -> Vec<u8> {
    let static_words = first_words.len() + 3;
    let mut data = Vec::new();
    data.extend_from_slice(&selector);
    for word in first_words {
        data.extend_from_slice(&encode_uint256_word(*word));
    }
    data.extend_from_slice(&encode_uint256_word((static_words * 32) as u128));
    data.extend_from_slice(&encode_address_word(to));
    data.extend_from_slice(&encode_uint256_word(deadline));
    data.extend_from_slice(&encode_uint256_word(path.len() as u128));
    for address in path {
        data.extend_from_slice(&encode_address_word(*address));
    }
    data
}

pub(crate) fn encode_approve(spender: [u8; 20], amount: u128) -> Vec<u8> {
    let mut data = Vec::with_capacity(68);
    data.extend_from_slice(&ERC20_APPROVE_SELECTOR);
    data.extend_from_slice(&encode_address_word(spender));
    data.extend_from_slice(&encode_uint256_word(amount));
    data
}

/// The 4-byte function selector = first 4 bytes of keccak256(signature).
/// Computed rather than hardcoded so a new method can't ship with a wrong
/// selector.
pub(crate) fn selector(signature: &str) -> [u8; 4] {
    let hash = keccak(signature.as_bytes());
    [hash[0], hash[1], hash[2], hash[3]]
}

/// Curve StableSwap `exchange(int128 i, int128 j, uint256 dx, uint256 min_dy)`.
/// Coin indices are small and non-negative, so the uint256 encoding matches the
/// int128 two's-complement representation. Output goes to `msg.sender` (the
/// bot's wallet). The caller must have approved the *pool* to spend `dx`.
fn encode_curve_exchange(i: u128, j: u128, dx: u128, min_dy: u128) -> Vec<u8> {
    let mut data = Vec::with_capacity(4 + 128);
    data.extend_from_slice(&selector("exchange(int128,int128,uint256,uint256)"));
    data.extend_from_slice(&encode_uint256_word(i));
    data.extend_from_slice(&encode_uint256_word(j));
    data.extend_from_slice(&encode_uint256_word(dx));
    data.extend_from_slice(&encode_uint256_word(min_dy));
    data
}

/// Uniswap V3 SwapRouter `exactInputSingle(ExactInputSingleParams)`. The struct
/// is all-static so its members encode inline after the selector. Order:
/// (tokenIn, tokenOut, fee, recipient, deadline, amountIn, amountOutMinimum,
/// sqrtPriceLimitX96).
#[allow(clippy::too_many_arguments)]
fn encode_univ3_exact_input_single(
    token_in: [u8; 20],
    token_out: [u8; 20],
    fee: u32,
    recipient: [u8; 20],
    deadline: u128,
    amount_in: u128,
    amount_out_min: u128,
) -> Vec<u8> {
    let mut data = Vec::with_capacity(4 + 256);
    data.extend_from_slice(&selector(
        "exactInputSingle((address,address,uint24,address,uint256,uint256,uint256,uint160))",
    ));
    data.extend_from_slice(&encode_address_word(token_in));
    data.extend_from_slice(&encode_address_word(token_out));
    data.extend_from_slice(&encode_uint256_word(fee as u128));
    data.extend_from_slice(&encode_address_word(recipient));
    data.extend_from_slice(&encode_uint256_word(deadline));
    data.extend_from_slice(&encode_uint256_word(amount_in));
    data.extend_from_slice(&encode_uint256_word(amount_out_min));
    data.extend_from_slice(&encode_uint256_word(0)); // sqrtPriceLimitX96 = no limit
    data
}

/// Uniswap V3 SwapRouter `exactOutputSingle(ExactOutputSingleParams)`. Order:
/// (tokenIn, tokenOut, fee, recipient, deadline, amountOut, amountInMaximum,
/// sqrtPriceLimitX96).
#[allow(clippy::too_many_arguments)]
fn encode_univ3_exact_output_single(
    token_in: [u8; 20],
    token_out: [u8; 20],
    fee: u32,
    recipient: [u8; 20],
    deadline: u128,
    amount_out: u128,
    amount_in_max: u128,
) -> Vec<u8> {
    let mut data = Vec::with_capacity(4 + 256);
    data.extend_from_slice(&selector(
        "exactOutputSingle((address,address,uint24,address,uint256,uint256,uint256,uint160))",
    ));
    data.extend_from_slice(&encode_address_word(token_in));
    data.extend_from_slice(&encode_address_word(token_out));
    data.extend_from_slice(&encode_uint256_word(fee as u128));
    data.extend_from_slice(&encode_address_word(recipient));
    data.extend_from_slice(&encode_uint256_word(deadline));
    data.extend_from_slice(&encode_uint256_word(amount_out));
    data.extend_from_slice(&encode_uint256_word(amount_in_max));
    data.extend_from_slice(&encode_uint256_word(0)); // sqrtPriceLimitX96 = no limit
    data
}

/// Last element of a router's returned `uint256[] amounts`.
///
/// Correct for `getAmountsOut(amountIn, path)`, where `amounts[0]` echoes the
/// input and the **last** element is the output being asked about.
fn decode_last_uint256(value: &str) -> ExchangeResult<u128> {
    let (bytes, len) = decode_amount_array(value)?;
    let start = 64 + (len - 1) * 32;
    decode_u128_word(&bytes[start..start + 32])
}

/// First element of a router's returned `uint256[] amounts`.
///
/// Required for `getAmountsIn(amountOut, path)`, whose array runs the other
/// way: `amounts[0]` is the input you must pay and the last element merely
/// echoes the `amountOut` you asked for.
///
/// Reading the last element for *both* calls - which is what this adapter did -
/// made `getAmountsIn` return its own argument. Every Uniswap-V2 venue's ask
/// was therefore not a price at all but `1 base unit` re-scaled by the quote
/// token's decimals: ~1.0 when both sides share decimals, and ~10^12 for a
/// WETH/USDC pair. The bid was fine, so the venue looked alive and quoted a
/// plausible mid, while the ask was nonsense - which is exactly the shape of
/// error that produces enormous phantom spreads on one side and none on the
/// other.
fn decode_first_uint256(value: &str) -> ExchangeResult<u128> {
    let (bytes, _len) = decode_amount_array(value)?;
    decode_u128_word(&bytes[64..96])
}

/// Shared preamble for the two accessors above: validate an ABI-encoded
/// `uint256[]` return and hand back its bytes and length.
fn decode_amount_array(value: &str) -> ExchangeResult<(Vec<u8>, usize)> {
    let bytes = hex_to_bytes(value)?;
    if bytes.len() < 96 {
        return Err("router response too short".into());
    }
    let len = decode_usize_word(&bytes[32..64])?;
    if len == 0 {
        return Err("router returned empty amount array".into());
    }
    if bytes.len() < 64 + len * 32 {
        return Err("router amount array shorter than its declared length".into());
    }
    Ok((bytes, len))
}

fn decode_uint256(value: &str) -> ExchangeResult<u128> {
    decode_u128_word(&hex_to_bytes(value)?)
}

fn decode_usize_word(word: &[u8]) -> ExchangeResult<usize> {
    Ok(decode_u128_word(word)? as usize)
}

fn decode_u128_word(word: &[u8]) -> ExchangeResult<u128> {
    if word.len() < 32 {
        return Err("word shorter than 32 bytes".into());
    }
    let mut out = [0u8; 16];
    out.copy_from_slice(&word[16..32]);
    Ok(u128::from_be_bytes(out))
}

/// Diff cumulative AMM samples into per-tranche order-book levels.
///
/// `cum` is `(cumulative_base, cumulative_quote)` sampled at increasing base
/// sizes (sorted best-first by construction of the size ladder). Each output
/// level is `(price = delta quote / delta base, base_qty = delta base)` - the marginal rate
/// of that tranche. Tranches that add no base or no quote (illiquid / rounded
/// flat / non-monotonic) are dropped so the book never carries a zero or
/// negative level. The level prices inherit the curve's monotonicity: walking
/// them with `simulate_taker_fill` reproduces `cumulative_quote / size`
/// exactly at each sampled size, with a piecewise-linear VWAP in between.
fn amm_levels(cum: &[(Decimal, Decimal)]) -> Vec<(Decimal, Decimal)> {
    let mut levels = Vec::with_capacity(cum.len());
    let mut prev_base = Decimal::ZERO;
    let mut prev_quote = Decimal::ZERO;
    for &(cum_base, cum_quote) in cum {
        let d_base = cum_base - prev_base;
        let d_quote = cum_quote - prev_quote;
        if d_base > Decimal::ZERO && d_quote > Decimal::ZERO {
            levels.push((d_quote / d_base, d_base));
        }
        prev_base = cum_base;
        prev_quote = cum_quote;
    }
    levels
}

pub(crate) fn decimal_to_units(value: Decimal, decimals: u8) -> ExchangeResult<u128> {
    let factor = Decimal::from_u128(10u128.pow(decimals as u32)).ok_or("invalid decimals")?;
    (value * factor)
        .round_dp(0)
        .to_u128()
        .ok_or_else(|| format!("failed to convert {value} to on-chain units").into())
}

fn units_to_decimal(value: u128, decimals: u8) -> ExchangeResult<Decimal> {
    let numerator = Decimal::from_u128(value).ok_or("value too large for decimal")?;
    let denominator = Decimal::from_u128(10u128.pow(decimals as u32)).ok_or("invalid decimals")?;
    Ok(numerator / denominator)
}

fn apply_bps(value: u128, bps: u32) -> u128 {
    value.saturating_mul(bps as u128) / 10_000
}

pub(crate) fn parse_hex_u128(value: &str) -> ExchangeResult<u128> {
    u128::from_str_radix(value.trim_start_matches("0x"), 16).map_err(|error| error.into())
}

pub(crate) fn encode_uint256_word(value: u128) -> [u8; 32] {
    let mut word = [0u8; 32];
    word[16..].copy_from_slice(&value.to_be_bytes());
    word
}

pub(crate) fn encode_address_word(address: [u8; 20]) -> [u8; 32] {
    let mut word = [0u8; 32];
    word[12..].copy_from_slice(&address);
    word
}

fn append_u128(stream: &mut RlpStream, value: u128) {
    stream.append(&trim_numeric_bytes(&value.to_be_bytes()));
}

fn append_u64(stream: &mut RlpStream, value: u64) {
    stream.append(&trim_numeric_bytes(&value.to_be_bytes()));
}

fn trim_numeric_bytes(bytes: &[u8]) -> Vec<u8> {
    match bytes.iter().position(|byte| *byte != 0) {
        Some(index) => bytes[index..].to_vec(),
        None => Vec::new(),
    }
}

pub(crate) fn hex_address(value: &str) -> ExchangeResult<[u8; 20]> {
    let bytes = hex_to_bytes(value)?;
    if bytes.len() != 20 {
        return Err(format!("expected 20-byte address, got {}", bytes.len()).into());
    }
    let mut address = [0u8; 20];
    address.copy_from_slice(&bytes);
    Ok(address)
}

pub(crate) fn hex_to_bytes(value: &str) -> ExchangeResult<Vec<u8>> {
    let trimmed = value.trim();
    let trimmed = trimmed.strip_prefix("0x").unwrap_or(trimmed);
    hex::decode(trimmed).map_err(|error| error.into())
}

fn normalize_token_symbol(value: &str) -> String {
    value.trim().to_ascii_uppercase()
}

pub(crate) fn to_prefixed_hex(address: &[u8; 20]) -> String {
    format!("0x{}", hex::encode(address))
}

pub(crate) fn keccak(bytes: &[u8]) -> [u8; 32] {
    let mut hasher = Keccak256::new();
    hasher.update(bytes);
    hasher.finalize().into()
}

pub(crate) fn keccak_hex(bytes: &[u8]) -> String {
    format!("0x{}", hex::encode(keccak(bytes)))
}

#[cfg(test)]
mod swap_encoding_tests {
    use super::*;

    #[test]
    fn selector_matches_known_function_selectors() {
        // Validate the keccak-based selector helper against the project's own
        // hardcoded constants (proves keccak is correct), then against the
        // canonical Curve / Uniswap-V3 selectors used by the live encoders.
        assert_eq!(selector("approve(address,uint256)"), ERC20_APPROVE_SELECTOR);
        assert_eq!(
            selector("get_dy(int128,int128,uint256)"),
            CURVE_GET_DY_SELECTOR
        );
        // Curve exchange(int128,int128,uint256,uint256) = 0x3df02124
        assert_eq!(
            selector("exchange(int128,int128,uint256,uint256)"),
            [0x3d, 0xf0, 0x21, 0x24]
        );
        // Uniswap V3 SwapRouter exactInputSingle = 0x414bf389
        assert_eq!(
            selector(
                "exactInputSingle((address,address,uint24,address,uint256,uint256,uint256,uint160))"
            ),
            [0x41, 0x4b, 0xf3, 0x89]
        );
        // Uniswap V3 SwapRouter exactOutputSingle = 0xdb3e2198
        assert_eq!(
            selector(
                "exactOutputSingle((address,address,uint24,address,uint256,uint256,uint256,uint160))"
            ),
            [0xdb, 0x3e, 0x21, 0x98]
        );
    }

    #[test]
    fn curve_exchange_calldata_layout() {
        // selector(4) + 4 static words(32 each) = 132 bytes.
        let data = encode_curve_exchange(1, 0, 1_000_000, 999_000);
        assert_eq!(data.len(), 4 + 4 * 32);
        assert_eq!(&data[0..4], &[0x3d, 0xf0, 0x21, 0x24]);
        // i = 1 in the first word (last byte).
        assert_eq!(data[4 + 31], 1);
        // j = 0 in the second word.
        assert_eq!(data[4 + 63], 0);
    }

    #[test]
    fn univ3_exact_input_calldata_layout() {
        // selector(4) + 8 static words(32 each) = 260 bytes.
        let data = encode_univ3_exact_input_single(
            [0x11; 20], [0x22; 20], 500, [0x33; 20], 123, 1_000, 990,
        );
        assert_eq!(data.len(), 4 + 8 * 32);
        assert_eq!(&data[0..4], &[0x41, 0x4b, 0xf3, 0x89]);
        // fee (uint24=500) sits in the 3rd word's last bytes.
        let fee_word = &data[4 + 64..4 + 96];
        assert_eq!(
            u32::from_be_bytes([fee_word[28], fee_word[29], fee_word[30], fee_word[31]]),
            500
        );
    }
}

#[cfg(test)]
mod router_decode_tests {
    use super::*;

    /// ABI-encode a `uint256[]` return value: offset word, length word, then
    /// the elements.
    fn encode_amounts(values: &[u128]) -> String {
        let mut out = String::from("0x");
        out.push_str(&format!("{:064x}", 32)); // offset to the array
        out.push_str(&format!("{:064x}", values.len()));
        for value in values {
            out.push_str(&format!("{value:064x}"));
        }
        out
    }

    #[test]
    fn get_amounts_out_reads_the_output_at_the_end() {
        // getAmountsOut(1 WETH, [WETH, USDC]) -> [1e18 in, 2500e6 out].
        let encoded = encode_amounts(&[1_000_000_000_000_000_000, 2_500_000_000]);
        assert_eq!(decode_last_uint256(&encoded).unwrap(), 2_500_000_000);
    }

    #[test]
    fn get_amounts_in_reads_the_input_at_the_start() {
        // getAmountsIn(1 WETH, [USDC, WETH]) -> [2510e6 in, 1e18 out]. The
        // answer is what you must PAY, which is the first element; the last is
        // just the amount we asked for handed back to us.
        let encoded = encode_amounts(&[2_510_000_000, 1_000_000_000_000_000_000]);
        assert_eq!(decode_first_uint256(&encoded).unwrap(), 2_510_000_000);
        // The regression: reading the last element returned the argument, so
        // the "ask" was 1 base unit re-scaled by the quote's decimals rather
        // than a price at all.
        assert_eq!(
            decode_last_uint256(&encoded).unwrap(),
            1_000_000_000_000_000_000,
            "guard: this is the wrong end for getAmountsIn"
        );
    }

    #[test]
    fn a_multi_hop_route_still_resolves_both_ends() {
        // [in, mid, out] - a path routed through an intermediate token.
        let encoded = encode_amounts(&[111, 222, 333]);
        assert_eq!(decode_first_uint256(&encoded).unwrap(), 111);
        assert_eq!(decode_last_uint256(&encoded).unwrap(), 333);
    }

    #[test]
    fn a_truncated_array_is_an_error_not_a_silent_zero() {
        // Declares three elements but carries one. Reading past it would
        // produce a zero price, which downstream reads as a free swap.
        let mut encoded = String::from("0x");
        encoded.push_str(&format!("{:064x}", 32));
        encoded.push_str(&format!("{:064x}", 3));
        encoded.push_str(&format!("{:064x}", 111));
        assert!(decode_last_uint256(&encoded).is_err());
        assert!(decode_first_uint256(&encoded).is_err());
    }

    #[test]
    fn an_empty_array_is_an_error() {
        let encoded = encode_amounts(&[]);
        assert!(decode_first_uint256(&encoded).is_err());
        assert!(decode_last_uint256(&encoded).is_err());
    }
}

#[cfg(test)]
mod rpc_failover_tests {
    use super::*;

    /// A revert is the *call* being wrong. Retrying it against every endpoint
    /// in the pool just multiplies latency for an answer that cannot change,
    /// so it must stop failover dead - under either code providers use for it.
    #[test]
    fn revert_is_not_an_endpoint_fault() {
        for code in [3, -32000] {
            let error = json!({"code": code, "message": "execution reverted: SPL"});
            assert!(
                !is_endpoint_fault(&error),
                "revert under code {code} should not trigger failover"
            );
        }
        assert!(!is_endpoint_fault(
            &json!({"code": 3, "message": "out of gas"})
        ));
    }

    /// The failure that started this: a provider refusing to serve us. Another
    /// provider genuinely can answer, so these must keep failover going.
    #[test]
    fn provider_refusals_are_endpoint_faults() {
        let refusals = [
            json!({"code": -32005, "message": "limit exceeded"}),
            json!({"code": -32051, "message": "API key disabled, reason: tenant disabled"}),
            json!({"code": -32603, "message": "internal error"}),
            json!({"code": -32601, "message": "the method eth_call is not available"}),
            json!({"code": -32000, "message": "You reached Public endpoint rate limit"}),
            json!({"code": -32000, "message": "Unauthorized: You must authenticate with an API key"}),
        ];
        for error in refusals {
            assert!(is_endpoint_fault(&error), "{error} should trigger failover");
        }
    }

    /// The exact strings that broke this in production. Every one of these was
    /// classified as a call verdict by the old phrase list, so failover stopped
    /// on the first exhausted endpoint and the venue reported itself dead with
    /// most of its pool never asked.
    #[test]
    fn quota_messages_no_phrase_list_predicted_still_fail_over() {
        let refusals = [
            // 1rpc.io, verbatim - note it says "usage limit" and "upgrade
            // here", so "rate limit"/"exceeded"/"upgrade to" all missed it.
            json!({"code": -32001, "message": "You've reached the usage limit for your current \
                   plan. To continue with higher limits and uninterrupted access, please upgrade \
                   here: https://www.1rpc.io/#pricing"}),
            json!({"code": -32001, "message": "cu limit exceeded; Method \"eth_call\" is not \
                   available for unregistered accounts."}),
            json!({"code": -16401, "message": "Method 'eth_call' is available for paid plans only."}),
            json!({"code": -32029, "message": "daily request count exceeded, request rate limited"}),
            // No code at all, and prose no list would guess.
            json!({"message": "we are having trouble, please try a different node"}),
            json!({"code": -32000, "message": "header not found"}),
            json!({"code": -32000, "message": "missing trie node"}),
        ];
        for error in refusals {
            assert!(is_endpoint_fault(&error), "{error} should trigger failover");
        }
    }

    /// The other half of inverting the default: now that anything unrecognised
    /// fails over, the call-level verdicts have to be recognised properly, or
    /// every dead pair pays the whole pool before reporting.
    #[test]
    fn call_level_verdicts_still_stop_the_walk() {
        let verdicts = [
            // A bare Uniswap V3 quoter revert against a fee tier with no pool:
            // ABI-encoded data, no prose to match on.
            json!({"code": 3, "data": "0x", "message": "execution reverted"}),
            json!({"code": -32000, "message": "gas required exceeds allowance"}),
            json!({"code": -32000, "message": "nonce too low"}),
            json!({"code": -32602, "message": "invalid argument 0: json: cannot unmarshal"}),
            json!({"code": -32600, "message": "invalid request"}),
        ];
        for error in verdicts {
            assert!(
                !is_endpoint_fault(&error),
                "{error} must not trigger failover"
            );
        }
    }

    /// Every failure line names its host. The old message reported only the
    /// last error, so a chain-wide outage read as the fault of whichever
    /// endpoint sorted last and sent operators to fix a healthy host.
    #[test]
    fn failure_lines_name_the_host() {
        assert_eq!(
            rpc_failure("https://eth.llamarpc.com/", "HTTP 521"),
            "eth.llamarpc.com: HTTP 521"
        );
        assert_eq!(
            rpc_failure("https://api.avax.network/ext/bc/C/rpc", "timed out"),
            "api.avax.network: timed out"
        );
    }

    /// Trading and verification must not share a failover policy. The bug this
    /// encodes: a 6 s budget and a 4-attempt cap are right for a quote that
    /// goes stale, and wrong for an operator-initiated check, where they
    /// produced "gave up after 4 of 6 endpoint(s)" - two untried endpoints that
    /// might have answered, reported as a venue that does not work.
    #[test]
    fn verification_is_more_patient_than_trading() {
        let trading = RpcPatience::trading();
        let verifying = RpcPatience::verification();

        assert_eq!(trading.max_attempts, RPC_MAX_ATTEMPTS);
        assert_eq!(trading.budget, RPC_FAILOVER_BUDGET);
        assert!(
            verifying.max_attempts > trading.max_attempts,
            "verification must be able to exhaust the endpoint pool"
        );
        assert!(
            verifying.budget > trading.budget,
            "verification must outlast the trading budget"
        );
        // The default must stay the impatient one: verification opts in, so a
        // new caller cannot accidentally slow the trading loop down.
        assert_eq!(RpcPatience::default().max_attempts, trading.max_attempts);
        assert_eq!(RpcPatience::default().budget, trading.budget);
    }

    /// A connect budget is not a request budget: it is paid only on a *cold*
    /// socket and covers DNS + TCP + TLS. Sized like a request budget it fails
    /// every endpoint on every chain at once, which is what "unusable venue"
    /// turned out to mean. Guards the ordering rather than the exact numbers.
    #[test]
    /// The spread window exists to keep concurrent rounds near the fast end of
    /// the pool. Widened to the pool itself it stops doing that - a fan-out is
    /// only as quick as its slowest member, and a pool deep enough to survive
    /// an outage always has a slow tail.
    #[test]
    fn the_spread_window_stays_far_narrower_than_the_pools_it_spreads_over() {
        for chain_id in crate::exchanges::endpoints::default_rpc_chains() {
            let pool = crate::exchanges::endpoints::rpc_pool(chain_id);
            assert!(
                RPC_SPREAD_WINDOW < pool.len(),
                "chain {chain_id} has {} endpoints; a spread window of {RPC_SPREAD_WINDOW} \
                 would cover the entire pool, leaving nothing held back as failover",
                pool.len()
            );
        }
    }

    /// Rotation is a starting offset, not a filter. Whatever slot a task runs
    /// in, a failing call must still be able to reach every endpoint in the
    /// pool - otherwise spreading load would quietly shrink failover, which is
    /// the opposite of what the depth is for.
    #[test]
    fn a_rotated_walk_still_covers_the_whole_pool() {
        let pool: Vec<String> = (0..7).map(|n| format!("https://{n}.example/rpc")).collect();
        for slot in 0..12usize {
            let mut rotated = pool.clone();
            let window = RPC_SPREAD_WINDOW.min(rotated.len());
            if slot > 0 && window > 0 {
                rotated.rotate_left(slot % window);
            }
            let mut sorted = rotated.clone();
            sorted.sort();
            let mut expected = pool.clone();
            expected.sort();
            assert_eq!(
                sorted, expected,
                "slot {slot} lost or duplicated an endpoint"
            );
        }
    }

    /// Nested scopes add rather than replace, so a caller can reserve a
    /// starting point for a unit of work and let that unit fan out inside it.
    /// If the inner scope overwrote the outer one, every concurrently-checked
    /// pair would begin its ladder on the same endpoint.
    #[tokio::test]
    async fn nested_rpc_slots_compose() {
        let observed = with_rpc_slot(3, async {
            with_rpc_slot(2, async { RPC_START_SLOT.with(|slot| *slot) }).await
        })
        .await;
        assert_eq!(observed, 5);
    }

    fn connect_budget_leaves_room_for_a_tls_handshake() {
        use crate::exchanges::http_client::{ONCHAIN_CONNECT_TIMEOUT, ONCHAIN_REQUEST_TIMEOUT};
        // Two attempts' worth of connect must still fit inside the trading
        // failover budget, or failover cannot reach a second endpoint at all.
        assert!(
            ONCHAIN_CONNECT_TIMEOUT * 2 <= RPC_FAILOVER_BUDGET,
            "connect budget crowds out failover"
        );
        // Connect is one phase of a request, so it must stay under the request
        // budget - otherwise the request timeout could never be the thing that
        // fires, and the distinction between "could not reach it" and "it was
        // too slow to answer" collapses.
        assert!(
            ONCHAIN_CONNECT_TIMEOUT < ONCHAIN_REQUEST_TIMEOUT,
            "connect budget must leave room for the response"
        );
    }

    /// The whole point of [`transport_failure`]: the rendered line must say
    /// what went wrong, not merely that something did. reqwest's own `Display`
    /// stops at "error sending request for url (...)" - identical for a dead
    /// DNS name, a breached connect timeout and a TLS reset - which is the one
    /// string an operator gets when a venue reports itself unquotable.
    ///
    /// Uses a name that cannot resolve, so the failure is produced by the real
    /// client rather than asserted about in the abstract. `.invalid` is
    /// reserved by RFC 2606 and never resolves, so this needs no network.
    #[tokio::test]
    async fn a_transport_failure_names_its_cause() {
        let client = crate::exchanges::http_client::build_onchain_rpc_client();
        let error = client
            .post("https://this-host-does-not-exist.invalid/")
            .json(&json!({"jsonrpc": "2.0", "id": 1, "method": "eth_blockNumber"}))
            .send()
            .await
            .expect_err("an unresolvable host must not return a response");

        let rendered = transport_failure(&error);
        assert!(
            rendered.len() > "error sending request".len(),
            "rendered failure carried no cause: {rendered}"
        );
        assert!(
            !rendered.contains("error sending request"),
            "the bare reqwest Display leaked through instead of the cause: {rendered}"
        );
        // The classification and at least one concrete cause both survive.
        assert!(rendered.starts_with("connect failed"), "{rendered}");
        assert!(rendered.to_ascii_lowercase().contains("dns"), "{rendered}");
    }
}

#[cfg(test)]
mod amm_ladder_tests {
    use super::*;
    use crate::domain::{BookLevel, ExchangeId, OrderBookSnapshot, Side, Symbol};
    use crate::fill_sim::simulate_taker_fill;
    use rust_decimal_macros::dec;
    use std::time::Instant;

    /// A constant-product (x*y=k) pool with reserves `rx` base, `ry` quote.
    /// `amount_out` for swapping `dx` base in (net of a 0.3% fee) is the exact
    /// Uniswap-V2 formula - gives us a real curve to sample against.
    fn xyk_out(reserve_in: Decimal, reserve_out: Decimal, amount_in: Decimal) -> Decimal {
        let in_with_fee = amount_in * dec!(0.997);
        (in_with_fee * reserve_out) / (reserve_in + in_with_fee)
    }

    #[test]
    fn levels_reflect_price_impact_and_are_monotonic() {
        // Sell side: cumulative (base, quote_out) on a 1000/2_000_000 pool
        // (spot ~ 2000 quote/base). Larger size -> worse average rate.
        let rx = dec!(1000);
        let ry = dec!(2_000_000);
        let cum: Vec<(Decimal, Decimal)> = [dec!(1), dec!(2), dec!(4), dec!(8)]
            .iter()
            .map(|&s| (s, xyk_out(rx, ry, s)))
            .collect();
        let levels = amm_levels(&cum);
        assert_eq!(levels.len(), 4);
        // Bids walk down: each successive tranche prices strictly worse (lower
        // quote per base) - that widening *is* the modeled price impact.
        for w in levels.windows(2) {
            assert!(w[1].0 < w[0].0, "expected descending rates, got {levels:?}");
        }
        // Quantities are the per-tranche base sizes: 1, 1, 2, 4.
        let qtys: Vec<Decimal> = levels.iter().map(|l| l.1).collect();
        assert_eq!(qtys, vec![dec!(1), dec!(1), dec!(2), dec!(4)]);
    }

    #[test]
    fn vwap_is_exact_at_sampled_sizes() {
        // Walking the synthesized book to a sampled size must reproduce the
        // curve's own average (total quote out / size) - no approximation at
        // the sample points. This is what makes the paper fill honest.
        let rx = dec!(1000);
        let ry = dec!(2_000_000);
        let sizes = [dec!(1), dec!(2), dec!(4), dec!(8)];
        let cum: Vec<(Decimal, Decimal)> = sizes.iter().map(|&s| (s, xyk_out(rx, ry, s))).collect();
        let bids = amm_levels(&cum);
        let book = OrderBookSnapshot {
            exchange: ExchangeId::new("dex"),
            symbol: Symbol::new("ETH/USDC"),
            bids: bids
                .iter()
                .map(|&(price, quantity)| BookLevel { price, quantity })
                .collect(),
            asks: vec![],
            observed_at: Instant::now(),
        };
        // Sell 4 base: VWAP should equal xyk_out(4)/4 to the decimal.
        let fill = simulate_taker_fill(&book, Side::Sell, dec!(4), Decimal::ZERO);
        assert_eq!(fill.filled_quantity, dec!(4));
        let expected = (xyk_out(rx, ry, dec!(4)) / dec!(4)).round_dp(10);
        assert_eq!(fill.avg_price.round_dp(10), expected);
    }

    #[test]
    fn flat_and_nonmonotonic_tranches_are_dropped() {
        // A repeated cumulative point (zero delta base) and a zero-quote tranche
        // must not produce phantom levels.
        let cum = vec![
            (dec!(1), dec!(2000)),
            (dec!(1), dec!(2000)), // duplicate -> delta base = 0, dropped
            (dec!(2), dec!(2000)), // delta quote = 0, dropped
            (dec!(3), dec!(2990)), // valid tranche
        ];
        let levels = amm_levels(&cum);
        assert_eq!(levels.len(), 2);
        assert_eq!(levels[0], (dec!(2000), dec!(1)));
        assert_eq!(levels[1], (dec!(990), dec!(1)));
    }
}
