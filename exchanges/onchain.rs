use crate::exchanges::http_client::build_low_latency_client;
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
use tokio::sync::broadcast;
use uuid::Uuid;

const ERC20_BALANCE_OF_SELECTOR: [u8; 4] = [0x70, 0xa0, 0x82, 0x31];
const ERC20_ALLOWANCE_SELECTOR: [u8; 4] = [0xdd, 0x62, 0xed, 0x3e];
const ERC20_APPROVE_SELECTOR: [u8; 4] = [0x09, 0x5e, 0xa7, 0xb3];
const ROUTER_GET_AMOUNTS_OUT_SELECTOR: [u8; 4] = [0xd0, 0x6c, 0xa6, 0x1f];
const ROUTER_GET_AMOUNTS_IN_SELECTOR: [u8; 4] = [0x1f, 0x00, 0xca, 0x74];
const ROUTER_SWAP_EXACT_TOKENS_FOR_TOKENS_SELECTOR: [u8; 4] = [0x38, 0xed, 0x17, 0x39];
const ROUTER_SWAP_TOKENS_FOR_EXACT_TOKENS_SELECTOR: [u8; 4] = [0x88, 0x03, 0xdb, 0xee];
/// `get_dy(int128,int128,uint256)` on Curve StableSwap pools. Returns the
/// output amount net of the pool fee. (Verify against the target chain on
/// first run — a wrong selector reverts the eth_call and yields no quote.)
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
    /// Operator wallet key for the *custodial* swap path. `None` makes this a
    /// **keyless** (non-custodial) venue: it still prices via RPC, but the
    /// direct custodial swap + balance/nonce lookups fail fast (see
    /// `require_secret_key` / `require_wallet_address`) and execution runs
    /// through the env-configured `AtomicArbExecutor` instead — the user keeps
    /// custody in their own wallet and only pre-approves the executor contract.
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
    /// quote currency (≈ USD). Used as the *seed / fallback* value: it's what
    /// the edge gate charges until the gas oracle (see [`crate::gas_oracle`])
    /// has fetched a live `eth_gasPrice`, and whenever a live fetch fails or
    /// `native_token_usd` is unknown. Converted to bps against the trade
    /// notional and charged against the edge for the on-chain leg — without
    /// this, the bot would treat a gas-losing trade as profitable. ~0.03 on
    /// Arbitrum, dollars on mainnet. Zero for CEX venues (they have no gas).
    #[serde(default)]
    pub gas_cost_usd: Decimal,
    /// USD price of this chain's native gas token (ETH on Arbitrum/Optimism/
    /// Base/mainnet, BNB on BSC, POL on Polygon, AVAX on Avalanche). The gas
    /// oracle converts a live `eth_gasPrice × gas_limit` (wei → native units)
    /// into USD with this, replacing the static [`Self::gas_cost_usd`] estimate
    /// on the edge gate. `0` (the default) means "unknown" → the oracle falls
    /// back to a per-chain default (see `crate::gas_oracle::default_native_token_usd`),
    /// and if that's also unknown it leaves the static estimate in place. Set
    /// via `ARB_NATIVE_TOKEN_USD` for an accurate live conversion.
    #[serde(default)]
    pub native_token_usd: Decimal,
}

/// The AMM pricing model a DEX venue uses. The variants carry the
/// venue-specific addresses/params needed to read a price via `eth_call`.
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub enum PoolKind {
    /// Uniswap-V2-style router (`getAmountsOut`/`getAmountsIn`) — the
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
    config: OnChainConfig,
    token_map: HashMap<String, OnChainToken>,
    /// `None` for a keyless (non-custodial) venue — see [`OnChainConfig::wallet_private_key`].
    wallet_address: Option<[u8; 20]>,
    /// `None` for a keyless (non-custodial) venue.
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
        // Keyless venues carry no wallet key: they price via RPC but never run
        // the custodial swap path (execution goes through the AtomicArbExecutor).
        let wallet_secret_key = config
            .wallet_private_key
            .as_deref()
            .map(parse_secret_key)
            .transpose()?;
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
            client: build_low_latency_client(),
            config,
            token_map,
            wallet_address,
            wallet_secret_key,
            mev_signer_key,
            mev_signer_address,
        })
    }

    /// The wallet key for the custodial swap path, or a clear error for a
    /// keyless (non-custodial) venue. Keyless accounts execute through the
    /// `AtomicArbExecutor`, never the direct router swap below.
    fn require_secret_key(&self) -> ExchangeResult<&SecretKey> {
        self.wallet_secret_key.as_ref().ok_or_else(|| {
            format!(
                "{} is a keyless (non-custodial) on-chain account: it has no wallet private key, so the custodial swap path is unavailable — execute via the atomic ArbitrageExecutor instead",
                self.dex_name
            )
            .into()
        })
    }

    /// The wallet address for balance/nonce lookups, or a clear error for a
    /// keyless venue (which has no operator-held wallet).
    fn require_wallet_address(&self) -> ExchangeResult<[u8; 20]> {
        self.wallet_address.ok_or_else(|| {
            format!(
                "{} is a keyless (non-custodial) on-chain account: it has no operator wallet address",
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
        decode_last_uint256(&result)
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
            .rpc(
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

    /// RPC URL for *read* calls (`eth_call` quotes, gas, receipt polling). When
    /// auto-routing is enabled (`ARB_AUTO_RPC`) and the latency optimizer has a
    /// healthy faster node for this chain, reads go there; otherwise we use the
    /// operator-configured node. Transaction *submission* never calls this — it
    /// always uses the configured node / MEV relay, so a private or paid
    /// broadcast endpoint is never silently swapped out.
    fn read_rpc_url(&self) -> String {
        if crate::latency::auto_rpc_enabled() {
            if let Some(url) = crate::latency::best_rpc_for_chain(self.config.chain_id) {
                return url;
            }
        }
        self.config.rpc_url.clone()
    }

    async fn rpc(&self, method: &str, params: Value) -> ExchangeResult<Value> {
        let rpc_url = self.read_rpc_url();
        let response: Value = self
            .client
            .post(&rpc_url)
            .json(&json!({
                "jsonrpc": "2.0",
                "id": 1,
                "method": method,
                "params": params,
            }))
            .send()
            .await?
            .json()
            .await?;

        if let Some(error) = response.get("error") {
            return Err(format!("rpc {method} failed: {error}").into());
        }

        response
            .get("result")
            .cloned()
            .ok_or_else(|| format!("rpc {method} returned no result").into())
    }

    /// Poll `eth_getTransactionReceipt` until the swap is mined, returning the
    /// confirmed receipt. **Live-safety critical**: a swap must never be
    /// reported as filled until the chain confirms it actually executed — a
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
                    "swap reverted on-chain (tx {hash}, status {status}) — no fill"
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
        // Custodial swap requires a wallet key. Keyless venues reach this only
        // by misconfiguration (they should route through the AtomicArbExecutor),
        // so fail fast with a clear message instead of a confusing nonce error.
        let wallet_secret_key = self.require_secret_key()?;
        let (base_token, quote_token) = self.parse_pair(symbol)?;
        let deadline = (chrono::Utc::now().timestamp() + 30) as u128;
        let slip_down = 10_000u32.saturating_sub(self.config.slippage_bps);
        let slip_up = 10_000u32 + self.config.slippage_bps;
        let beneficiary = hex_address(&self.config.beneficiary)?;

        // Per pool kind, resolve: the contract to call (`call_to`), the token
        // approval `spender`, the `input_token` we must hold/approve, the
        // amount to approve (`allowance_needed`), and the swap calldata.
        // V2/V3 routers pull the input token (spender = router); Curve pools
        // pull it directly (spender = pool). Sell = exact-in, Buy = exact-out
        // (Curve has no exact-out, so Buy is modelled exact-in on the quote
        // notional). All amounts are slippage-bounded via min_out / max_in.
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
        // leg (hedge the CEX side back / abort) — never a phantom fill.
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
        // Keyless (non-custodial) venue: there's no operator wallet to report
        // balances for — the user's funds live in their own wallet. Return empty
        // rather than erroring so balance snapshots across mixed venues still run.
        let Some(wallet_address) = self.wallet_address else {
            return Ok(Vec::new());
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

fn mev_signer_from_config(
    config: &OnChainConfig,
) -> ExchangeResult<(Option<SecretKey>, Option<[u8; 20]>)> {
    match &config.mev_protection {
        MevProtection::FlashbotsBundle {
            signer_private_key, ..
        } => {
            // Prefer an explicit bundle signer; fall back to the wallet key when
            // present. A keyless venue with no explicit signer simply has no
            // signer here — the error is deferred to `send_signed_bundle`, which
            // only ever runs on the custodial path (keyless venues execute
            // through the AtomicArbExecutor and never submit a bundle).
            match signer_private_key
                .as_deref()
                .or(config.wallet_private_key.as_deref())
            {
                Some(key) => {
                    let secret_key = parse_secret_key(key)?;
                    let address = secret_key_to_address(&secret_key);
                    Ok((Some(secret_key), Some(address)))
                }
                None => Ok((None, None)),
            }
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

fn encode_approve(spender: [u8; 20], amount: u128) -> Vec<u8> {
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

fn decode_last_uint256(value: &str) -> ExchangeResult<u128> {
    let bytes = hex_to_bytes(value)?;
    if bytes.len() < 96 {
        return Err("router response too short".into());
    }
    let len = decode_usize_word(&bytes[32..64])?;
    if len == 0 {
        return Err("router returned empty amount array".into());
    }
    let start = 64 + (len - 1) * 32;
    decode_u128_word(&bytes[start..start + 32])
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

fn hex_to_bytes(value: &str) -> ExchangeResult<Vec<u8>> {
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

fn keccak(bytes: &[u8]) -> [u8; 32] {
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
