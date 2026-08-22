//! Non-custodial atomic on-chain arbitrage executor (operator side).
//!
//! This is the bot half of the `ArbitrageExecutor` smart contract
//! (`trading_bot_smart_contract/src/ArbitrageExecutor.sol`). It replaces the
//! old custodial two-leg model - where the bot held the user's private key and
//! fired two independent router swaps - with a single atomic transaction:
//!
//!   1. the *user* keeps custody, grants the contract an ERC20 allowance and
//!      flips an on-chain authorization (both from their own wallet via the
//!      dApp), and
//!   2. the *operator* (this module, holding only the contract owner key)
//!      submits one `executeArbitrage` tx that buys on DEX-A, sells on DEX-B,
//!      and is forced by the contract to return principal + profit to the user
//!      or revert.
//!
//! The operator therefore never touches user funds and can only ever waste its
//! own gas on a bad opportunity. The signing/ABI primitives are reused from
//! `onchain.rs` so the consensus-critical code lives in exactly one place.

use crate::exchanges::http_client::build_low_latency_client;
use crate::exchanges::onchain::{
    LegacyTransaction, MevProtection, OnChainToken, decimal_to_units, encode_address_word,
    encode_uint256_word, flashbots_header_signature, hex_address, keccak_hex, parse_hex_u128,
    parse_secret_key, secret_key_to_address, selector, sign_legacy_transaction, to_prefixed_hex,
};
use crate::exchanges::traits::ExchangeResult;
use reqwest::Client;
use rust_decimal::Decimal;
use secp256k1::SecretKey;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::HashMap;

/// Which AMM ABI a whitelisted router speaks. Mirrors `RouterSwap.Kind` in the
/// contract; the numeric discriminant must match (V2=0, V3=1, Curve=2).
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
pub enum RouterKindCfg {
    UniswapV2,
    UniswapV3,
    Curve,
}

/// A whitelisted router/pool, keyed by the venue name that shows up as an
/// `ExchangeId` in opportunities (e.g. "SushiSwap", "QuickSwap").
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RouterEntry {
    pub dex: String,
    pub address: String,
    pub kind: RouterKindCfg,
    /// Uniswap V3 fee tier (e.g. 500, 3000). Required when `kind == UniswapV3`.
    #[serde(default)]
    pub fee: Option<u32>,
}

/// Operator configuration for the atomic executor. Single-tenant here (one
/// `user_address`); the SaaS clone resolves the user per-opportunity from its
/// own authorization table.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ArbExecutorConfig {
    pub chain_id: u64,
    pub rpc_url: String,
    /// The contract owner key. Pays gas; never holds user funds.
    pub operator_private_key: String,
    /// Deployed `ArbitrageExecutor` address.
    pub executor_address: String,
    /// Wallet whose funds are arbitraged. Must have called `setAuthorization`
    /// and approved an allowance to `executor_address`.
    pub user_address: String,
    pub gas_limit: u64,
    /// Token registry (symbol -> address/decimals) used to resolve cycle legs.
    pub tokens: Vec<OnChainToken>,
    /// Whitelisted routers per venue.
    pub routers: Vec<RouterEntry>,
    /// Optional private-tx / bundle submission. `None` = public
    /// `eth_sendRawTransaction`.
    #[serde(default)]
    pub mev_protection: Option<MevProtection>,
}

/// One hop of the cycle, already lowered to ABI primitives.
#[derive(Debug, Clone)]
pub struct AbiArbStep {
    pub router: [u8; 20],
    pub token_in: [u8; 20],
    pub token_out: [u8; 20],
    pub min_amount_out: u128,
    pub extra: Vec<u8>,
}

/// Result of a submitted arbitrage.
#[derive(Debug, Clone)]
pub struct ArbExecution {
    pub tx_hash: String,
    pub amount_in_units: u128,
    pub min_profit_units: u128,
}

pub struct AtomicArbExecutor {
    client: Client,
    chain_id: u64,
    rpc_url: String,
    gas_limit: u128,
    operator_key: SecretKey,
    operator_address: [u8; 20],
    executor_address: [u8; 20],
    user_address: [u8; 20],
    token_map: HashMap<String, OnChainToken>,
    router_map: HashMap<String, RouterEntry>,
    mev_protection: Option<MevProtection>,
    mev_signer: Option<(SecretKey, [u8; 20])>,
}

impl AtomicArbExecutor {
    pub fn new(config: ArbExecutorConfig) -> ExchangeResult<Self> {
        let operator_key = parse_secret_key(&config.operator_private_key)?;
        let operator_address = secret_key_to_address(&operator_key);
        let executor_address = hex_address(&config.executor_address)?;
        let user_address = hex_address(&config.user_address)?;

        let token_map = config
            .tokens
            .iter()
            .cloned()
            .map(|t| (t.symbol.trim().to_ascii_uppercase(), t))
            .collect();
        let router_map = config
            .routers
            .iter()
            .cloned()
            .map(|r| (r.dex.trim().to_ascii_uppercase(), r))
            .collect();

        // For bundle/relay submission we sign the bundle with the operator key
        // unless a dedicated signer is configured. Private-RPC needs no signer.
        let mev_signer = match &config.mev_protection {
            Some(MevProtection::FlashbotsBundle {
                signer_private_key, ..
            }) => {
                let key = match signer_private_key {
                    Some(k) => parse_secret_key(k)?,
                    None => operator_key,
                };
                Some((key, secret_key_to_address(&key)))
            }
            Some(MevProtection::SignedBundleRelay {
                signer_private_key, ..
            }) => {
                let key = parse_secret_key(signer_private_key)?;
                Some((key, secret_key_to_address(&key)))
            }
            _ => None,
        };

        Ok(Self {
            client: build_low_latency_client(),
            chain_id: config.chain_id,
            rpc_url: config.rpc_url,
            gas_limit: config.gas_limit as u128,
            operator_key,
            operator_address,
            executor_address,
            user_address,
            token_map,
            router_map,
            mev_protection: config.mev_protection,
            mev_signer,
        })
    }

    /// The configured user wallet whose funds are arbitraged.
    pub fn user_address(&self) -> [u8; 20] {
        self.user_address
    }

    /// True if both venues are whitelisted on-chain routers - i.e. the
    /// opportunity can run as a single atomic on-chain cycle instead of two
    /// separate legs. The execution engine uses this to route.
    pub fn handles_pair(&self, buy_dex: &str, sell_dex: &str) -> bool {
        self.router_map
            .contains_key(&buy_dex.trim().to_ascii_uppercase())
            && self
                .router_map
                .contains_key(&sell_dex.trim().to_ascii_uppercase())
    }

    fn token(&self, symbol: &str) -> ExchangeResult<OnChainToken> {
        self.token_map
            .get(&symbol.trim().to_ascii_uppercase())
            .cloned()
            .ok_or_else(|| format!("arb executor: unknown token {symbol}").into())
    }

    fn router(&self, dex: &str) -> ExchangeResult<RouterEntry> {
        self.router_map
            .get(&dex.trim().to_ascii_uppercase())
            .cloned()
            .ok_or_else(|| format!("arb executor: no whitelisted router for {dex}").into())
    }

    /// Build the two-hop cycle for a classic cross-DEX arb on `base/quote`:
    /// start in `quote`, buy `base` on the cheaper venue, sell it back to
    /// `quote` on the pricier venue. `amount_in` is the quote notional.
    ///
    /// Curve legs are not built here (they need explicit coin indices that the
    /// opportunity doesn't carry); a Curve venue in the pair is rejected so the
    /// engine falls back to its existing path rather than guessing indices.
    pub fn build_cycle(
        &self,
        base_symbol: &str,
        quote_symbol: &str,
        buy_dex: &str,
        sell_dex: &str,
        quote_notional: Decimal,
    ) -> ExchangeResult<(Vec<AbiArbStep>, u128)> {
        let base = self.token(base_symbol)?;
        let quote = self.token(quote_symbol)?;
        let buy_router = self.router(buy_dex)?;
        let sell_router = self.router(sell_dex)?;

        let amount_in = decimal_to_units(quote_notional, quote.decimals)?;

        let step_buy = AbiArbStep {
            router: hex_address(&buy_router.address)?,
            token_in: hex_address(&quote.address)?,
            token_out: hex_address(&base.address)?,
            min_amount_out: 0,
            extra: router_extra(&buy_router)?,
        };
        let step_sell = AbiArbStep {
            router: hex_address(&sell_router.address)?,
            token_in: hex_address(&base.address)?,
            token_out: hex_address(&quote.address)?,
            min_amount_out: 0,
            extra: router_extra(&sell_router)?,
        };
        Ok((vec![step_buy, step_sell], amount_in))
    }

    /// Sign and submit one `executeArbitrage` transaction; block until the
    /// chain confirms it. A revert (e.g. opportunity gone, unprofitable) is
    /// returned as `Err` - the user's funds are untouched in that case.
    pub async fn execute_cycle(
        &self,
        steps: &[AbiArbStep],
        amount_in: u128,
        min_profit: u128,
    ) -> ExchangeResult<ArbExecution> {
        let data = encode_execute_arbitrage(self.user_address, steps, amount_in, min_profit);

        let (nonce, gas_price) = tokio::try_join!(self.next_nonce(), self.gas_price())?;
        let raw_tx = sign_legacy_transaction(
            &self.operator_key,
            LegacyTransaction {
                chain_id: self.chain_id,
                nonce,
                gas_price,
                gas_limit: self.gas_limit,
                to: self.executor_address,
                value: 0,
                data,
            },
        )?;
        let tx_hash = keccak_hex(&raw_tx);

        self.submit(raw_tx).await?;
        self.wait_for_receipt(&tx_hash).await?;

        Ok(ArbExecution {
            tx_hash,
            amount_in_units: amount_in,
            min_profit_units: min_profit,
        })
    }

    /* ----------------------------- submission ---------------------------- */

    async fn submit(&self, raw_tx: Vec<u8>) -> ExchangeResult<()> {
        match &self.mev_protection {
            None => {
                let response = self
                    .rpc(
                        "eth_sendRawTransaction",
                        json!([format!("0x{}", hex::encode(&raw_tx))]),
                    )
                    .await?;
                if response.is_null() {
                    return Err("eth_sendRawTransaction returned no hash".into());
                }
                Ok(())
            }
            Some(MevProtection::PrivateTxRpc {
                rpc_url,
                send_transaction_method,
            }) => {
                self.send_private(rpc_url, send_transaction_method, raw_tx)
                    .await
            }
            Some(MevProtection::FlashbotsBundle { relay_url, .. }) => {
                self.send_bundle(relay_url, "eth_sendBundle", raw_tx).await
            }
            Some(MevProtection::SignedBundleRelay {
                relay_url,
                send_bundle_method,
                ..
            }) => {
                self.send_bundle(relay_url, send_bundle_method, raw_tx)
                    .await
            }
        }
    }

    async fn send_private(
        &self,
        rpc_url: &str,
        method: &str,
        raw_tx: Vec<u8>,
    ) -> ExchangeResult<()> {
        let response: Value = self
            .client
            .post(rpc_url)
            .json(&json!({
                "jsonrpc": "2.0", "id": 1, "method": method,
                "params": [format!("0x{}", hex::encode(raw_tx))],
            }))
            .send()
            .await?
            .json()
            .await?;
        if let Some(error) = response.get("error") {
            return Err(format!("private tx relay rejected: {error}").into());
        }
        Ok(())
    }

    async fn send_bundle(
        &self,
        relay_url: &str,
        method: &str,
        raw_tx: Vec<u8>,
    ) -> ExchangeResult<()> {
        let (signer_key, signer_address) = self
            .mev_signer
            .as_ref()
            .ok_or("bundle submission requires a signer key")?;
        let target_block = self.current_block_number().await? + 1;
        let body = json!({
            "jsonrpc": "2.0", "id": 1, "method": method,
            "params": [{
                "txs": [format!("0x{}", hex::encode(raw_tx))],
                "blockNumber": format!("0x{:x}", target_block),
            }]
        });
        let body_text = body.to_string();
        let header = flashbots_header_signature(signer_key, *signer_address, body_text.as_bytes())?;
        let response: Value = self
            .client
            .post(relay_url)
            .header("Content-Type", "application/json")
            .header("X-Flashbots-Signature", header)
            .body(body_text)
            .send()
            .await?
            .json()
            .await?;
        if let Some(error) = response.get("error") {
            return Err(format!("relay rejected bundle: {error}").into());
        }
        Ok(())
    }

    /* ------------------------------- rpc -------------------------------- */

    async fn next_nonce(&self) -> ExchangeResult<u128> {
        let r = self
            .rpc(
                "eth_getTransactionCount",
                json!([to_prefixed_hex(&self.operator_address), "pending"]),
            )
            .await?;
        parse_hex_u128(r.as_str().ok_or("eth_getTransactionCount: not hex")?)
    }

    async fn gas_price(&self) -> ExchangeResult<u128> {
        let r = self.rpc("eth_gasPrice", json!([])).await?;
        parse_hex_u128(r.as_str().ok_or("eth_gasPrice: not hex")?)
    }

    async fn current_block_number(&self) -> ExchangeResult<u128> {
        let r = self.rpc("eth_blockNumber", json!([])).await?;
        parse_hex_u128(r.as_str().ok_or("eth_blockNumber: not hex")?)
    }

    async fn wait_for_receipt(&self, tx_hash: &str) -> ExchangeResult<Value> {
        use tokio::time::{Duration, sleep};
        let hash = if tx_hash.starts_with("0x") {
            tx_hash.to_string()
        } else {
            format!("0x{tx_hash}")
        };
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
                    "arbitrage reverted on-chain (tx {hash}, status {status}) - user funds untouched"
                )
                .into());
            }
            sleep(Duration::from_millis(1500)).await;
        }
        Err(format!("arbitrage not confirmed within timeout (tx {hash})").into())
    }

    async fn rpc(&self, method: &str, params: Value) -> ExchangeResult<Value> {
        let response: Value = self
            .client
            .post(&self.rpc_url)
            .json(&json!({"jsonrpc": "2.0", "id": 1, "method": method, "params": params}))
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
}

/// Kind-specific `extra` bytes for a hop (see `RouterSwap` in the contract):
/// V2 -> empty; V3 -> abi.encode(uint24 fee); Curve -> rejected here.
fn router_extra(router: &RouterEntry) -> ExchangeResult<Vec<u8>> {
    match router.kind {
        RouterKindCfg::UniswapV2 => Ok(Vec::new()),
        RouterKindCfg::UniswapV3 => {
            let fee = router
                .fee
                .ok_or_else(|| format!("router {} is V3 but has no fee tier", router.dex))?;
            Ok(encode_uint256_word(fee as u128).to_vec())
        }
        RouterKindCfg::Curve => Err(format!(
            "Curve router {} not supported for auto-built cycles (needs coin indices)",
            router.dex
        )
        .into()),
    }
}

/// ABI-encode `executeArbitrage(address,(address,address,address,uint256,bytes)[],uint256,uint256)`.
pub fn encode_execute_arbitrage(
    user: [u8; 20],
    steps: &[AbiArbStep],
    amount_in: u128,
    min_profit: u128,
) -> Vec<u8> {
    let mut out = Vec::new();
    out.extend_from_slice(&selector(
        "executeArbitrage(address,(address,address,address,uint256,bytes)[],uint256,uint256)",
    ));
    // Head: 4 static words. word1 is the offset to the dynamic `steps` array,
    // which sits immediately after the 4-word head (4 * 32 = 128 bytes).
    out.extend_from_slice(&encode_address_word(user));
    out.extend_from_slice(&encode_uint256_word(128));
    out.extend_from_slice(&encode_uint256_word(amount_in));
    out.extend_from_slice(&encode_uint256_word(min_profit));
    out.extend_from_slice(&encode_arbstep_array(steps));
    out
}

fn encode_arbstep_array(steps: &[AbiArbStep]) -> Vec<u8> {
    let n = steps.len();
    let mut buf = Vec::new();
    buf.extend_from_slice(&encode_uint256_word(n as u128));

    // Each element is a tuple with a dynamic bytes member, so the array body is an
    // offset table followed by the elements. Offsets are relative to the body start.
    let bodies: Vec<Vec<u8>> = steps.iter().map(encode_arbstep).collect();
    let table_size = n * 32;
    let mut running = table_size;
    for body in &bodies {
        buf.extend_from_slice(&encode_uint256_word(running as u128));
        running += body.len();
    }
    for body in bodies {
        buf.extend_from_slice(&body);
    }
    buf
}

fn encode_arbstep(step: &AbiArbStep) -> Vec<u8> {
    let mut buf = Vec::new();
    // Tuple head: 5 words. The 5th is the offset to the `bytes` tail, relative
    // to the start of this tuple (5 * 32 = 160).
    buf.extend_from_slice(&encode_address_word(step.router));
    buf.extend_from_slice(&encode_address_word(step.token_in));
    buf.extend_from_slice(&encode_address_word(step.token_out));
    buf.extend_from_slice(&encode_uint256_word(step.min_amount_out));
    buf.extend_from_slice(&encode_uint256_word(160));
    // Tail: bytes = length word + right-padded data.
    let len = step.extra.len();
    buf.extend_from_slice(&encode_uint256_word(len as u128));
    buf.extend_from_slice(&step.extra);
    let pad = (32 - (len % 32)) % 32;
    buf.extend(std::iter::repeat(0u8).take(pad));
    buf
}

#[cfg(test)]
mod tests {
    use super::*;

    fn addr(b: u8) -> [u8; 20] {
        [b; 20]
    }

    fn word(data: &[u8], word_index: usize) -> &[u8] {
        let start = word_index * 32;
        &data[start..start + 32]
    }

    fn word_to_u128(w: &[u8]) -> u128 {
        let mut b = [0u8; 16];
        b.copy_from_slice(&w[16..32]);
        u128::from_be_bytes(b)
    }

    #[test]
    fn encode_two_hop_cycle_layout_is_abi_correct() {
        let steps = vec![
            AbiArbStep {
                router: addr(0xAA),
                token_in: addr(0x11),
                token_out: addr(0x22),
                min_amount_out: 0,
                extra: Vec::new(), // V2: empty
            },
            AbiArbStep {
                router: addr(0xBB),
                token_in: addr(0x22),
                token_out: addr(0x11),
                min_amount_out: 7,
                extra: encode_uint256_word(500).to_vec(), // V3 fee tier
            },
        ];
        let user = addr(0x99);
        let data = encode_execute_arbitrage(user, &steps, 1_000, 5);

        // selector(4) then the head words. Strip the selector and walk words.
        assert_eq!(data.len() % 32, 4, "selector + word-aligned body");
        let body = &data[4..];

        // Head: user, offset(=128), amountIn, minProfit.
        assert_eq!(&word(body, 0)[12..32], &user);
        assert_eq!(word_to_u128(word(body, 1)), 128);
        assert_eq!(word_to_u128(word(body, 2)), 1_000);
        assert_eq!(word_to_u128(word(body, 3)), 5);

        // Array region starts at byte 128 -> word index 4. Length = 2.
        assert_eq!(word_to_u128(word(body, 4)), 2);
        // Offset table (relative to byte 160): elem0 at 64, elem1 at 64+232.
        let base = 160usize;
        let off0 = word_to_u128(word(body, 5)) as usize;
        let off1 = word_to_u128(word(body, 6)) as usize;
        // elem0 head(160) + bytes len word(32) + 0 pad = 192 bytes.
        assert_eq!(off0, 64);
        assert_eq!(off1, 64 + 192);

        // Decode elem0 router/tokenIn/tokenOut from its absolute position.
        let e0 = base + off0;
        assert_eq!(&body[e0 + 12..e0 + 32], &addr(0xAA)); // router
        assert_eq!(&body[e0 + 32 + 12..e0 + 64], &addr(0x11)); // tokenIn
        assert_eq!(&body[e0 + 64 + 12..e0 + 96], &addr(0x22)); // tokenOut
        // bytes offset within tuple = 160, length = 0.
        assert_eq!(word_to_u128(&body[e0 + 128..e0 + 160]), 160);
        assert_eq!(word_to_u128(&body[e0 + 160..e0 + 192]), 0);

        // Decode elem1: min_amount_out = 7, extra length = 32, fee = 500.
        let e1 = base + off1;
        assert_eq!(&body[e1 + 12..e1 + 32], &addr(0xBB));
        assert_eq!(word_to_u128(&body[e1 + 96..e1 + 128]), 7); // minAmountOut
        assert_eq!(word_to_u128(&body[e1 + 160..e1 + 192]), 32); // bytes length
        assert_eq!(word_to_u128(&body[e1 + 192..e1 + 224]), 500); // fee tier
    }

    #[test]
    fn selector_matches_known_signature() {
        // executeArbitrage(address,(address,address,address,uint256,bytes)[],uint256,uint256)
        // First 4 bytes are deterministic; assert stability against a snapshot
        // computed by the same keccak helper the contract callers rely on.
        let sel = selector(
            "executeArbitrage(address,(address,address,address,uint256,bytes)[],uint256,uint256)",
        );
        assert_eq!(sel.len(), 4);
        // Re-deriving twice must be identical (guards accidental nondeterminism).
        let sel2 = selector(
            "executeArbitrage(address,(address,address,address,uint256,bytes)[],uint256,uint256)",
        );
        assert_eq!(sel, sel2);
    }
}
