//! Operator-side client for the non-custodial `ArbitrageExecutor` contract.
//!
//! The custody model is the point: the user keeps their funds in their own
//! wallet, grants the deployed `ArbitrageExecutor` an ERC20 allowance, and flips
//! an on-chain authorization (`setAuthorization`) — both signed from their own
//! wallet via the dApp. This bot (the contract `owner`/operator) then submits
//! opportunities on their behalf by calling
//! `executeArbitrage(user, steps, amountIn, minProfit)` in a single atomic tx.
//! The contract pulls the principal, walks the buy→sell cycle across an
//! owner-curated router whitelist, requires `tokenIn == tokenOut` and
//! `out >= amountIn + minProfit`, takes a capped fee on profit only, and returns
//! everything to the user — or reverts (zero user loss; the operator only ever
//! spends gas).
//!
//! This module reuses the low-level legacy-tx signing, ABI-word encoding, and
//! MEV submission primitives from [`crate::exchanges::onchain`] (exposed there as
//! `pub(crate)`), and adds the `executeArbitrage` calldata encoder plus a thin
//! JSON-RPC submit/confirm loop keyed by the *operator* key (never a user key).

use crate::domain::ArbOpportunity;
use crate::exchanges::http_client::build_low_latency_client;
use crate::exchanges::onchain::{
    LegacyTransaction, MevProtection, decimal_to_units, encode_address_word, encode_uint256_word,
    flashbots_header_signature, hex_address, keccak_hex, parse_hex_u128, parse_secret_key,
    secret_key_to_address, selector, sign_legacy_transaction, to_prefixed_hex,
};
use anyhow::{Context, Result, anyhow};
use reqwest::Client;
use rust_decimal::Decimal;
use secp256k1::SecretKey;
use serde::Deserialize;
use std::collections::HashMap;
use std::time::Duration;

/// The AMM ABI a whitelisted router speaks. Mirrors `RouterSwap.Kind` in the
/// Solidity contract (and its 0/1/2 discriminants), deserialized from the
/// operator config by name (`"UniswapV2"` / `"UniswapV3"` / `"Curve"`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
pub enum RouterKind {
    UniswapV2,
    UniswapV3,
    Curve,
}

/// One ERC20 the executor can trade, keyed by symbol (uppercased on load).
#[derive(Debug, Clone, Deserialize)]
pub struct ArbToken {
    pub symbol: String,
    pub address: String,
    pub decimals: u8,
}

/// One whitelisted router. `dex` must match the `ExchangeId` the opportunities
/// carry (so a leg's venue resolves to its router); `fee` is required for
/// `UniswapV3` (the pool fee tier) and ignored otherwise.
#[derive(Debug, Clone, Deserialize)]
pub struct ArbRouter {
    pub dex: String,
    pub address: String,
    pub kind: RouterKind,
    #[serde(default)]
    pub fee: Option<u32>,
}

fn default_gas_limit() -> u64 {
    600_000
}

/// Operator config for the atomic on-chain path, parsed from the
/// `ARB_ATOMIC_EXECUTOR` env var (a JSON object). See `ARBITRAGE_EXECUTOR.md`.
#[derive(Debug, Clone, Deserialize)]
pub struct ArbExecutorConfig {
    pub chain_id: u64,
    pub rpc_url: String,
    /// The contract `owner`. Pays gas only — it never holds user funds.
    pub operator_private_key: String,
    /// Deployed `ArbitrageExecutor` address.
    pub executor_address: String,
    /// The funded, authorized user wallet whose pre-approved funds are arbitraged.
    pub user_address: String,
    #[serde(default = "default_gas_limit")]
    pub gas_limit: u64,
    pub tokens: Vec<ArbToken>,
    pub routers: Vec<ArbRouter>,
    /// Optional private-orderflow / bundle submission. `null` = public mempool.
    #[serde(default)]
    pub mev_protection: Option<MevProtection>,
}

/// A resolved router (addresses parsed once at construction).
#[derive(Debug, Clone)]
struct ResolvedRouter {
    address: [u8; 20],
    kind: RouterKind,
    fee: Option<u32>,
}

/// One hop of the encoded cycle.
struct EncodedStep {
    router: [u8; 20],
    token_in: [u8; 20],
    token_out: [u8; 20],
    min_amount_out: u128,
    extra: Vec<u8>,
}

/// A fully-built (but not yet submitted) atomic arbitrage, ready to sign.
pub struct AtomicTrade {
    calldata: Vec<u8>,
    /// Principal deployed, in `tokenIn` (quote) units — for logging.
    pub amount_in_units: u128,
    /// On-chain `minProfit` floor enforced by the contract, in quote units.
    pub min_profit_units: u128,
}

pub struct AtomicArbExecutor {
    client: Client,
    chain_id: u64,
    rpc_url: String,
    gas_limit: u64,
    operator_key: SecretKey,
    operator_address: [u8; 20],
    executor_address: [u8; 20],
    user_address: [u8; 20],
    /// Uppercased symbol → token.
    tokens: HashMap<String, ArbToken>,
    /// Router by `dex` name (as carried on opportunities).
    routers: HashMap<String, ResolvedRouter>,
    mev: Option<MevProtection>,
}

impl AtomicArbExecutor {
    pub fn from_config(config: ArbExecutorConfig) -> Result<Self> {
        let operator_key = parse_secret_key(&config.operator_private_key)
            .map_err(|e| anyhow!("invalid operator_private_key: {e}"))?;
        let operator_address = secret_key_to_address(&operator_key);
        let executor_address = hex_address(&config.executor_address)
            .map_err(|e| anyhow!("invalid executor_address: {e}"))?;
        let user_address =
            hex_address(&config.user_address).map_err(|e| anyhow!("invalid user_address: {e}"))?;

        let mut tokens = HashMap::new();
        for token in &config.tokens {
            // Validate the address up front so a bad config fails at load, not
            // mid-trade.
            hex_address(&token.address)
                .map_err(|e| anyhow!("invalid address for token {}: {e}", token.symbol))?;
            tokens.insert(token.symbol.trim().to_ascii_uppercase(), token.clone());
        }

        let mut routers = HashMap::new();
        for router in &config.routers {
            let address = hex_address(&router.address)
                .map_err(|e| anyhow!("invalid address for router {}: {e}", router.dex))?;
            if router.kind == RouterKind::UniswapV3 && router.fee.is_none() {
                return Err(anyhow!(
                    "router {} is UniswapV3 but has no `fee` tier configured",
                    router.dex
                ));
            }
            routers.insert(
                router.dex.clone(),
                ResolvedRouter {
                    address,
                    kind: router.kind,
                    fee: router.fee,
                },
            );
        }

        Ok(Self {
            client: build_low_latency_client(),
            chain_id: config.chain_id,
            rpc_url: config.rpc_url,
            gas_limit: config.gas_limit,
            operator_key,
            operator_address,
            executor_address,
            user_address,
            tokens,
            routers,
            mev: config.mev_protection,
        })
    }

    fn token(&self, symbol: &str) -> Option<&ArbToken> {
        self.tokens.get(&symbol.trim().to_ascii_uppercase())
    }

    fn router(&self, dex: &str) -> Option<&ResolvedRouter> {
        // Exact match first (the documented contract), then a case-insensitive
        // fallback so "QuickSwap" vs "quickswap" doesn't silently miss.
        self.routers.get(dex).or_else(|| {
            self.routers
                .iter()
                .find(|(name, _)| name.eq_ignore_ascii_case(dex))
                .map(|(_, r)| r)
        })
    }

    /// Build the atomic cycle for an opportunity, or `None` when it can't be
    /// expressed as a whitelisted V2/V3 buy→sell cycle (unknown venue/token,
    /// or a Curve leg — Curve needs explicit coin indices and isn't auto-built).
    /// `None` is the signal for the caller to fall back to the normal path.
    pub fn build_trade(&self, opp: &ArbOpportunity) -> Option<AtomicTrade> {
        let (base_sym, quote_sym) = split_symbol(&opp.symbol.0)?;
        let base = self.token(base_sym)?;
        let quote = self.token(quote_sym)?;
        let buy_router = self.router(&opp.buy_exchange.0)?;
        let sell_router = self.router(&opp.sell_exchange.0)?;

        // Curve legs aren't auto-built (they need explicit coin indices).
        if buy_router.kind == RouterKind::Curve || sell_router.kind == RouterKind::Curve {
            return None;
        }

        let base_addr = hex_address(&base.address).ok()?;
        let quote_addr = hex_address(&quote.address).ok()?;

        // Principal = quote spent on the buy leg = qty * buy_price (quote units).
        let quote_spent = opp.quantity * opp.buy_price;
        let amount_in_units = decimal_to_units(quote_spent, quote.decimals).ok()?;
        if amount_in_units == 0 {
            return None;
        }

        // Require at least HALF the expected net edge to land on-chain as
        // `minProfit`: the operator already verified the edge off-chain, and the
        // contract reverts (no user loss) if real execution slips below this.
        let min_profit_units = if opp.net_edge_bps > Decimal::ZERO {
            let expected_profit = quote_spent * opp.net_edge_bps / Decimal::from(10_000);
            decimal_to_units(expected_profit / Decimal::from(2), quote.decimals).unwrap_or(0)
        } else {
            0
        };

        // Cycle: buy base with quote, then sell base back to quote. Per-hop
        // minAmountOut = 0 — the aggregate `minProfit` is the real loss guard
        // (tightening per-hop slippage would further harden against sandwiches).
        let steps = vec![
            EncodedStep {
                router: buy_router.address,
                token_in: quote_addr,
                token_out: base_addr,
                min_amount_out: 0,
                extra: router_extra(buy_router),
            },
            EncodedStep {
                router: sell_router.address,
                token_in: base_addr,
                token_out: quote_addr,
                min_amount_out: 0,
                extra: router_extra(sell_router),
            },
        ];

        let calldata =
            encode_execute_arbitrage(self.user_address, &steps, amount_in_units, min_profit_units);

        Some(AtomicTrade {
            calldata,
            amount_in_units,
            min_profit_units,
        })
    }

    /// Sign and submit the atomic tx with the operator key, then block until the
    /// chain confirms it executed (status `0x1`). A revert/timeout returns `Err`
    /// — which means the cycle wasn't profitable; the user lost nothing.
    /// Returns the confirmed tx hash.
    pub async fn submit(&self, trade: &AtomicTrade) -> Result<String> {
        let nonce = self.next_nonce().await?;
        let gas_price = self.gas_price().await?;
        let raw_tx = sign_legacy_transaction(
            &self.operator_key,
            LegacyTransaction {
                chain_id: self.chain_id,
                nonce,
                gas_price,
                gas_limit: self.gas_limit as u128,
                to: self.executor_address,
                value: 0,
                data: trade.calldata.clone(),
            },
        )
        .map_err(|e| anyhow!("failed to sign executeArbitrage tx: {e}"))?;
        let tx_hash = keccak_hex(&raw_tx);
        self.submit_raw(raw_tx).await?;
        self.wait_for_receipt(&tx_hash).await?;
        Ok(tx_hash)
    }

    async fn submit_raw(&self, raw_tx: Vec<u8>) -> Result<()> {
        match &self.mev {
            None => {
                self.rpc(
                    "eth_sendRawTransaction",
                    serde_json::json!([format!("0x{}", hex::encode(raw_tx))]),
                )
                .await?;
                Ok(())
            }
            Some(MevProtection::PrivateTxRpc {
                rpc_url,
                send_transaction_method,
            }) => self
                .post_rpc(rpc_url, send_transaction_method, raw_tx)
                .await
                .map(|_| ()),
            Some(MevProtection::FlashbotsBundle { relay_url, .. }) => {
                let block = self.block_number().await? + 1;
                self.send_bundle(relay_url, "eth_sendBundle", raw_tx, block)
                    .await
            }
            Some(MevProtection::SignedBundleRelay {
                relay_url,
                send_bundle_method,
                ..
            }) => {
                let block = self.block_number().await? + 1;
                self.send_bundle(relay_url, send_bundle_method, raw_tx, block)
                    .await
            }
        }
    }

    async fn send_bundle(
        &self,
        relay_url: &str,
        method: &str,
        raw_tx: Vec<u8>,
        block: u128,
    ) -> Result<()> {
        let body = serde_json::json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": method,
            "params": [{
                "txs": [format!("0x{}", hex::encode(raw_tx))],
                "blockNumber": format!("0x{block:x}"),
            }]
        });
        let body_text = body.to_string();
        // Reuse the operator key to sign the Flashbots auth header.
        let header = flashbots_header_signature(
            &self.operator_key,
            self.operator_address,
            body_text.as_bytes(),
        )
        .map_err(|e| anyhow!("failed to sign bundle header: {e}"))?;
        let response: serde_json::Value = self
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
            return Err(anyhow!("bundle relay rejected tx: {error}"));
        }
        Ok(())
    }

    async fn post_rpc(
        &self,
        url: &str,
        method: &str,
        raw_tx: Vec<u8>,
    ) -> Result<serde_json::Value> {
        let response: serde_json::Value = self
            .client
            .post(url)
            .json(&serde_json::json!({
                "jsonrpc": "2.0",
                "id": 1,
                "method": method,
                "params": [format!("0x{}", hex::encode(raw_tx))],
            }))
            .send()
            .await?
            .json()
            .await?;
        if let Some(error) = response.get("error") {
            return Err(anyhow!("private tx relay rejected tx: {error}"));
        }
        Ok(response)
    }

    async fn rpc(&self, method: &str, params: serde_json::Value) -> Result<serde_json::Value> {
        let response: serde_json::Value = self
            .client
            .post(&self.rpc_url)
            .json(&serde_json::json!({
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
            return Err(anyhow!("rpc {method} failed: {error}"));
        }
        response
            .get("result")
            .cloned()
            .ok_or_else(|| anyhow!("rpc {method} returned no result"))
    }

    async fn next_nonce(&self) -> Result<u128> {
        let response = self
            .rpc(
                "eth_getTransactionCount",
                serde_json::json!([to_prefixed_hex(&self.operator_address), "pending"]),
            )
            .await?;
        parse_hex_u128(
            response
                .as_str()
                .context("eth_getTransactionCount not a hex string")?,
        )
        .map_err(|e| anyhow!("bad nonce: {e}"))
    }

    async fn gas_price(&self) -> Result<u128> {
        let response = self.rpc("eth_gasPrice", serde_json::json!([])).await?;
        parse_hex_u128(response.as_str().context("eth_gasPrice not a hex string")?)
            .map_err(|e| anyhow!("bad gas price: {e}"))
    }

    async fn block_number(&self) -> Result<u128> {
        let response = self.rpc("eth_blockNumber", serde_json::json!([])).await?;
        parse_hex_u128(
            response
                .as_str()
                .context("eth_blockNumber not a hex string")?,
        )
        .map_err(|e| anyhow!("bad block number: {e}"))
    }

    /// Poll `eth_getTransactionReceipt` until mined. Status `0x1` = success; a
    /// `0x0` revert means the cycle wasn't profitable (user kept their funds).
    async fn wait_for_receipt(&self, tx_hash: &str) -> Result<()> {
        for _ in 0..30 {
            let receipt = self
                .rpc("eth_getTransactionReceipt", serde_json::json!([tx_hash]))
                .await?;
            if !receipt.is_null() {
                let status = receipt
                    .get("status")
                    .and_then(serde_json::Value::as_str)
                    .unwrap_or("0x0");
                if status == "0x1" {
                    return Ok(());
                }
                return Err(anyhow!(
                    "atomic arbitrage reverted on-chain (tx {tx_hash}, status {status}) — no fill, user funds untouched"
                ));
            }
            tokio::time::sleep(Duration::from_millis(1500)).await;
        }
        Err(anyhow!(
            "atomic arbitrage not confirmed within timeout (tx {tx_hash})"
        ))
    }
}

/// `RouterSwap`-compatible `extra` bytes for a hop: V3 carries the abi-encoded
/// `uint24` fee tier; V2 carries nothing. Curve is filtered out before here.
fn router_extra(router: &ResolvedRouter) -> Vec<u8> {
    match router.kind {
        RouterKind::UniswapV3 => encode_uint256_word(router.fee.unwrap_or(0) as u128).to_vec(),
        RouterKind::UniswapV2 | RouterKind::Curve => Vec::new(),
    }
}

fn split_symbol(symbol: &str) -> Option<(&str, &str)> {
    symbol.split_once('/')
}

/// ABI-encode `executeArbitrage(address,(address,address,address,uint256,bytes)[],uint256,uint256)`.
fn encode_execute_arbitrage(
    user: [u8; 20],
    steps: &[EncodedStep],
    amount_in: u128,
    min_profit: u128,
) -> Vec<u8> {
    let mut out = Vec::new();
    out.extend_from_slice(&selector(
        "executeArbitrage(address,(address,address,address,uint256,bytes)[],uint256,uint256)",
    ));
    // Head (4 words): user, offset-to-steps, amountIn, minProfit. The steps
    // array (the only dynamic top-level arg) starts right after the head = 0x80.
    out.extend_from_slice(&encode_address_word(user));
    out.extend_from_slice(&encode_uint256_word(0x80));
    out.extend_from_slice(&encode_uint256_word(amount_in));
    out.extend_from_slice(&encode_uint256_word(min_profit));
    out.extend_from_slice(&encode_steps_array(steps));
    out
}

/// Encode a `ArbStep[]`: length word, then one offset word per element (relative
/// to the start of the head region), then each element's tail.
fn encode_steps_array(steps: &[EncodedStep]) -> Vec<u8> {
    let encoded: Vec<Vec<u8>> = steps.iter().map(encode_step).collect();
    let mut out = Vec::new();
    out.extend_from_slice(&encode_uint256_word(steps.len() as u128));
    let mut offset = (steps.len() * 32) as u128;
    for element in &encoded {
        out.extend_from_slice(&encode_uint256_word(offset));
        offset += element.len() as u128;
    }
    for element in &encoded {
        out.extend_from_slice(element);
    }
    out
}

/// Encode one `ArbStep` tuple. It's dynamic (contains `bytes extra`): 5 head
/// words (router, tokenIn, tokenOut, minAmountOut, offset-to-extra=0xA0), then
/// the `extra` tail (length word + 32-byte-padded bytes).
fn encode_step(step: &EncodedStep) -> Vec<u8> {
    let mut out = Vec::new();
    out.extend_from_slice(&encode_address_word(step.router));
    out.extend_from_slice(&encode_address_word(step.token_in));
    out.extend_from_slice(&encode_address_word(step.token_out));
    out.extend_from_slice(&encode_uint256_word(step.min_amount_out));
    out.extend_from_slice(&encode_uint256_word(0xA0));
    out.extend_from_slice(&encode_uint256_word(step.extra.len() as u128));
    let mut padded = step.extra.clone();
    while padded.len() % 32 != 0 {
        padded.push(0);
    }
    out.extend_from_slice(&padded);
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn v2_step(extra: Vec<u8>) -> EncodedStep {
        EncodedStep {
            router: [0x11; 20],
            token_in: [0x22; 20],
            token_out: [0x33; 20],
            min_amount_out: 0,
            extra,
        }
    }

    #[test]
    fn execute_arbitrage_calldata_layout_v2_cycle() {
        // Two empty-extra (V2) hops. Verify the selector, the static head, the
        // array offset/length, and the per-element offsets/tails line up.
        let steps = vec![v2_step(Vec::new()), v2_step(Vec::new())];
        let data = encode_execute_arbitrage([0xAB; 20], &steps, 1_000_000, 500);

        // selector(4) + head(4 words) + array[len + 2 offsets + 2 tails].
        // Each V2 tail = 5 head words + 1 extra-len word + 0 extra = 6 words = 192.
        let expected = 4 + 4 * 32 + (32 + 2 * 32 + 2 * (6 * 32));
        assert_eq!(data.len(), expected);

        // selector matches the canonical signature.
        assert_eq!(
            &data[0..4],
            &selector(
                "executeArbitrage(address,(address,address,address,uint256,bytes)[],uint256,uint256)"
            )
        );
        // Head word 1 = offset to steps array = 0x80.
        assert_eq!(word_u128(&data, 1), 0x80);
        // Head word 2 = amountIn, word 3 = minProfit.
        assert_eq!(word_u128(&data, 2), 1_000_000);
        assert_eq!(word_u128(&data, 3), 500);
        // Array length word (the 5th word after the selector).
        assert_eq!(word_u128(&data, 4), 2);
        // First element offset = 2 head words * 32 = 64; second = 64 + 192.
        assert_eq!(word_u128(&data, 5), 64);
        assert_eq!(word_u128(&data, 6), 64 + 192);
        // Inside the first element: the offset-to-extra word (5th tuple word) = 0xA0.
        // Element 0 tail starts at word index 7 (after length + 2 offsets).
        assert_eq!(word_u128(&data, 7 + 4), 0xA0);
        // ...followed by the extra length = 0.
        assert_eq!(word_u128(&data, 7 + 5), 0);
    }

    #[test]
    fn execute_arbitrage_v3_extra_carries_fee_tier() {
        // A V3 buy hop (extra = abi.encode(uint24 fee)) and a V2 sell hop.
        let v3 = EncodedStep {
            router: [0x11; 20],
            token_in: [0x22; 20],
            token_out: [0x33; 20],
            min_amount_out: 0,
            extra: encode_uint256_word(500).to_vec(),
        };
        let steps = vec![v3, v2_step(Vec::new())];
        let data = encode_execute_arbitrage([0xAB; 20], &steps, 10, 1);

        // V3 tail = 6 words (as V2) + 1 padded extra word = 7 words = 224 bytes.
        // V2 tail = 192. Total = selector + head + len + 2 offsets + 224 + 192.
        let expected = 4 + 4 * 32 + (32 + 2 * 32 + 224 + 192);
        assert_eq!(data.len(), expected);
        // Element 0 (V3) extra length = 32, then the fee word = 500.
        // Tail 0 starts at word 7; extra-len at word 7+5, fee at word 7+6.
        assert_eq!(word_u128(&data, 7 + 5), 32);
        assert_eq!(word_u128(&data, 7 + 6), 500);
    }

    /// Read the low 128 bits of the 32-byte word at `index` (after the selector).
    fn word_u128(data: &[u8], index: usize) -> u128 {
        let start = 4 + index * 32 + 16;
        let mut buf = [0u8; 16];
        buf.copy_from_slice(&data[start..start + 16]);
        u128::from_be_bytes(buf)
    }
}
