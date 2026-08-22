//! Polymarket on-chain account operations (Polygon): balances, approvals,
//! CTF split/merge/redeem.
//!
//! [`crate::exchanges::polymarket_ctf`] builds the calldata; this module is the
//! I/O layer that reads it back over JSON-RPC (`eth_call`) and broadcasts the
//! state-changing ones through the signer in
//! [`crate::exchanges::polymarket_exec`].
//!
//! Why it exists: a CLOB order that is *accepted* still fails to settle unless
//! the exchange contracts hold an ERC-20 allowance on the collateral **and**
//! ERC-1155 operator approval over the outcome tokens. Before this module the
//! bot had no way to check or grant either, so a live run could place orders
//! all day and settle none of them. [`check_allowances`] answers "are we
//! actually able to trade?" and [`approve_all`] fixes it.
//!
//! Reads are safe to call anywhere. Every *write* goes through
//! [`PolymarketLiveConfig`], which is `None` unless the full operator
//! credential set is present, and additionally refuses to run unless
//! `live_enabled` - the same hard gate the rest of the live path uses.

use rust_decimal::Decimal;
use serde_json::{Value, json};

use crate::exchanges::http_client::build_low_latency_client;
use crate::exchanges::polymarket_ctf as ctf;
use crate::exchanges::polymarket_exec::{PolymarketLiveConfig, send_ctf_tx};
use crate::exchanges::traits::ExchangeResult;

/// USDC/USDC.e have 6 decimals; outcome tokens (ERC-1155) also settle in
/// 6-decimal share units on Polymarket.
const MICRO: u64 = 1_000_000;

/// One spender's ERC-20 allowance, or one operator's ERC-1155 approval.
#[derive(Debug, Clone, serde::Serialize)]
pub struct ApprovalStatus {
    pub spender: String,
    /// True when the venue can actually move our funds. For ERC-20 this means
    /// a *large* allowance (see [`SUFFICIENT_ALLOWANCE_MICRO`]) rather than
    /// merely non-zero - a dust allowance left over from a partial approval
    /// would otherwise read as "ready" and then fail mid-trade.
    pub approved: bool,
    /// Raw allowance in collateral micro-units. `None` for ERC-1155 (boolean).
    pub allowance_micro: Option<u128>,
}

/// An allowance below this is treated as not-approved. ~1e12 USDC is far
/// beyond any real position size, so anything smaller is a partial/stale
/// approval we should top up rather than trust.
const SUFFICIENT_ALLOWANCE_MICRO: u128 = 1_000_000_000_000_000_000;

/// Full trading-readiness picture for the operator wallet.
#[derive(Debug, Clone, serde::Serialize)]
pub struct AllowancesReport {
    pub address: String,
    pub erc20: Vec<ApprovalStatus>,
    pub erc1155: Vec<ApprovalStatus>,
    /// True only when every spender AND every operator is approved.
    pub all_approved: bool,
    /// Human-readable list of what's missing (empty when `all_approved`).
    pub missing: Vec<String>,
}

/// Wallet balances relevant to trading, in whole units (not micro).
#[derive(Debug, Clone, serde::Serialize)]
pub struct WalletBalances {
    pub address: String,
    /// Native MATIC/POL - needed for gas on every CTF operation.
    pub matic: Decimal,
    /// USDC.e - the collateral Polymarket actually settles in.
    pub usdc_e: Decimal,
    /// Native circle USDC - NOT accepted as collateral; shown so an operator
    /// who funded the wrong token can see why nothing trades.
    pub usdc_native: Decimal,
}

/// Whether the wallet can perform a CTF operation of a given size right now.
#[derive(Debug, Clone, serde::Serialize)]
pub struct ReadyStatus {
    pub ready: bool,
    pub balances: WalletBalances,
    /// Everything blocking readiness, in the order it should be fixed.
    pub issues: Vec<String>,
}

/// Minimum MATIC we insist on before calling an on-chain write "ready" - a
/// split/merge that runs out of gas mid-flight leaves a half-built position.
const MIN_GAS_MATIC: Decimal = Decimal::from_parts(5, 0, 0, false, 1); // 0.5

/// On-chain account operations for one operator wallet.
pub struct PolymarketOnchain {
    http: reqwest::Client,
    cfg: PolymarketLiveConfig,
    collateral: String,
}

impl PolymarketOnchain {
    pub fn new(cfg: PolymarketLiveConfig) -> Self {
        let collateral = cfg.collateral.clone();
        Self {
            http: build_low_latency_client(),
            cfg,
            collateral,
        }
    }

    /// `0x`-prefixed operator address.
    pub fn address(&self) -> String {
        format!("0x{}", hex::encode(self.cfg.operator_address))
    }

    // -- reads ---------------------------------------------------------------

    /// Native MATIC balance (18 decimals) as a whole-unit decimal.
    pub async fn matic_balance(&self) -> ExchangeResult<Decimal> {
        let raw = self
            .rpc_u256("eth_getBalance", json!([self.address(), "latest"]))
            .await?;
        Ok(scale_down(raw, 18))
    }

    /// ERC-20 balance of `token` for the operator, scaled by `decimals`.
    pub async fn erc20_balance(&self, token: &str, decimals: u32) -> ExchangeResult<Decimal> {
        let calldata = ctf::erc20_balance_of_calldata(&self.address())?;
        let raw = self.eth_call_u256(token, &calldata).await?;
        Ok(scale_down(raw, decimals))
    }

    /// Every balance that matters for trading, in one call batch.
    pub async fn balances(&self) -> ExchangeResult<WalletBalances> {
        let matic = self.matic_balance().await?;
        let usdc_e = self.erc20_balance(&self.collateral, 6).await?;
        // Native USDC is informational; a node that can't answer for it must
        // not fail the whole balance read.
        let usdc_native = self
            .erc20_balance(ctf::NATIVE_USDC, 6)
            .await
            .unwrap_or(Decimal::ZERO);
        Ok(WalletBalances {
            address: self.address(),
            matic,
            usdc_e,
            usdc_native,
        })
    }

    /// Outcome-token (ERC-1155) balance for one CLOB token id, in shares.
    pub async fn position_balance(&self, token_id: &str) -> ExchangeResult<Decimal> {
        let calldata = ctf::erc1155_balance_of_calldata(&self.address(), token_id)?;
        let raw = self
            .eth_call_u256(ctf::CONDITIONAL_TOKENS, &calldata)
            .await?;
        Ok(scale_down(raw, 6))
    }

    /// Read every ERC-20 allowance and ERC-1155 operator approval the venue
    /// needs. This is the "can we actually trade?" preflight.
    pub async fn check_allowances(&self) -> ExchangeResult<AllowancesReport> {
        let owner = self.address();
        let mut erc20 = Vec::new();
        for spender in ctf::ERC20_SPENDERS {
            let calldata = ctf::erc20_allowance_calldata(&owner, spender)?;
            let allowance = self.eth_call_u256(&self.collateral, &calldata).await?;
            erc20.push(ApprovalStatus {
                spender: spender.to_string(),
                approved: allowance >= SUFFICIENT_ALLOWANCE_MICRO,
                allowance_micro: Some(allowance),
            });
        }

        let mut erc1155 = Vec::new();
        for operator in ctf::ERC1155_OPERATORS {
            let calldata = ctf::erc1155_is_approved_calldata(&owner, operator)?;
            let approved = self
                .eth_call_u256(ctf::CONDITIONAL_TOKENS, &calldata)
                .await?
                != 0;
            erc1155.push(ApprovalStatus {
                spender: operator.to_string(),
                approved,
                allowance_micro: None,
            });
        }

        let mut missing = Vec::new();
        for status in &erc20 {
            if !status.approved {
                missing.push(format!("ERC20 allowance for {}", status.spender));
            }
        }
        for status in &erc1155 {
            if !status.approved {
                missing.push(format!("ERC1155 approval for {}", status.spender));
            }
        }

        Ok(AllowancesReport {
            address: owner,
            all_approved: missing.is_empty(),
            missing,
            erc20,
            erc1155,
        })
    }

    /// Preflight for a CTF operation of `amount` collateral: enough USDC.e,
    /// enough gas, and all approvals in place.
    pub async fn check_ready(&self, amount: Decimal) -> ExchangeResult<ReadyStatus> {
        let balances = self.balances().await?;
        let allowances = self.check_allowances().await?;
        let mut issues = Vec::new();
        if balances.usdc_e < amount {
            issues.push(format!(
                "insufficient USDC.e: have {}, need {}{}",
                balances.usdc_e,
                amount,
                if balances.usdc_native > Decimal::ZERO {
                    // The single most common funding mistake - call it out.
                    format!(
                        " (you hold {} native USDC, which Polymarket does NOT \
                         accept as collateral - swap it to USDC.e)",
                        balances.usdc_native
                    )
                } else {
                    String::new()
                }
            ));
        }
        if balances.matic < MIN_GAS_MATIC {
            issues.push(format!(
                "low gas: {} MATIC (need at least {MIN_GAS_MATIC})",
                balances.matic
            ));
        }
        issues.extend(allowances.missing.iter().cloned());
        Ok(ReadyStatus {
            ready: issues.is_empty(),
            balances,
            issues,
        })
    }

    // -- writes --------------------------------------------------------------

    /// Grant every missing allowance/approval. Idempotent: already-approved
    /// spenders are skipped, so this is safe to call on every startup.
    ///
    /// Returns the tx hashes actually broadcast (empty when nothing was
    /// missing). Hard-gated on `live_enabled` like every other write.
    pub async fn approve_all(&self) -> ExchangeResult<Vec<(String, String)>> {
        self.require_live()?;
        let report = self.check_allowances().await?;
        let mut sent = Vec::new();

        for status in report.erc20.iter().filter(|s| !s.approved) {
            let calldata = ctf::erc20_approve_max_calldata(&status.spender)?;
            let hash = send_ctf_tx(&self.cfg, &self.collateral, &calldata).await?;
            sent.push((format!("erc20 approve {}", status.spender), hash));
        }
        for status in report.erc1155.iter().filter(|s| !s.approved) {
            let calldata = ctf::erc1155_set_approval_calldata(&status.spender, true)?;
            let hash = send_ctf_tx(&self.cfg, ctf::CONDITIONAL_TOKENS, &calldata).await?;
            sent.push((format!("erc1155 approve {}", status.spender), hash));
        }
        Ok(sent)
    }

    /// `splitPosition` - mint a full outcome set from `amount` collateral.
    pub async fn split(&self, condition_id: &str, amount: Decimal) -> ExchangeResult<String> {
        self.require_live()?;
        let calldata = ctf::split_position_calldata(
            &self.collateral,
            condition_id,
            &ctf::binary_partition(),
            to_micro(amount),
        )?;
        send_ctf_tx(&self.cfg, ctf::CONDITIONAL_TOKENS, &calldata).await
    }

    /// `mergePositions` - burn a full set back into `amount` collateral.
    pub async fn merge(&self, condition_id: &str, amount: Decimal) -> ExchangeResult<String> {
        self.require_live()?;
        let calldata = ctf::merge_positions_calldata(
            &self.collateral,
            condition_id,
            &ctf::binary_partition(),
            to_micro(amount),
        )?;
        send_ctf_tx(&self.cfg, ctf::CONDITIONAL_TOKENS, &calldata).await
    }

    /// `redeemPositions` - claim \$1 per winning share after resolution.
    /// Neg-risk markets route through the NegRiskAdapter instead, which takes
    /// explicit amounts rather than index sets.
    pub async fn redeem(
        &self,
        condition_id: &str,
        neg_risk: bool,
        amounts: &[Decimal],
    ) -> ExchangeResult<String> {
        self.require_live()?;
        if neg_risk {
            let micro: Vec<u128> = amounts.iter().copied().map(to_micro).collect();
            let calldata = ctf::neg_risk_redeem_calldata(condition_id, &micro)?;
            send_ctf_tx(&self.cfg, ctf::NEG_RISK_ADAPTER, &calldata).await
        } else {
            let calldata = ctf::redeem_positions_calldata(
                &self.collateral,
                condition_id,
                &ctf::binary_partition(),
            )?;
            send_ctf_tx(&self.cfg, ctf::CONDITIONAL_TOKENS, &calldata).await
        }
    }

    /// Merge whatever *paired* YES/NO shares we hold back into collateral. The
    /// mergeable amount is the min of the two balances - an unpaired excess on
    /// either side isn't a set and can't be merged.
    ///
    /// Returns `None` when there is nothing to merge (below `min_shares`).
    pub async fn merge_paired(
        &self,
        condition_id: &str,
        yes_token: &str,
        no_token: &str,
        min_shares: Decimal,
    ) -> ExchangeResult<Option<(String, Decimal)>> {
        let yes = self.position_balance(yes_token).await?;
        let no = self.position_balance(no_token).await?;
        let pairs = yes.min(no);
        if pairs < min_shares {
            return Ok(None);
        }
        let hash = self.merge(condition_id, pairs).await?;
        Ok(Some((hash, pairs)))
    }

    /// Whether a market has resolved, and to which outcome index. Reads
    /// `payoutDenominator` / `payoutNumerators` off the CTF: a non-zero
    /// denominator means the oracle has reported.
    pub async fn market_resolution(&self, condition_id: &str) -> ExchangeResult<Option<usize>> {
        let mut calldata = Vec::with_capacity(4 + 32);
        calldata.extend_from_slice(&crate::exchanges::onchain::selector(
            "payoutDenominator(bytes32)",
        ));
        calldata.extend_from_slice(&bytes32_word(condition_id)?);
        let denominator = self
            .eth_call_u256(ctf::CONDITIONAL_TOKENS, &calldata)
            .await?;
        if denominator == 0 {
            return Ok(None); // not resolved yet
        }
        // Binary market: whichever numerator is non-zero is the winner.
        for index in 0..2u128 {
            let mut call = Vec::with_capacity(4 + 64);
            call.extend_from_slice(&crate::exchanges::onchain::selector(
                "payoutNumerators(bytes32,uint256)",
            ));
            call.extend_from_slice(&bytes32_word(condition_id)?);
            let mut word = [0u8; 32];
            word[16..].copy_from_slice(&index.to_be_bytes());
            call.extend_from_slice(&word);
            if self.eth_call_u256(ctf::CONDITIONAL_TOKENS, &call).await? > 0 {
                return Ok(Some(index as usize));
            }
        }
        Ok(None)
    }

    fn require_live(&self) -> ExchangeResult<()> {
        if !self.cfg.live_enabled {
            return Err(
                "polymarket on-chain write blocked (POLYMARKET_LIVE_ENABLED is off)".into(),
            );
        }
        Ok(())
    }

    // -- rpc plumbing --------------------------------------------------------

    async fn eth_call_u256(&self, to: &str, calldata: &[u8]) -> ExchangeResult<u128> {
        let params = json!([
            { "to": to, "data": format!("0x{}", hex::encode(calldata)) },
            "latest"
        ]);
        self.rpc_u256("eth_call", params).await
    }

    /// Call an RPC method returning a hex quantity/data word and decode the
    /// low 128 bits. Values that genuinely exceed u128 (an infinite ERC-20
    /// allowance is 2^256-1) saturate rather than error - callers only ever
    /// compare against thresholds, so saturation is the correct reading.
    async fn rpc_u256(&self, method: &str, params: Value) -> ExchangeResult<u128> {
        let body = json!({ "jsonrpc": "2.0", "id": 1, "method": method, "params": params });
        let resp = self.http.post(&self.cfg.rpc_url).json(&body).send().await?;
        let json: Value = resp.json().await?;
        if let Some(error) = json.get("error") {
            return Err(format!("rpc {method} error: {error}").into());
        }
        let raw = json
            .get("result")
            .and_then(Value::as_str)
            .ok_or_else(|| format!("rpc {method}: expected hex result"))?;
        Ok(decode_u256_saturating(raw))
    }
}

/// Decode a `0x`-prefixed hex word into u128, saturating on overflow.
fn decode_u256_saturating(raw: &str) -> u128 {
    let hex = raw.strip_prefix("0x").unwrap_or(raw);
    if hex.is_empty() {
        return 0;
    }
    // Take the low 16 bytes; if any higher byte is set the value exceeds u128
    // and we saturate.
    let trimmed = hex.trim_start_matches('0');
    if trimmed.is_empty() {
        return 0;
    }
    if trimmed.len() > 32 {
        return u128::MAX;
    }
    u128::from_str_radix(trimmed, 16).unwrap_or(u128::MAX)
}

/// Scale a raw integer down by `decimals` into a whole-unit Decimal.
fn scale_down(raw: u128, decimals: u32) -> Decimal {
    let mut value = Decimal::from(raw);
    value.set_scale(decimals).ok();
    value.normalize()
}

/// Whole units -> 6-decimal micro-units, rounded to the nearest unit.
fn to_micro(amount: Decimal) -> u128 {
    use rust_decimal::prelude::ToPrimitive;
    (amount * Decimal::from(MICRO))
        .round()
        .to_u128()
        .unwrap_or(0)
}

fn bytes32_word(value: &str) -> ExchangeResult<[u8; 32]> {
    let stripped = value.strip_prefix("0x").unwrap_or(value);
    let bytes = hex::decode(stripped).map_err(|e| format!("bad bytes32 hex: {e}"))?;
    if bytes.len() != 32 {
        return Err("bytes32 (conditionId) must be exactly 32 bytes".into());
    }
    let mut word = [0u8; 32];
    word.copy_from_slice(&bytes);
    Ok(word)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    #[test]
    fn decodes_hex_words() {
        assert_eq!(decode_u256_saturating("0x0"), 0);
        assert_eq!(decode_u256_saturating("0x"), 0);
        assert_eq!(decode_u256_saturating("0x0f4240"), 1_000_000);
        // A 32-byte word of zeros decodes as zero, not as a parse failure.
        assert_eq!(decode_u256_saturating(&format!("0x{}", "0".repeat(64))), 0);
        // An infinite ERC-20 allowance (2^256-1) saturates instead of erroring -
        // callers compare against thresholds so saturation reads correctly.
        assert_eq!(
            decode_u256_saturating(&format!("0x{}", "f".repeat(64))),
            u128::MAX
        );
    }

    #[test]
    fn scales_raw_balances() {
        assert_eq!(scale_down(1_500_000, 6), dec!(1.5));
        assert_eq!(scale_down(1_000_000_000_000_000_000, 18), dec!(1));
        assert_eq!(scale_down(0, 6), Decimal::ZERO);
    }

    #[test]
    fn micro_round_trips() {
        assert_eq!(to_micro(dec!(1.5)), 1_500_000);
        assert_eq!(to_micro(dec!(0)), 0);
        // Sub-micro dust rounds to the nearest unit rather than truncating to 0
        // in a way that would silently drop a merge.
        assert_eq!(to_micro(dec!(0.0000006)), 1);
    }

    #[test]
    fn dust_allowance_is_not_treated_as_approved() {
        // A leftover 1 USDC allowance must NOT read as ready - it would fail
        // mid-trade on the first real-sized order.
        assert!(1_000_000u128 < SUFFICIENT_ALLOWANCE_MICRO);
        assert!(u128::MAX >= SUFFICIENT_ALLOWANCE_MICRO);
    }
}
