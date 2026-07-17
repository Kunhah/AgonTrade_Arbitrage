//! Polymarket / Gnosis ConditionalTokens (CTF) split & merge calldata (Polygon).
//!
//! These realize a binary prediction-arb *immediately* instead of waiting for
//! resolution:
//!   * **merge** — after buying a full YES+NO set on the CLOB, `mergePositions`
//!     burns the set and returns exactly \$1 of collateral per set. Locks the
//!     `\$1 − cost` edge on the spot.
//!   * **split** — `splitPosition` mints a full set from \$1 collateral; used by
//!     the overpriced (bid-sum > \$1) path so both legs can then be sold.
//!
//! Pure ABI-encoding — no signing or I/O. The connector wraps the returned
//! calldata in a signed Polygon tx via the existing on-chain signer.
//!
//! ⚠️ Addresses default to the well-known Polygon deployments but are
//! overridable by env; VERIFY them (and the collateral token — legacy USDC.e
//! vs. the V2 collateral) before any live use. Neg-risk markets settle through
//! the NegRiskAdapter, NOT this contract — see [`NEG_RISK_ADAPTER`].

use crate::exchanges::onchain::selector;
use crate::exchanges::traits::ExchangeResult;

/// Gnosis ConditionalTokens Framework on Polygon (Polymarket's CTF).
pub const CONDITIONAL_TOKENS: &str = "0x4D97DCd97eC945f40cF65F87097ACe5EA0476045";
/// Legacy USDC.e collateral on Polygon. VERIFY vs. the V2 collateral token.
pub const USDC_COLLATERAL: &str = "0x2791Bca1f2de4661ED88A30C99A7a9449Aa84174";
/// NegRiskAdapter — neg-risk markets convert/merge through this, not the CTF
/// directly. Not yet wired for on-chain merge; neg-risk baskets execute on the
/// CLOB legs only. VERIFY address before wiring.
pub const NEG_RISK_ADAPTER: &str = "0xd91E80cF2E7be2e162c6513ceD06f1dD0dA35296";

/// ERC-20 `approve(address,uint256)`.
pub fn erc20_approve_calldata(spender: &str, amount: u128) -> ExchangeResult<Vec<u8>> {
    let mut data = Vec::with_capacity(4 + 64);
    data.extend_from_slice(&selector("approve(address,uint256)"));
    data.extend_from_slice(&address_word(spender)?);
    data.extend_from_slice(&u128_word(amount));
    Ok(data)
}

/// `splitPosition(address collateralToken, bytes32 parentCollectionId,
/// bytes32 conditionId, uint256[] partition, uint256 amount)`.
///
/// For a binary market: `parent_collection_id` = zero bytes32, `partition` =
/// `[1, 2]`, `amount` = collateral micro-units (USDC, 6 decimals).
pub fn split_position_calldata(
    collateral: &str,
    condition_id: &str,
    partition: &[u128],
    amount: u128,
) -> ExchangeResult<Vec<u8>> {
    ctf_position_calldata(
        "splitPosition(address,bytes32,bytes32,uint256[],uint256)",
        collateral,
        condition_id,
        partition,
        amount,
    )
}

/// `mergePositions(...)` — same ABI shape as split; burns a full set back to
/// collateral.
pub fn merge_positions_calldata(
    collateral: &str,
    condition_id: &str,
    partition: &[u128],
    amount: u128,
) -> ExchangeResult<Vec<u8>> {
    ctf_position_calldata(
        "mergePositions(address,bytes32,bytes32,uint256[],uint256)",
        collateral,
        condition_id,
        partition,
        amount,
    )
}

/// The standard partition for a binary (YES/NO) market.
pub fn binary_partition() -> [u128; 2] {
    [1, 2]
}

fn ctf_position_calldata(
    sig: &str,
    collateral: &str,
    condition_id: &str,
    partition: &[u128],
    amount: u128,
) -> ExchangeResult<Vec<u8>> {
    let mut data = Vec::new();
    data.extend_from_slice(&selector(sig));
    // Head (5 static words): collateral, parentCollectionId(0), conditionId,
    // offset-to-partition, amount.
    data.extend_from_slice(&address_word(collateral)?);
    data.extend_from_slice(&[0u8; 32]); // parentCollectionId = 0x00..0
    data.extend_from_slice(&bytes32_word(condition_id)?);
    // Dynamic array offset = 5 words * 32 bytes.
    data.extend_from_slice(&u128_word(5 * 32));
    data.extend_from_slice(&u128_word(amount));
    // Tail: partition length + elements.
    data.extend_from_slice(&u128_word(partition.len() as u128));
    for element in partition {
        data.extend_from_slice(&u128_word(*element));
    }
    Ok(data)
}

fn address_word(value: &str) -> ExchangeResult<[u8; 32]> {
    let stripped = value.strip_prefix("0x").unwrap_or(value);
    let bytes = hex::decode(stripped).map_err(|e| format!("bad address hex: {e}"))?;
    if bytes.len() != 20 {
        return Err("address must be exactly 20 bytes".into());
    }
    let mut word = [0u8; 32];
    word[12..].copy_from_slice(&bytes);
    Ok(word)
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

fn u128_word(value: u128) -> [u8; 32] {
    let mut word = [0u8; 32];
    word[16..].copy_from_slice(&value.to_be_bytes());
    word
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn approve_selector_is_canonical() {
        // Well-known ERC-20 approve selector 0x095ea7b3.
        let data = erc20_approve_calldata("0x2791Bca1f2de4661ED88A30C99A7a9449Aa84174", 1_000_000)
            .unwrap();
        assert_eq!(&data[..4], &[0x09, 0x5e, 0xa7, 0xb3]);
        // 4 + 2 words.
        assert_eq!(data.len(), 4 + 64);
        // amount right-aligned in the last word.
        assert_eq!(&data[data.len() - 3..], &[0x0f, 0x42, 0x40]); // 1_000_000
    }

    #[test]
    fn split_calldata_layout_is_abi_correct() {
        let condition = format!("0x{}", "ab".repeat(32)); // 32-byte conditionId
        let data = split_position_calldata(
            USDC_COLLATERAL,
            &condition,
            &binary_partition(),
            5_000_000,
        )
        .unwrap();
        // selector + 5 head words + (len + 2 elements) tail words = 4 + 8*32.
        assert_eq!(data.len(), 4 + 8 * 32);
        let word = |i: usize| &data[4 + i * 32..4 + (i + 1) * 32];
        // parentCollectionId (word 1) is all zero.
        assert!(word(1).iter().all(|b| *b == 0));
        // conditionId (word 2) is the 0xab..ab bytes32.
        assert!(word(2).iter().all(|b| *b == 0xab));
        // dynamic-array offset (word 3) = 160.
        assert_eq!(word(3)[31], 160);
        // amount (word 4) = 5_000_000.
        assert_eq!(&word(4)[29..], &[0x4c, 0x4b, 0x40]);
        // partition length (word 5) = 2, elements 1 and 2 (words 6,7).
        assert_eq!(word(5)[31], 2);
        assert_eq!(word(6)[31], 1);
        assert_eq!(word(7)[31], 2);
    }

    #[test]
    fn split_and_merge_differ_only_in_selector() {
        let condition = format!("0x{}", "cd".repeat(32));
        let split =
            split_position_calldata(USDC_COLLATERAL, &condition, &binary_partition(), 1_000_000)
                .unwrap();
        let merge =
            merge_positions_calldata(USDC_COLLATERAL, &condition, &binary_partition(), 1_000_000)
                .unwrap();
        assert_ne!(&split[..4], &merge[..4], "different function selectors");
        assert_eq!(&split[4..], &merge[4..], "identical argument encoding");
    }

    #[test]
    fn rejects_malformed_condition_id() {
        assert!(split_position_calldata(USDC_COLLATERAL, "0x1234", &binary_partition(), 1).is_err());
    }
}
