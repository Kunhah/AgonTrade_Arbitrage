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
/// CTF Exchange — the CLOB settlement contract. Must hold an ERC-20 allowance
/// (collateral) and ERC-1155 operator approval (outcome tokens) or every order
/// silently fails to settle.
pub const CTF_EXCHANGE: &str = "0x4bFb41d5B3570DeFd03C39a9A4D8dE6Bd8B8982E";
/// Neg-risk CTF Exchange — same role for neg-risk markets.
pub const NEG_RISK_CTF_EXCHANGE: &str = "0xC5d563A36AE78145C45a50134d48A1215220f80a";
/// Native (circle-issued) USDC on Polygon — distinct from the USDC.e
/// collateral Polymarket settles in. Held for balance display / swaps only.
pub const NATIVE_USDC: &str = "0x3c499c542cEF5E3811e1192ce70d8cC03d5c3359";

/// Every contract that needs an ERC-20 (collateral) allowance to trade.
pub const ERC20_SPENDERS: [&str; 4] = [
    CTF_EXCHANGE,
    NEG_RISK_CTF_EXCHANGE,
    NEG_RISK_ADAPTER,
    CONDITIONAL_TOKENS,
];

/// Every contract that needs ERC-1155 operator approval over outcome tokens.
pub const ERC1155_OPERATORS: [&str; 3] =
    [CTF_EXCHANGE, NEG_RISK_CTF_EXCHANGE, NEG_RISK_ADAPTER];

/// `type(uint256).max` — the standard "infinite" ERC-20 approval amount.
pub const MAX_UINT256: [u8; 32] = [0xff; 32];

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

/// ERC-20 `approve(address,uint256)` for the max uint256 ("infinite") amount.
/// Polymarket's own UI approves this way; re-approving every trade would burn
/// gas for no benefit.
pub fn erc20_approve_max_calldata(spender: &str) -> ExchangeResult<Vec<u8>> {
    let mut data = Vec::with_capacity(4 + 64);
    data.extend_from_slice(&selector("approve(address,uint256)"));
    data.extend_from_slice(&address_word(spender)?);
    data.extend_from_slice(&MAX_UINT256);
    Ok(data)
}

/// ERC-1155 `setApprovalForAll(address,bool)` — grants an operator the right to
/// move *all* of our outcome tokens. Required by both exchanges and the
/// NegRiskAdapter before any sell or merge can settle.
pub fn erc1155_set_approval_calldata(operator: &str, approved: bool) -> ExchangeResult<Vec<u8>> {
    let mut data = Vec::with_capacity(4 + 64);
    data.extend_from_slice(&selector("setApprovalForAll(address,bool)"));
    data.extend_from_slice(&address_word(operator)?);
    data.extend_from_slice(&u128_word(u128::from(approved)));
    Ok(data)
}

/// `redeemPositions(address collateralToken, bytes32 parentCollectionId,
/// bytes32 conditionId, uint256[] indexSets)` — claims \$1 per winning share
/// after a market resolves. Note the ABI differs from split/merge: there is no
/// trailing `amount` (the contract redeems the caller's full balance).
pub fn redeem_positions_calldata(
    collateral: &str,
    condition_id: &str,
    index_sets: &[u128],
) -> ExchangeResult<Vec<u8>> {
    let mut data = Vec::new();
    data.extend_from_slice(&selector(
        "redeemPositions(address,bytes32,bytes32,uint256[])",
    ));
    // Head (4 static words): collateral, parentCollectionId(0), conditionId,
    // offset-to-indexSets.
    data.extend_from_slice(&address_word(collateral)?);
    data.extend_from_slice(&[0u8; 32]);
    data.extend_from_slice(&bytes32_word(condition_id)?);
    data.extend_from_slice(&u128_word(4 * 32));
    // Tail: array length + elements.
    data.extend_from_slice(&u128_word(index_sets.len() as u128));
    for element in index_sets {
        data.extend_from_slice(&u128_word(*element));
    }
    Ok(data)
}

/// NegRiskAdapter `redeemPositions(bytes32 conditionId, uint256[] amounts)` —
/// neg-risk markets redeem through the adapter with explicit per-outcome
/// amounts rather than index sets.
pub fn neg_risk_redeem_calldata(condition_id: &str, amounts: &[u128]) -> ExchangeResult<Vec<u8>> {
    let mut data = Vec::new();
    data.extend_from_slice(&selector("redeemPositions(bytes32,uint256[])"));
    data.extend_from_slice(&bytes32_word(condition_id)?);
    data.extend_from_slice(&u128_word(2 * 32));
    data.extend_from_slice(&u128_word(amounts.len() as u128));
    for amount in amounts {
        data.extend_from_slice(&u128_word(*amount));
    }
    Ok(data)
}

/// ERC-20 `balanceOf(address)` — read-only calldata for `eth_call`.
pub fn erc20_balance_of_calldata(owner: &str) -> ExchangeResult<Vec<u8>> {
    let mut data = Vec::with_capacity(4 + 32);
    data.extend_from_slice(&selector("balanceOf(address)"));
    data.extend_from_slice(&address_word(owner)?);
    Ok(data)
}

/// ERC-20 `allowance(address,address)` — read-only calldata for `eth_call`.
pub fn erc20_allowance_calldata(owner: &str, spender: &str) -> ExchangeResult<Vec<u8>> {
    let mut data = Vec::with_capacity(4 + 64);
    data.extend_from_slice(&selector("allowance(address,address)"));
    data.extend_from_slice(&address_word(owner)?);
    data.extend_from_slice(&address_word(spender)?);
    Ok(data)
}

/// ERC-1155 `balanceOf(address,uint256)` — outcome-token balance for one
/// CLOB token id. Token ids exceed u128, so they're passed as a decimal string
/// and encoded as a full 32-byte word.
pub fn erc1155_balance_of_calldata(owner: &str, token_id: &str) -> ExchangeResult<Vec<u8>> {
    let mut data = Vec::with_capacity(4 + 64);
    data.extend_from_slice(&selector("balanceOf(address,uint256)"));
    data.extend_from_slice(&address_word(owner)?);
    data.extend_from_slice(&uint256_word_from_decimal(token_id)?);
    Ok(data)
}

/// ERC-1155 `isApprovedForAll(address,address)` — read-only calldata.
pub fn erc1155_is_approved_calldata(owner: &str, operator: &str) -> ExchangeResult<Vec<u8>> {
    let mut data = Vec::with_capacity(4 + 64);
    data.extend_from_slice(&selector("isApprovedForAll(address,address)"));
    data.extend_from_slice(&address_word(owner)?);
    data.extend_from_slice(&address_word(operator)?);
    Ok(data)
}

/// Encode a base-10 integer string (a CLOB token id — up to 2^256) as one
/// right-aligned ABI word. Token ids overflow u128, so we do the base-256
/// conversion by hand rather than parsing into a primitive.
pub fn uint256_word_from_decimal(value: &str) -> ExchangeResult<[u8; 32]> {
    let trimmed = value.trim();
    if trimmed.is_empty() || !trimmed.bytes().all(|b| b.is_ascii_digit()) {
        return Err(format!("token id must be a base-10 integer, got '{value}'").into());
    }
    // Big-endian byte accumulator: word = word*10 + digit, carried by hand.
    let mut word = [0u8; 32];
    for digit in trimmed.bytes().map(|b| u16::from(b - b'0')) {
        let mut carry = digit;
        for byte in word.iter_mut().rev() {
            let product = u16::from(*byte) * 10 + carry;
            *byte = (product & 0xff) as u8;
            carry = product >> 8;
        }
        if carry != 0 {
            return Err("token id overflows uint256".into());
        }
    }
    Ok(word)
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

    #[test]
    fn approve_max_sets_every_bit() {
        let data = erc20_approve_max_calldata(CTF_EXCHANGE).unwrap();
        assert_eq!(&data[..4], &[0x09, 0x5e, 0xa7, 0xb3]);
        assert!(data[36..].iter().all(|b| *b == 0xff), "amount = 2^256-1");
    }

    #[test]
    fn set_approval_for_all_encodes_bool_as_word() {
        let on = erc1155_set_approval_calldata(CTF_EXCHANGE, true).unwrap();
        let off = erc1155_set_approval_calldata(CTF_EXCHANGE, false).unwrap();
        // ERC-1155 setApprovalForAll selector is 0xa22cb465.
        assert_eq!(&on[..4], &[0xa2, 0x2c, 0xb4, 0x65]);
        assert_eq!(on[on.len() - 1], 1);
        assert_eq!(off[off.len() - 1], 0);
    }

    #[test]
    fn redeem_omits_amount_word() {
        let condition = format!("0x{}", "ab".repeat(32));
        let data = redeem_positions_calldata(USDC_COLLATERAL, &condition, &binary_partition())
            .unwrap();
        // selector + 4 head words + (len + 2 elements) = 4 + 7*32. One word
        // shorter than split/merge because redeemPositions takes no amount.
        assert_eq!(data.len(), 4 + 7 * 32);
        let word = |i: usize| &data[4 + i * 32..4 + (i + 1) * 32];
        assert!(word(1).iter().all(|b| *b == 0), "parentCollectionId = 0");
        assert!(word(2).iter().all(|b| *b == 0xab), "conditionId");
        assert_eq!(word(3)[31], 128, "offset to indexSets = 4 words");
        assert_eq!(word(4)[31], 2, "indexSets length");
    }

    #[test]
    fn token_id_decodes_beyond_u128() {
        // 2^128 — one past what a u128 can hold; must still encode exactly.
        let word = uint256_word_from_decimal("340282366920938463463374607431768211456").unwrap();
        let mut expected = [0u8; 32];
        expected[15] = 1;
        assert_eq!(word, expected);
        // Small values are right-aligned.
        assert_eq!(uint256_word_from_decimal("255").unwrap()[31], 255);
        // Real Polymarket token ids are ~77-digit decimals; they must not error.
        assert!(uint256_word_from_decimal(&"9".repeat(70)).is_ok());
        // Garbage is rejected rather than silently encoding as zero.
        assert!(uint256_word_from_decimal("0xdead").is_err());
        assert!(uint256_word_from_decimal("").is_err());
        // Genuine overflow (2^256) is caught, not wrapped.
        assert!(uint256_word_from_decimal(&"9".repeat(78)).is_err());
    }
}
