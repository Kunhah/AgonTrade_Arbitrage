//! Deposit-wallet forensics probe - closes the Phase-2 "approve once" pivot.
//!
//! The custody research (see `POLYMARKET_CUSTODY.md`) established that a
//! Polymarket **deposit wallet** is a standard `GnosisSafeProxy` with a
//! **custom** EIP-1271 signature handler (ERC-7739 `TypedDataSign`, domain
//! `name="DepositWallet"`). Whether the "sign once, bot trades hands-off,
//! non-custodial" model (D3) is actually **withdraw-safe** turns on one
//! contract detail we could not read from public sources:
//!
//! > does the deposit wallet authorize a **non-owner** key as the order signer
//! > (-> can sign orders, cannot move funds = withdraw-safe), or must the signer
//! > be a **Safe owner** (-> can also withdraw = custody)?
//!
//! The answer lives in the deposit wallet's **fallback handler** contract - the
//! thing whose `isValidSignature` the CLOB calls. This probe reads that address
//! (and the singleton, guard, owners, threshold) straight off-chain so the
//! operator can pull the handler's verified source and read its delegation
//! logic. It is **read-only** - one RPC endpoint, no funds, no gate - so it is
//! safe to run against any real deposit wallet.
//!
//! Run it with `ARB_RUN_MODE=probe-deposit-wallet` and
//! `POLYMARKET_PROBE_WALLET=<deposit wallet address>`.
//!
//! What it does NOT do: it cannot by itself *prove* withdraw-safety, because
//! that requires either reading the handler's source (which this hands you the
//! address for) or an on-chain register-signer-then-attempt-transfer test whose
//! registration interface is exactly the unknown we're chasing. This narrows
//! the question from "unknown contract" to "read THIS contract".

use serde_json::{Value, json};

use crate::exchanges::http_client::build_low_latency_client;
use crate::exchanges::onchain::selector;
use crate::exchanges::traits::ExchangeResult;

/// Gnosis Safe stores its fallback handler at a fixed slot,
/// `keccak256("fallback_manager.handler.address")`. Hard-coded for a read
/// without a keccak call; a test recomputes it so a wrong constant can't slip
/// through.
pub const FALLBACK_HANDLER_SLOT: &str =
    "0x6c9a6c4a39284e37ed1cf53d337577d14212a4870fb976a4366c693b939918d5";

/// `keccak256("guard_manager.guard.address")` - a Safe guard, if set, can
/// restrict what even owners are allowed to execute. Relevant because a guard
/// is one way a deposit wallet could be withdraw-restricted.
pub const GUARD_SLOT: &str = "0x4a204f620c8c5ccdca3fd54d003badd85ba500436a431f0cbda4f558c93c34c8";

/// The Safe singleton/masterCopy is stored at slot 0.
pub const MASTERCOPY_SLOT: &str =
    "0x0000000000000000000000000000000000000000000000000000000000000000";

/// Canonical Gnosis Safe `CompatibilityFallbackHandler` deployments. If a
/// deposit wallet points at one of these, its `isValidSignature` is the **stock
/// owner-only** implementation - i.e. no non-owner order-signer, so D3 would not
/// be withdraw-safe through the handler. Anything else is a **custom** handler
/// and is exactly the contract to read. Treated as a hint, not gospel: the
/// verdict always tells the operator to read the handler source regardless.
const KNOWN_STOCK_HANDLERS: &[&str] = &[
    "0xf48f2b2d2a534e402487b3ee7c18c33aec0fe5e4", // CompatibilityFallbackHandler 1.3.0
    "0x2a15de4410d4c8af0a7b6c12803120f43c42b820", // CompatibilityFallbackHandler 1.3.0 (eip155)
    "0x2dd68b007b46fbe91b9a7c3eda5a7a1063cb5b47", // CompatibilityFallbackHandler 1.4.1
];

/// What the on-chain read found about a deposit wallet.
#[derive(Debug, Clone, serde::Serialize)]
pub struct DepositWalletReport {
    pub wallet: String,
    /// Safe singleton (implementation) the proxy delegates to.
    pub master_copy: String,
    /// The custom (or stock) EIP-1271 handler - the contract to read.
    pub fallback_handler: String,
    /// Zero address when no guard is set.
    pub guard: String,
    pub owners: Vec<String>,
    pub threshold: u64,
    /// True when `fallback_handler` matches a known stock Safe handler.
    pub handler_is_known_stock: bool,
}

/// The probe's read of whether withdraw-safe non-owner delegation looks
/// plausible, and what to do next.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct ProbeVerdict {
    pub summary: &'static str,
    pub detail: String,
    /// The single next action that resolves the pivot.
    pub next: String,
}

/// Interpret a report (and an optional candidate session-signer we'd want to
/// delegate to) into a verdict. Pure, so the decision logic is unit-tested.
pub fn verdict(report: &DepositWalletReport, candidate_signer: Option<&str>) -> ProbeVerdict {
    let candidate_is_owner = candidate_signer
        .map(|c| {
            let c = c.to_ascii_lowercase();
            report.owners.iter().any(|o| o.to_ascii_lowercase() == c)
        })
        .unwrap_or(false);

    if candidate_is_owner {
        return ProbeVerdict {
            summary: "NOT withdraw-safe (candidate is a Safe owner)",
            detail:
                "The signer you'd delegate to is an OWNER of this Safe. A Safe owner can execute \
                 arbitrary transactions, including moving funds out - so delegating to it is \
                 custody, not a scoped trade-only session signer."
                    .into(),
            next: "Use a NON-owner key as the session signer, then re-run the probe.".into(),
        };
    }

    if report.handler_is_known_stock {
        return ProbeVerdict {
            summary: "Likely NOT withdraw-safe via the handler (stock Safe fallback)",
            detail: format!(
                "The fallback handler {} matches a canonical Gnosis Safe CompatibilityFallbackHandler, \
                 whose isValidSignature validates OWNER signatures only. A non-owner session signer \
                 would not be accepted, so hands-off delegation here needs owner rights (custody) or \
                 a guard/module - check the guard below.",
                report.fallback_handler
            ),
            next: if is_zero_address(&report.guard) {
                "No guard set. Non-owner order signing is not supported by a stock handler -> prefer \
                 D1 (user runs the signer), or D2 (custom module)."
                    .into()
            } else {
                format!(
                    "A guard IS set ({}). Read its source - a guard can restrict owners to \
                     trade-only, which would make even the owner path withdraw-safe.",
                    report.guard
                )
            },
        };
    }

    // Custom handler + non-owner candidate: this is the promising case.
    ProbeVerdict {
        summary: "Custom handler - withdraw-safe delegation is PLAUSIBLE, read the source",
        detail: format!(
            "The fallback handler {} is NOT a known stock Safe handler, so its isValidSignature is \
             custom (consistent with the ERC-7739 \"DepositWallet\" domain). It MAY authorize a \
             non-owner order signer scoped to trading. That is the whole question.",
            report.fallback_handler
        ),
        next: format!(
            "Read the verified source at https://polygonscan.com/address/{}#code - look for a \
             settable, non-owner signer/delegate role and confirm it CANNOT execute transfers. \
             If present, D3 (approve-once) is real; confirm with an on-chain register-then-\
             attempt-transfer test.",
            report.fallback_handler
        ),
    }
}

/// True for the 20-byte zero address in any hex form.
fn is_zero_address(addr: &str) -> bool {
    let h = addr.strip_prefix("0x").unwrap_or(addr);
    h.chars().all(|c| c == '0')
}

/// Read a deposit wallet's configuration over JSON-RPC. Read-only.
pub async fn probe(rpc_url: &str, wallet: &str) -> ExchangeResult<DepositWalletReport> {
    let http = build_low_latency_client();

    let master_copy = read_address_slot(&http, rpc_url, wallet, MASTERCOPY_SLOT).await?;
    let fallback_handler = read_address_slot(&http, rpc_url, wallet, FALLBACK_HANDLER_SLOT).await?;
    let guard = read_address_slot(&http, rpc_url, wallet, GUARD_SLOT).await?;
    let owners = call_address_array(&http, rpc_url, wallet, "getOwners()").await?;
    let threshold = call_u64(&http, rpc_url, wallet, "getThreshold()").await?;

    let handler_is_known_stock = KNOWN_STOCK_HANDLERS
        .iter()
        .any(|h| h.eq_ignore_ascii_case(&fallback_handler));

    Ok(DepositWalletReport {
        wallet: wallet.to_string(),
        master_copy,
        fallback_handler,
        guard,
        owners,
        threshold,
        handler_is_known_stock,
    })
}

/// Entry point for `ARB_RUN_MODE=probe-deposit-wallet`.
pub async fn run_from_env() -> anyhow::Result<()> {
    let rpc_url = std::env::var("POLYMARKET_RPC_URL")
        .map_err(|_| anyhow::anyhow!("set POLYMARKET_RPC_URL to a Polygon RPC endpoint"))?;
    let wallet = std::env::var("POLYMARKET_PROBE_WALLET").map_err(|_| {
        anyhow::anyhow!("set POLYMARKET_PROBE_WALLET to the deposit-wallet address to inspect")
    })?;
    let candidate = std::env::var("POLYMARKET_PROBE_CANDIDATE_SIGNER").ok();

    let report = probe(&rpc_url, &wallet)
        .await
        .map_err(|e| anyhow::anyhow!("probe failed: {e}"))?;
    let verdict = verdict(&report, candidate.as_deref());

    let mut out = String::from("\n=== Polymarket deposit-wallet probe ===\n");
    out.push_str(&format!("  wallet:           {}\n", report.wallet));
    out.push_str(&format!("  singleton:        {}\n", report.master_copy));
    out.push_str(&format!(
        "  fallback handler: {}{}\n",
        report.fallback_handler,
        if report.handler_is_known_stock {
            "  (stock Safe handler)"
        } else {
            "  (CUSTOM - read this)"
        }
    ));
    out.push_str(&format!(
        "  guard:            {}\n",
        if is_zero_address(&report.guard) {
            "none"
        } else {
            &report.guard
        }
    ));
    out.push_str(&format!("  threshold:        {}\n", report.threshold));
    out.push_str(&format!(
        "  owners:           {}\n",
        report.owners.join(", ")
    ));
    out.push_str(&format!(
        "\n  VERDICT: {}\n  {}\n  NEXT: {}\n",
        verdict.summary, verdict.detail, verdict.next
    ));
    tracing::warn!("{out}");
    Ok(())
}

// --- RPC plumbing -----------------------------------------------------------

async fn rpc(
    http: &reqwest::Client,
    rpc_url: &str,
    method: &str,
    params: Value,
) -> ExchangeResult<Value> {
    let body = json!({ "jsonrpc": "2.0", "id": 1, "method": method, "params": params });
    let resp = http.post(rpc_url).json(&body).send().await?;
    let json: Value = resp.json().await?;
    if let Some(err) = json.get("error") {
        return Err(format!("rpc {method} error: {err}").into());
    }
    Ok(json.get("result").cloned().unwrap_or(Value::Null))
}

/// Read a storage slot and interpret the low 20 bytes as an address.
async fn read_address_slot(
    http: &reqwest::Client,
    rpc_url: &str,
    wallet: &str,
    slot: &str,
) -> ExchangeResult<String> {
    let raw = rpc(
        http,
        rpc_url,
        "eth_getStorageAt",
        json!([wallet, slot, "latest"]),
    )
    .await?
    .as_str()
    .ok_or("eth_getStorageAt: expected hex result")?
    .to_string();
    Ok(address_from_word(&raw))
}

/// `eth_call` a zero-arg getter returning `address[]`, decoding the addresses.
async fn call_address_array(
    http: &reqwest::Client,
    rpc_url: &str,
    wallet: &str,
    sig: &str,
) -> ExchangeResult<Vec<String>> {
    let data = format!("0x{}", hex::encode(selector(sig)));
    let raw = rpc(
        http,
        rpc_url,
        "eth_call",
        json!([{ "to": wallet, "data": data }, "latest"]),
    )
    .await?
    .as_str()
    .ok_or("eth_call: expected hex result")?
    .to_string();
    Ok(decode_address_array(&raw))
}

/// `eth_call` a zero-arg getter returning a uint, as u64 (saturating).
async fn call_u64(
    http: &reqwest::Client,
    rpc_url: &str,
    wallet: &str,
    sig: &str,
) -> ExchangeResult<u64> {
    let data = format!("0x{}", hex::encode(selector(sig)));
    let raw = rpc(
        http,
        rpc_url,
        "eth_call",
        json!([{ "to": wallet, "data": data }, "latest"]),
    )
    .await?
    .as_str()
    .ok_or("eth_call: expected hex result")?
    .to_string();
    let hex = raw.strip_prefix("0x").unwrap_or(&raw);
    let trimmed = hex.trim_start_matches('0');
    if trimmed.is_empty() {
        return Ok(0);
    }
    Ok(u64::from_str_radix(trimmed, 16).unwrap_or(u64::MAX))
}

/// The low 20 bytes of a 32-byte ABI word as a `0x...` address.
fn address_from_word(word_hex: &str) -> String {
    let h = word_hex.strip_prefix("0x").unwrap_or(word_hex);
    // A 32-byte word is 64 hex chars; the address is the last 40.
    let addr = if h.len() >= 40 { &h[h.len() - 40..] } else { h };
    format!("0x{}", addr.to_ascii_lowercase())
}

/// Decode an ABI-encoded `address[]` return: [offset][len][addr...].
fn decode_address_array(hex_result: &str) -> Vec<String> {
    let h = hex_result.strip_prefix("0x").unwrap_or(hex_result);
    // Need at least offset (32) + length (32) words.
    if h.len() < 128 {
        return Vec::new();
    }
    // Word 1 is the array length (word 0 is the offset, always 0x20 here).
    let len = usize::from_str_radix(h[64..128].trim_start_matches('0'), 16).unwrap_or(0);
    let mut out = Vec::with_capacity(len);
    for i in 0..len {
        let start = 128 + i * 64;
        let end = start + 64;
        if end > h.len() {
            break;
        }
        out.push(address_from_word(&h[start..end]));
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use sha3::{Digest, Keccak256};

    fn keccak_hex(preimage: &str) -> String {
        let mut h = Keccak256::new();
        h.update(preimage.as_bytes());
        format!("0x{}", hex::encode(h.finalize()))
    }

    #[test]
    fn safe_storage_slots_are_the_real_keccak_constants() {
        // A wrong hard-coded slot would silently read garbage, so pin them to
        // the actual keccak of the Safe's storage keys.
        assert_eq!(
            keccak_hex("fallback_manager.handler.address"),
            FALLBACK_HANDLER_SLOT
        );
        assert_eq!(keccak_hex("guard_manager.guard.address"), GUARD_SLOT);
    }

    #[test]
    fn address_is_the_low_20_bytes_of_the_word() {
        let word = "0x000000000000000000000000f48f2b2d2a534e402487b3ee7c18c33aec0fe5e4";
        assert_eq!(
            address_from_word(word),
            "0xf48f2b2d2a534e402487b3ee7c18c33aec0fe5e4"
        );
        // A short/empty word doesn't panic.
        assert_eq!(address_from_word("0x00"), "0x00");
    }

    #[test]
    fn decodes_a_two_owner_array() {
        // offset=0x20, len=2, then two addresses.
        let a = "000000000000000000000000aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
        let b = "000000000000000000000000bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
        let result = format!(
            "0x{}{}{}{}",
            "0000000000000000000000000000000000000000000000000000000000000020",
            "0000000000000000000000000000000000000000000000000000000000000002",
            a,
            b,
        );
        let owners = decode_address_array(&result);
        assert_eq!(owners.len(), 2);
        assert_eq!(owners[0], "0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa");
        assert_eq!(owners[1], "0xbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb");
    }

    #[test]
    fn decodes_empty_and_malformed_arrays_without_panicking() {
        assert!(decode_address_array("0x").is_empty());
        assert!(decode_address_array("0xdead").is_empty());
        let empty = format!(
            "0x{}{}",
            "0000000000000000000000000000000000000000000000000000000000000020",
            "0000000000000000000000000000000000000000000000000000000000000000",
        );
        assert!(decode_address_array(&empty).is_empty());
    }

    fn report(handler: &str, owners: &[&str], guard: &str) -> DepositWalletReport {
        DepositWalletReport {
            wallet: "0xwallet".into(),
            master_copy: "0xsingleton".into(),
            fallback_handler: handler.into(),
            guard: guard.into(),
            owners: owners.iter().map(|s| s.to_string()).collect(),
            threshold: 1,
            handler_is_known_stock: KNOWN_STOCK_HANDLERS
                .iter()
                .any(|h| h.eq_ignore_ascii_case(handler)),
        }
    }

    const ZERO: &str = "0x0000000000000000000000000000000000000000";

    #[test]
    fn candidate_that_is_an_owner_is_flagged_as_custody() {
        let r = report("0xcustomhandler", &["0xOWNER1", "0xowner2"], ZERO);
        let v = verdict(&r, Some("0xowner1"));
        assert!(v.summary.contains("NOT withdraw-safe"));
        assert!(v.summary.contains("owner"));
    }

    #[test]
    fn stock_handler_without_guard_points_away_from_delegation() {
        let r = report(KNOWN_STOCK_HANDLERS[0], &["0xowner1"], ZERO);
        let v = verdict(&r, Some("0xnonowner"));
        assert!(v.summary.contains("NOT withdraw-safe"));
        assert!(v.next.contains("D1"), "should steer to D1: {}", v.next);
    }

    #[test]
    fn stock_handler_with_a_guard_flags_the_guard_to_read() {
        let guard = "0x1111111111111111111111111111111111111111";
        let r = report(KNOWN_STOCK_HANDLERS[0], &["0xowner1"], guard);
        let v = verdict(&r, Some("0xnonowner"));
        assert!(v.next.to_lowercase().contains("guard"));
        assert!(v.next.contains(guard));
    }

    #[test]
    fn custom_handler_with_a_nonowner_candidate_is_the_promising_case() {
        let r = report("0xCustomDepositWalletHandler", &["0xowner1"], ZERO);
        let v = verdict(&r, Some("0xnonowner"));
        assert!(v.summary.contains("PLAUSIBLE"));
        // It must hand the operator the exact contract to read.
        assert!(
            v.next
                .contains("polygonscan.com/address/0xCustomDepositWalletHandler")
        );
    }

    #[test]
    fn zero_address_detection() {
        assert!(is_zero_address(ZERO));
        assert!(is_zero_address(
            "0x0000000000000000000000000000000000000000"
        ));
        assert!(!is_zero_address(
            "0x1111111111111111111111111111111111111111"
        ));
    }
}
