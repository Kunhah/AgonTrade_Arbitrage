//! Polymarket LIVE execution - operator-signed CLOB orders + on-chain CTF
//! split/merge to realize a binary prediction-arb immediately.
//!
//! This is the real-money path behind [`crate::prediction`]'s paper detection.
//! It is **hard-gated**: nothing here runs unless a full [`PolymarketLiveConfig`]
//! is present (operator key + API creds + Polygon RPC) AND
//! `POLYMARKET_LIVE_ENABLED=true`. The scanner never calls it unless explicitly
//! enabled; paper stays the default.
//!
//! Flow for a `BinaryUnderpriced` opportunity (buy set below \$1):
//!   1. FOK-buy YES and FOK-buy NO on the CLOB (operator-signed EIP-712 orders).
//!   2. `mergePositions` the resulting full set on the ConditionalTokens
//!      contract -> exactly \$1 collateral per set, locking `\$1 - cost`.
//! For `BinaryOverpriced` (bid sum > \$1): `splitPosition` \$1 -> set, then
//! FOK-sell both legs. Neg-risk baskets execute the CLOB legs only (their
//! on-chain merge goes through the NegRiskAdapter, which is not wired yet).
//!
//! NOT END-TO-END VERIFIED - see the warnings in [`crate::exchanges::polymarket_sign`]
//! and [`crate::exchanges::polymarket_ctf`]. Validate against py-clob-client and a
//! tiny live order before trusting real funds. The Polygon tx builder below is
//! standard EIP-155 legacy signing, unit-tested for encoding but never broadcast
//! in CI.

use rust_decimal::Decimal;
use secp256k1::{Message, Secp256k1, SecretKey};
use serde_json::{Value, json};
use sha3::{Digest, Keccak256};

use crate::exchanges::http_client::build_low_latency_client;
use crate::exchanges::polymarket_ctf as ctf;
use crate::exchanges::polymarket_sign::{
    self as sign, ClobOrder, ClobSide, ExchangeDomain, L2Headers,
};
use crate::exchanges::traits::ExchangeResult;
use crate::prediction::{PredictionOpportunity, PredictionSide, PredictionStrategy};

/// All credentials + endpoints the live path needs. Loaded from env; `from_env`
/// returns `None` unless every required field is present, so a partial setup
/// can never accidentally place an order.
#[derive(Clone)]
pub struct PolymarketLiveConfig {
    /// Operator Polygon key - signs both EIP-712 orders and CTF txs.
    pub operator_key: SecretKey,
    pub operator_address: [u8; 20],
    /// CLOB L2 API credentials (derive once via `POST /auth/api-key`).
    pub api_key: String,
    pub api_secret: String,
    pub api_passphrase: String,
    /// Polygon JSON-RPC endpoint for CTF split/merge + approvals.
    pub rpc_url: String,
    /// Collateral token (USDC) address - overridable for the V2 collateral.
    pub collateral: String,
    /// Hard master switch. Must be true or nothing executes.
    pub live_enabled: bool,
    /// The order **maker/funder** - the wallet whose balance settles the order.
    /// For the house EOA path this equals `operator_address`; for a D3 deposit
    /// wallet it is the user's deposit wallet (funds never leave it), while
    /// `operator_address` remains the session *signer*.
    pub funder: [u8; 20],
    /// How the CLOB verifies the signature. `Eoa` = house path; `Poly1271` =
    /// deposit-wallet delegated signing (D3).
    pub signature_type: sign::SignatureType,
    /// Gate for the D3 signing path specifically. The ERC-7739 wrapping in
    /// [`sign_order_poly1271`](sign::sign_order_poly1271) is NOT byte-verified
    /// against a real deposit wallet, so a `Poly1271` order refuses to submit
    /// unless an operator has set `POLYMARKET_DELEGATION_VERIFIED=true` after
    /// confirming the path (probe + KAT). `Eoa` orders ignore this.
    pub delegation_verified: bool,
}

impl std::fmt::Debug for PolymarketLiveConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // Never print secrets.
        f.debug_struct("PolymarketLiveConfig")
            .field(
                "operator_address",
                &format!("0x{}", hex::encode(self.operator_address)),
            )
            .field("api_key", &"***")
            .field("rpc_url", &self.rpc_url)
            .field("live_enabled", &self.live_enabled)
            .finish()
    }
}

impl PolymarketLiveConfig {
    /// Build from env. Returns `None` (live path disabled) unless the operator
    /// key + all three API creds + an RPC URL are present.
    pub fn from_env() -> Option<Self> {
        let key_hex = std::env::var("POLYMARKET_OPERATOR_KEY").ok()?;
        let operator_key = sign::parse_private_key(&key_hex).ok()?;
        let operator_address = sign::address_from_key(&operator_key);
        let api_key = std::env::var("POLYMARKET_API_KEY").ok()?;
        let api_secret = std::env::var("POLYMARKET_API_SECRET").ok()?;
        let api_passphrase = std::env::var("POLYMARKET_API_PASSPHRASE").ok()?;
        let rpc_url = std::env::var("POLYMARKET_RPC_URL").ok()?;
        let collateral = std::env::var("POLYMARKET_COLLATERAL")
            .unwrap_or_else(|_| ctf::USDC_COLLATERAL.to_string());
        let live_enabled = std::env::var("POLYMARKET_LIVE_ENABLED")
            .map(|v| matches!(v.trim().to_ascii_lowercase().as_str(), "1" | "true" | "yes"))
            .unwrap_or(false);
        let delegation_verified = std::env::var("POLYMARKET_DELEGATION_VERIFIED")
            .map(|v| matches!(v.trim().to_ascii_lowercase().as_str(), "1" | "true" | "yes"))
            .unwrap_or(false);
        Some(Self {
            operator_key,
            operator_address,
            api_key,
            api_secret,
            api_passphrase,
            rpc_url,
            collateral,
            live_enabled,
            // House path by default: the operator IS the funder, EOA signing.
            funder: operator_address,
            signature_type: sign::SignatureType::Eoa,
            delegation_verified,
        })
    }

    /// Derive a per-user delegated (D3) config from this house/operator config:
    /// same session-signer key + API creds, but the maker/funder becomes the
    /// user's deposit wallet and signing switches to POLY_1271. Funds settle
    /// against the deposit wallet; the session signer can only trade.
    pub fn delegated_for(&self, deposit_wallet: [u8; 20]) -> Self {
        Self {
            funder: deposit_wallet,
            signature_type: sign::SignatureType::Poly1271,
            ..self.clone()
        }
    }
}

/// Result of a single leg or on-chain step.
#[derive(Debug, Clone)]
pub struct StepReport {
    pub label: String,
    pub reference: String,
}

/// Outcome of one CLOB order submission. A 2xx HTTP response does NOT mean a
/// FOK order filled - Polymarket returns 200 with `success:false` /
/// `status:"unmatched"` for a killed FOK. `matched` is therefore the ONLY
/// signal callers may use to decide a leg is really filled; it is computed
/// fail-closed (see [`fok_matched`]).
#[derive(Debug, Clone)]
pub struct ClobFill {
    pub order_id: String,
    /// True only on an explicit venue "matched" signal. Fail-closed: an
    /// ambiguous or missing status is treated as NOT filled.
    pub matched: bool,
}

/// Decide, fail-closed, whether a FOK/immediate CLOB order actually matched.
/// Returns `true` ONLY on an explicit positive signal from the venue; a missing
/// or unrecognised status is treated as unfilled so a killed order can never be
/// mistaken for a fill (which would settle an on-chain position we don't hold).
fn fok_matched(parsed: &Value) -> bool {
    // An explicit `success:false` is a hard no.
    if parsed.get("success").and_then(Value::as_bool) == Some(false) {
        return false;
    }
    // Polymarket CLOB order status: "matched" | "live" | "delayed" | "unmatched".
    // For FOK only "matched" means filled; anything else (incl. absent) is unfilled.
    match parsed.get("status").and_then(Value::as_str) {
        Some(s) => s.eq_ignore_ascii_case("matched"),
        None => false,
    }
}

/// Outcome of executing one opportunity.
#[derive(Debug, Clone)]
pub struct ExecReport {
    pub steps: Vec<StepReport>,
}

/// Sign + submit one CLOB order. Returns the venue order id (or the raw
/// response body when no id field is present). `path` for the L2 HMAC is
/// `/order`; the signed body must be sent byte-for-byte as computed here.
pub async fn submit_clob_order(
    clob_base: &str,
    cfg: &PolymarketLiveConfig,
    token_id: &str,
    side: ClobSide,
    price: Decimal,
    size: Decimal,
    neg_risk: bool,
    order_type: &str,
) -> ExchangeResult<ClobFill> {
    let (maker_amount, taker_amount) = sign::amounts_for(side, price, size)?;
    // The order's `signer` field:
    //   * EOA        - the operator EOA (which equals the funder).
    //   * POLY_1271  - the DEPOSIT WALLET itself. The CLOB validates the wrapped
    //                  signature via isValidSignature on the maker/signer, and
    //                  rejects "signer address has to be the address of the API
    //                  KEY" when it isn't the funder (py-clob-client-v2 #77). The
    //                  ECDSA inside the wrapper is still the session key's.
    let order_signer = match cfg.signature_type {
        sign::SignatureType::Poly1271 => cfg.funder,
        _ => cfg.operator_address,
    };
    let order = ClobOrder {
        salt: random_salt(),
        maker: cfg.funder,
        signer: order_signer,
        taker: [0u8; 20],
        token_id: token_id.to_string(),
        maker_amount,
        taker_amount,
        expiration: 0,
        nonce: 0,
        fee_rate_bps: 0,
        side,
        signature_type: cfg.signature_type.as_u8(),
    };
    let domain = ExchangeDomain::for_market(neg_risk);
    let signature = match cfg.signature_type {
        sign::SignatureType::Eoa => sign::sign_order(&order, &domain, &cfg.operator_key)?,
        sign::SignatureType::Poly1271 => {
            // Hard gate: the ERC-7739 wrapping is not byte-verified, so a
            // delegated order refuses to submit until an operator confirms it.
            if !cfg.delegation_verified {
                return Err("polymarket: POLY_1271 delegated signing is not verified \
                     (set POLYMARKET_DELEGATION_VERIFIED=true only after confirming the \
                     ERC-7739 wrapping against a real deposit wallet)"
                    .into());
            }
            let deposit_domain = sign::DepositWalletDomain::for_wallet(cfg.funder);
            sign::sign_order_poly1271(&order, &domain, &deposit_domain, &cfg.operator_key)?
        }
        other => {
            return Err(format!(
                "polymarket: signature type {:?} not supported by this executor",
                other
            )
            .into());
        }
    };
    let body = sign::order_post_body(&order, &signature, &cfg.api_key, order_type);
    let body_str = serde_json::to_string(&body).map_err(|e| format!("serialize order: {e}"))?;

    // The API-key/L2 identity is the maker/funder - for a deposit wallet that is
    // the wallet, not the session signer (the SDK-bug fix, see POLYMARKET_CUSTODY.md).
    let timestamp = chrono::Utc::now().timestamp();
    let headers = L2Headers::build(
        &cfg.funder,
        &cfg.api_key,
        &cfg.api_secret,
        &cfg.api_passphrase,
        timestamp,
        "POST",
        "/order",
        &body_str,
    )?;

    let http = build_low_latency_client();
    let req = http
        .post(format!("{clob_base}/order"))
        .header("Content-Type", "application/json")
        .body(body_str);
    let resp = headers.apply(req).send().await?;
    let status = resp.status();
    let text = resp.text().await.unwrap_or_default();
    if !status.is_success() {
        return Err(format!("polymarket CLOB order rejected ({status}): {text}").into());
    }
    let parsed: Value = serde_json::from_str(&text).unwrap_or(Value::Null);
    let id = parsed
        .get("orderID")
        .or_else(|| parsed.get("orderId"))
        .or_else(|| parsed.get("id"))
        .and_then(Value::as_str)
        .map(str::to_string)
        .unwrap_or_else(|| text.clone());
    Ok(ClobFill {
        order_id: id,
        matched: fok_matched(&parsed),
    })
}

/// Generate a pseudo-random uint order salt from OS entropy.
fn random_salt() -> u128 {
    use rand::RngCore;
    let mut buf = [0u8; 16];
    rand::thread_rng().fill_bytes(&mut buf);
    u128::from_be_bytes(buf)
}

// ---------------------------------------------------------------------------
// Polygon EIP-155 legacy transaction signing + broadcast (self-contained)
// ---------------------------------------------------------------------------

/// Send a contract call (`to`, `calldata`, zero value) as a signed Polygon
/// legacy tx and return the tx hash. Fetches nonce + gas price over JSON-RPC.
pub async fn send_ctf_tx(
    cfg: &PolymarketLiveConfig,
    to: &str,
    calldata: &[u8],
) -> ExchangeResult<String> {
    let http = build_low_latency_client();
    let from = format!("0x{}", hex::encode(cfg.operator_address));
    let nonce = rpc_u128(
        &http,
        &cfg.rpc_url,
        "eth_getTransactionCount",
        json!([from, "pending"]),
    )
    .await?;
    let gas_price = rpc_u128(&http, &cfg.rpc_url, "eth_gasPrice", json!([])).await?;
    // Fixed gas limit generous enough for split/merge/approve; Polygon is cheap.
    let gas_limit: u128 = 400_000;

    let to_bytes = sign::parse_address(to)?;
    let raw = sign_legacy_tx(
        &cfg.operator_key,
        nonce,
        gas_price,
        gas_limit,
        &to_bytes,
        0,
        calldata,
        sign::CHAIN_ID as u128,
    )?;
    let raw_hex = format!("0x{}", hex::encode(raw));
    let hash = rpc_string(
        &http,
        &cfg.rpc_url,
        "eth_sendRawTransaction",
        json!([raw_hex]),
    )
    .await?;
    Ok(hash)
}

/// Minimal big-endian encoding of an integer (no leading zero bytes; empty for
/// zero) - the canonical RLP scalar form.
fn minimal_be(value: u128) -> Vec<u8> {
    if value == 0 {
        return Vec::new();
    }
    let bytes = value.to_be_bytes();
    let first = bytes.iter().position(|b| *b != 0).unwrap_or(bytes.len());
    bytes[first..].to_vec()
}

fn keccak(bytes: &[u8]) -> [u8; 32] {
    let mut h = Keccak256::new();
    h.update(bytes);
    h.finalize().into()
}

/// RLP-encode + EIP-155-sign a legacy transaction, returning the raw bytes to
/// broadcast via `eth_sendRawTransaction`.
fn sign_legacy_tx(
    key: &SecretKey,
    nonce: u128,
    gas_price: u128,
    gas_limit: u128,
    to: &[u8; 20],
    value: u128,
    data: &[u8],
    chain_id: u128,
) -> ExchangeResult<Vec<u8>> {
    // Unsigned RLP: [nonce, gasPrice, gasLimit, to, value, data, chainId, 0, 0]
    let mut unsigned = rlp::RlpStream::new_list(9);
    unsigned.append(&minimal_be(nonce));
    unsigned.append(&minimal_be(gas_price));
    unsigned.append(&minimal_be(gas_limit));
    unsigned.append(&to.as_slice());
    unsigned.append(&minimal_be(value));
    unsigned.append(&data);
    unsigned.append(&minimal_be(chain_id));
    unsigned.append(&minimal_be(0));
    unsigned.append(&minimal_be(0));
    let sighash = keccak(&unsigned.out());

    let secp = Secp256k1::new();
    let message = Message::from_digest(sighash);
    let sig = secp.sign_ecdsa_recoverable(message, key);
    let (rec_id, compact) = sig.serialize_compact();
    let rec: i32 = rec_id.into();
    // EIP-155: v = chainId*2 + 35 + recId
    let v = chain_id * 2 + 35 + rec as u128;
    let r = strip_leading_zeros(&compact[..32]);
    let s = strip_leading_zeros(&compact[32..]);

    // Signed RLP: [nonce, gasPrice, gasLimit, to, value, data, v, r, s]
    let mut signed = rlp::RlpStream::new_list(9);
    signed.append(&minimal_be(nonce));
    signed.append(&minimal_be(gas_price));
    signed.append(&minimal_be(gas_limit));
    signed.append(&to.as_slice());
    signed.append(&minimal_be(value));
    signed.append(&data);
    signed.append(&minimal_be(v));
    signed.append(&r);
    signed.append(&s);
    Ok(signed.out().to_vec())
}

fn strip_leading_zeros(bytes: &[u8]) -> Vec<u8> {
    let first = bytes.iter().position(|b| *b != 0).unwrap_or(bytes.len());
    bytes[first..].to_vec()
}

async fn rpc_call(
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

async fn rpc_string(
    http: &reqwest::Client,
    rpc_url: &str,
    method: &str,
    params: Value,
) -> ExchangeResult<String> {
    rpc_call(http, rpc_url, method, params)
        .await?
        .as_str()
        .map(str::to_string)
        .ok_or_else(|| format!("rpc {method}: expected string result").into())
}

async fn rpc_u128(
    http: &reqwest::Client,
    rpc_url: &str,
    method: &str,
    params: Value,
) -> ExchangeResult<u128> {
    let s = rpc_string(http, rpc_url, method, params).await?;
    let hex = s.strip_prefix("0x").unwrap_or(&s);
    u128::from_str_radix(hex, 16).map_err(|e| format!("rpc {method}: bad hex {s}: {e}").into())
}

// ---------------------------------------------------------------------------
// Opportunity execution
// ---------------------------------------------------------------------------

/// Execute a detected opportunity for real. Errors unless `cfg.live_enabled`.
///
/// SAFETY CONTRACT (this is real money on an explicitly UNVERIFIED signing path
/// - see the module header). Two classes of bug used to live here and are now
/// closed:
///   * *Phantom-fill settlement.* Legs were placed FOK and a 2xx response was
///     treated as a fill, but a killed FOK also returns 2xx. The on-chain
///     merge/settle then ran against a set we didn't actually hold. Every leg is
///     now confirmed via [`ClobFill::matched`] (fail-closed), and the
///     irreversible on-chain step runs ONLY after all legs are confirmed filled.
///   * *Sell-before-mint.* The overpriced path placed sell orders and only then
///     surfaced the split - but you must `splitPosition` $1->set to MINT the
///     shares BEFORE you can sell them. The split now runs first.
///
/// On a partial fill we do NOT attempt an automated unwind (the signing path is
/// unverified; a mispriced unwind could deepen the loss). Instead we abort with
/// a LOUD error naming the stranded leg so the operator unwinds manually. That
/// is strictly safer than compounding an unverified position.
pub async fn execute(
    exchange: &crate::exchanges::PolymarketExchange,
    cfg: &PolymarketLiveConfig,
    opp: &PredictionOpportunity,
) -> ExchangeResult<ExecReport> {
    if !cfg.live_enabled {
        return Err("polymarket live execution disabled (POLYMARKET_LIVE_ENABLED)".into());
    }
    let clob_base = exchange.clob_base();
    let mut steps = Vec::new();

    let clob_side = |s: PredictionSide| match s {
        PredictionSide::Buy => ClobSide::Buy,
        PredictionSide::Sell => ClobSide::Sell,
    };

    match opp.strategy {
        // Buy the full set below $1, then merge it back to $1 to lock the edge.
        // Confirm BOTH legs before the (irreversible) merge.
        PredictionStrategy::BinaryUnderpriced => {
            for (i, leg) in opp.legs.iter().enumerate() {
                let fill = submit_clob_order(
                    clob_base,
                    cfg,
                    &leg.token_id,
                    clob_side(leg.side),
                    leg.price,
                    opp.sets,
                    opp.neg_risk,
                    "FOK",
                )
                .await?;
                steps.push(StepReport {
                    label: format!("clob Buy {}", leg.label),
                    reference: fill.order_id,
                });
                if !fill.matched {
                    return Err(format!(
                        "polymarket binary-buy ABORTED: leg '{}' FOK not filled after {} leg(s) filled. \
                         The {} filled leg(s) are a NAKED position - merge NOT attempted (it would settle \
                         a set we don't fully hold). Operator must unwind the filled leg(s) manually.",
                        leg.label, i, i
                    )
                    .into());
                }
            }
            // All legs filled -> merge the full set back to $1.
            let amount_micro = usdc_micro(opp.sets);
            let partition = ctf::binary_partition();
            let calldata = ctf::merge_positions_calldata(
                &cfg.collateral,
                &opp.market_id,
                &partition,
                amount_micro,
            )?;
            let hash = send_ctf_tx(cfg, ctf::CONDITIONAL_TOKENS, &calldata).await?;
            steps.push(StepReport {
                label: "ctf merge -> $1".into(),
                reference: hash,
            });
        }

        // Sell a set for more than $1. You must MINT the set on-chain BEFORE you
        // can sell it: split $1 -> {YES,NO} FIRST, then FOK-sell each leg.
        PredictionStrategy::BinaryOverpriced => {
            let amount_micro = usdc_micro(opp.sets);
            let partition = ctf::binary_partition();
            let split = ctf::split_position_calldata(
                &cfg.collateral,
                &opp.market_id,
                &partition,
                amount_micro,
            )?;
            let split_hash = send_ctf_tx(cfg, ctf::CONDITIONAL_TOKENS, &split).await?;
            steps.push(StepReport {
                label: "ctf split $1 -> set (mint BEFORE sells)".into(),
                reference: split_hash,
            });
            // Now sell each minted leg. A killed sell leaves us holding that leg,
            // which still redeems for its share of $1 at resolution - capital
            // locked, not a naked directional loss - so we report it rather than
            // abort after the (already-executed) mint.
            for leg in &opp.legs {
                let fill = submit_clob_order(
                    clob_base,
                    cfg,
                    &leg.token_id,
                    ClobSide::Sell,
                    leg.price,
                    opp.sets,
                    opp.neg_risk,
                    "FOK",
                )
                .await?;
                let note = if fill.matched {
                    "filled"
                } else {
                    "UNFILLED - leg held to resolution"
                };
                steps.push(StepReport {
                    label: format!("clob Sell {} [{note}]", leg.label),
                    reference: fill.order_id,
                });
            }
        }

        // Neg-risk basket: buy every outcome's YES below a combined $1. The
        // NegRiskAdapter on-chain merge is NOT wired, so we cannot realize $1
        // immediately - the basket is held to resolution. A partial basket no
        // longer covers $1, so abort loudly on the first unfilled leg.
        PredictionStrategy::NegRiskBasket => {
            for (i, leg) in opp.legs.iter().enumerate() {
                let fill = submit_clob_order(
                    clob_base,
                    cfg,
                    &leg.token_id,
                    clob_side(leg.side),
                    leg.price,
                    opp.sets,
                    opp.neg_risk,
                    "FOK",
                )
                .await?;
                steps.push(StepReport {
                    label: format!("clob {:?} {}", clob_side(leg.side), leg.label),
                    reference: fill.order_id,
                });
                if !fill.matched {
                    return Err(format!(
                        "polymarket neg-risk ABORTED: leg '{}' FOK not filled after {} leg(s) filled. \
                         A partial basket does NOT cover $1 - the {} filled leg(s) are a NAKED position, \
                         and the NegRiskAdapter merge is not wired so there is no auto-recovery. \
                         Operator must unwind manually.",
                        leg.label, i, i
                    )
                    .into());
                }
            }
            // Full basket acquired; held to resolution (capital locked until the
            // event resolves). No immediate on-chain realization is possible yet.
        }
    }

    Ok(ExecReport { steps })
}

/// Convert a decimal set/share count to USDC micro-units (6 decimals).
fn usdc_micro(sets: Decimal) -> u128 {
    use rust_decimal::prelude::ToPrimitive;
    (sets * Decimal::from(1_000_000u32))
        .round()
        .to_u128()
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn minimal_be_drops_leading_zeros() {
        assert_eq!(minimal_be(0), Vec::<u8>::new());
        assert_eq!(minimal_be(1), vec![1]);
        assert_eq!(minimal_be(256), vec![1, 0]);
        assert_eq!(minimal_be(0xdead_beef), vec![0xde, 0xad, 0xbe, 0xef]);
    }

    #[test]
    fn legacy_tx_is_rlp_list_and_deterministic() {
        let key = sign::parse_private_key(
            "0x1111111111111111111111111111111111111111111111111111111111111111",
        )
        .unwrap();
        let to = sign::parse_address("0x4D97DCd97eC945f40cF65F87097ACe5EA0476045").unwrap();
        let data = ctf::erc20_approve_calldata(ctf::USDC_COLLATERAL, 1_000_000).unwrap();
        let raw1 = sign_legacy_tx(&key, 3, 30_000_000_000, 400_000, &to, 0, &data, 137).unwrap();
        let raw2 = sign_legacy_tx(&key, 3, 30_000_000_000, 400_000, &to, 0, &data, 137).unwrap();
        assert_eq!(raw1, raw2, "same inputs -> same signed tx (RFC6979)");
        // Decodes as a 9-item RLP list.
        let rlp = rlp::Rlp::new(&raw1);
        assert!(rlp.is_list());
        assert_eq!(rlp.item_count().unwrap(), 9);
        // v is EIP-155 for chainId 137: 137*2+35+{0,1} = 309 or 310.
        let v: u64 = rlp.val_at(6).unwrap();
        assert!(v == 309 || v == 310, "unexpected v={v}");
    }

    #[test]
    fn usdc_micro_scales_by_1e6() {
        assert_eq!(usdc_micro(Decimal::from(5)), 5_000_000);
    }

    #[test]
    fn fok_matched_is_fail_closed() {
        use serde_json::json;
        // Explicit match -> filled.
        assert!(fok_matched(&json!({"status": "matched"})));
        assert!(fok_matched(&json!({"status": "MATCHED", "success": true})));
        // A killed FOK returns 2xx with unmatched/success:false -> NOT filled.
        assert!(!fok_matched(&json!({"status": "unmatched"})));
        assert!(!fok_matched(
            &json!({"success": false, "status": "matched"})
        ));
        assert!(!fok_matched(&json!({"status": "live"})));
        assert!(!fok_matched(&json!({"status": "delayed"})));
        // Ambiguous / missing status must be treated as unfilled (fail-closed) so
        // a killed order can never be mistaken for a fill.
        assert!(!fok_matched(&json!({"orderID": "abc"})));
        assert!(!fok_matched(&serde_json::Value::Null));
    }

    #[test]
    fn from_env_returns_none_without_full_creds() {
        // In CI none of the POLYMARKET_* creds are set, so the live path is off.
        // (Guard against a false positive if the runner happens to set them.)
        if std::env::var("POLYMARKET_OPERATOR_KEY").is_err() {
            assert!(PolymarketLiveConfig::from_env().is_none());
        }
    }
}
