//! Polymarket CLOB order signing + L1/L2 authentication (Polygon).
//!
//! Implements the operator-signed live path for the prediction-arb executor:
//! build a CLOB `Order`, EIP-712-sign it with the operator's Polygon key, and
//! attach the L2 HMAC headers the CLOB requires on authenticated requests. The
//! constants here are transcribed from Polymarket's own `python-order-utils` /
//! `py-clob-client` - the source of truth those SDKs sign against:
//!
//!   * EIP-712 domain: name `"Polymarket CTF Exchange"`, version `"1"`,
//!     chainId 137; `verifyingContract` = the CTF Exchange (binary) or the
//!     Neg-Risk CTF Exchange for neg-risk markets.
//!   * `Order` struct = the 12-field layout below (salt, maker, signer, taker,
//!     tokenId, makerAmount, takerAmount, expiration, nonce, feeRateBps, side,
//!     signatureType) - NOT the "metadata/builder" shape some third-party
//!     cheatsheets show.
//!   * L2 auth = `base64url( HMAC_SHA256( base64url_decode(secret),
//!     timestamp + METHOD + path + body ) )`.
//!
//! NOT END-TO-END VERIFIED. This has no live-credential/on-chain test here.
//! Before trusting it with real funds: (1) diff a signed order byte-for-byte
//! against `py-clob-client` for the same inputs; (2) confirm the neg-risk
//! domain (name/verifyingContract - see [`ExchangeDomain::neg_risk`]); (3) place
//! one tiny live order. Every spot that needs that check is marked `VERIFY`.

use hmac::{Hmac, Mac};
use rust_decimal::Decimal;
use rust_decimal::prelude::ToPrimitive;
use secp256k1::{Message, Secp256k1, SecretKey};
use serde_json::{Value, json};
use sha2::Sha256;
use sha3::{Digest, Keccak256};

use crate::exchanges::onchain::{parse_secret_key, secret_key_to_address};
use crate::exchanges::traits::ExchangeResult;

/// Polygon mainnet chain id.
pub const CHAIN_ID: u64 = 137;

/// EIP-712 exchange domain name - shared by binary and neg-risk markets;
/// only the `verifyingContract` differs. (Source: py-order-utils base_builder.)
pub const EXCHANGE_DOMAIN_NAME: &str = "Polymarket CTF Exchange";
pub const EXCHANGE_DOMAIN_VERSION: &str = "1";

/// CTF Exchange (binary markets) - `verifyingContract`.
pub const EXCHANGE_ADDRESS: &str = "0x4bFb41d5B3570DeFd03C39a9A4D8dE6Bd8B8982E";
/// Neg-Risk CTF Exchange - `verifyingContract` for neg-risk markets.
/// VERIFY: address + whether the neg-risk domain *name* differs on-chain.
pub const NEG_RISK_EXCHANGE_ADDRESS: &str = "0xC5d563A36AE78145C45a50134d48A1215220f80a";

/// ClobAuth (L1) domain - used once to derive API credentials. Stays version 1
/// and carries no verifyingContract.
pub const CLOB_AUTH_DOMAIN_NAME: &str = "ClobAuthDomain";
pub const CLOB_AUTH_DOMAIN_VERSION: &str = "1";
pub const CLOB_AUTH_MESSAGE: &str = "This message attests that I control the given wallet";

/// The canonical EIP-712 Order type string (field order is significant).
const ORDER_TYPE: &str = "Order(uint256 salt,address maker,address signer,address taker,uint256 tokenId,uint256 makerAmount,uint256 takerAmount,uint256 expiration,uint256 nonce,uint256 feeRateBps,uint8 side,uint8 signatureType)";

const EIP712_DOMAIN_TYPE: &str =
    "EIP712Domain(string name,string version,uint256 chainId,address verifyingContract)";

/// Order side on the CLOB (`0 = BUY`, `1 = SELL`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ClobSide {
    Buy,
    Sell,
}

impl ClobSide {
    fn as_u8(self) -> u8 {
        match self {
            ClobSide::Buy => 0,
            ClobSide::Sell => 1,
        }
    }
    fn as_str(self) -> &'static str {
        match self {
            ClobSide::Buy => "BUY",
            ClobSide::Sell => "SELL",
        }
    }
}

/// Which exchange contract an order is signed against.
#[derive(Debug, Clone, Copy)]
pub struct ExchangeDomain {
    pub verifying_contract: &'static str,
}

impl ExchangeDomain {
    pub fn binary() -> Self {
        Self {
            verifying_contract: EXCHANGE_ADDRESS,
        }
    }
    /// VERIFY against py-clob-client's neg-risk contract config before live use.
    pub fn neg_risk() -> Self {
        Self {
            verifying_contract: NEG_RISK_EXCHANGE_ADDRESS,
        }
    }
    pub fn for_market(neg_risk: bool) -> Self {
        if neg_risk {
            Self::neg_risk()
        } else {
            Self::binary()
        }
    }
}

/// A fully-specified CLOB order ready to hash, sign, and submit.
#[derive(Debug, Clone)]
pub struct ClobOrder {
    pub salt: u128,
    pub maker: [u8; 20],
    pub signer: [u8; 20],
    pub taker: [u8; 20],
    /// CLOB token id (uint256, decimal string).
    pub token_id: String,
    /// USDC (BUY) or shares (SELL) offered, in 6-decimal micro-units.
    pub maker_amount: u128,
    /// Shares (BUY) or USDC (SELL) expected, in 6-decimal micro-units.
    pub taker_amount: u128,
    pub expiration: u128,
    pub nonce: u128,
    pub fee_rate_bps: u128,
    pub side: ClobSide,
    /// 0 = EOA (the only mode we support - the operator key is an EOA).
    pub signature_type: u8,
}

/// Convert a human `price` (0-1) and `size` (shares) into the CLOB's 6-decimal
/// maker/taker micro-amounts for the given side.
///
/// * BUY  -> spend USDC, receive shares: maker = price*size*1e6, taker = size*1e6.
/// * SELL -> give shares, receive USDC: maker = size*1e6, taker = price*size*1e6.
///
/// Amounts are rounded to whole micro-units. Real Polymarket order acceptance
/// also enforces per-market tick/rounding rules; VERIFY the rounding direction
/// against py-clob-client before live use.
pub fn amounts_for(side: ClobSide, price: Decimal, size: Decimal) -> ExchangeResult<(u128, u128)> {
    let micro = Decimal::from(1_000_000u32);
    let usdc = (price * size * micro).round();
    let shares = (size * micro).round();
    let usdc = usdc
        .to_u128()
        .ok_or("polymarket: USDC amount overflow / negative")?;
    let shares = shares
        .to_u128()
        .ok_or("polymarket: share amount overflow / negative")?;
    Ok(match side {
        ClobSide::Buy => (usdc, shares),
        ClobSide::Sell => (shares, usdc),
    })
}

/// keccak256 of `bytes`.
fn keccak(bytes: &[u8]) -> [u8; 32] {
    let mut hasher = Keccak256::new();
    hasher.update(bytes);
    hasher.finalize().into()
}

/// Right-align an address into a 32-byte EIP-712 word.
fn address_word(addr: &[u8; 20]) -> [u8; 32] {
    let mut word = [0u8; 32];
    word[12..].copy_from_slice(addr);
    word
}

/// Encode a `u128` as a big-endian 32-byte word.
fn u128_word(value: u128) -> [u8; 32] {
    let mut word = [0u8; 32];
    word[16..].copy_from_slice(&value.to_be_bytes());
    word
}

/// Encode a decimal uint256 string (e.g. a CLOB token id) into a big-endian
/// 32-byte word via base-256 accumulation. Errors on non-digits or >256-bit.
fn uint256_dec_word(dec: &str) -> ExchangeResult<[u8; 32]> {
    let mut acc = [0u8; 32];
    for ch in dec.trim().bytes() {
        if !ch.is_ascii_digit() {
            return Err(format!("polymarket: non-decimal digit in uint256 '{dec}'").into());
        }
        // acc = acc * 10 + digit, big-endian, with overflow detection.
        let mut carry = (ch - b'0') as u16;
        for byte in acc.iter_mut().rev() {
            let v = (*byte as u16) * 10 + carry;
            *byte = (v & 0xff) as u8;
            carry = v >> 8;
        }
        if carry != 0 {
            return Err(format!("polymarket: uint256 overflow parsing '{dec}'").into());
        }
    }
    Ok(acc)
}

/// Parse an `0x...`/bare 20-byte hex address into raw bytes.
pub fn parse_address(value: &str) -> ExchangeResult<[u8; 20]> {
    let stripped = value.strip_prefix("0x").unwrap_or(value);
    let bytes = hex::decode(stripped).map_err(|e| format!("bad address hex: {e}"))?;
    bytes
        .try_into()
        .map_err(|_| "address must be exactly 20 bytes".into())
}

/// EIP-712 domain separator for the exchange domain (name/version/chainId +
/// verifyingContract).
fn exchange_domain_separator(domain: &ExchangeDomain) -> ExchangeResult<[u8; 32]> {
    let verifying = parse_address(domain.verifying_contract)?;
    let mut buf = Vec::with_capacity(160);
    buf.extend_from_slice(&keccak(EIP712_DOMAIN_TYPE.as_bytes()));
    buf.extend_from_slice(&keccak(EXCHANGE_DOMAIN_NAME.as_bytes()));
    buf.extend_from_slice(&keccak(EXCHANGE_DOMAIN_VERSION.as_bytes()));
    buf.extend_from_slice(&u128_word(CHAIN_ID as u128));
    buf.extend_from_slice(&address_word(&verifying));
    Ok(keccak(&buf))
}

/// EIP-712 struct hash of a [`ClobOrder`].
fn order_struct_hash(order: &ClobOrder) -> ExchangeResult<[u8; 32]> {
    let mut buf = Vec::with_capacity(32 * 13);
    buf.extend_from_slice(&keccak(ORDER_TYPE.as_bytes()));
    buf.extend_from_slice(&u128_word(order.salt));
    buf.extend_from_slice(&address_word(&order.maker));
    buf.extend_from_slice(&address_word(&order.signer));
    buf.extend_from_slice(&address_word(&order.taker));
    buf.extend_from_slice(&uint256_dec_word(&order.token_id)?);
    buf.extend_from_slice(&u128_word(order.maker_amount));
    buf.extend_from_slice(&u128_word(order.taker_amount));
    buf.extend_from_slice(&u128_word(order.expiration));
    buf.extend_from_slice(&u128_word(order.nonce));
    buf.extend_from_slice(&u128_word(order.fee_rate_bps));
    buf.extend_from_slice(&u128_word(order.side.as_u8() as u128));
    buf.extend_from_slice(&u128_word(order.signature_type as u128));
    Ok(keccak(&buf))
}

/// The EIP-712 signing digest: `keccak256(0x1901 || domainSeparator || structHash)`.
pub fn order_signing_digest(
    order: &ClobOrder,
    domain: &ExchangeDomain,
) -> ExchangeResult<[u8; 32]> {
    let domain_sep = exchange_domain_separator(domain)?;
    let struct_hash = order_struct_hash(order)?;
    let mut buf = Vec::with_capacity(66);
    buf.extend_from_slice(&[0x19, 0x01]);
    buf.extend_from_slice(&domain_sep);
    buf.extend_from_slice(&struct_hash);
    Ok(keccak(&buf))
}

/// secp256k1-sign a 32-byte digest, returning a 65-byte `r||s||v` signature
/// with `v  in  {27, 28}` (Ethereum convention).
fn sign_digest(digest: &[u8; 32], key: &SecretKey) -> ExchangeResult<[u8; 65]> {
    let secp = Secp256k1::new();
    let message = Message::from_digest(*digest);
    let sig = secp.sign_ecdsa_recoverable(message, key);
    let (rec_id, compact) = sig.serialize_compact();
    let rec: i32 = rec_id.into();
    let mut out = [0u8; 65];
    out[..64].copy_from_slice(&compact);
    out[64] = rec as u8 + 27;
    Ok(out)
}

/// Sign an order and return the `0x...` hex signature to attach to the CLOB body.
pub fn sign_order(
    order: &ClobOrder,
    domain: &ExchangeDomain,
    key: &SecretKey,
) -> ExchangeResult<String> {
    let digest = order_signing_digest(order, domain)?;
    let sig = sign_digest(&digest, key)?;
    Ok(format!("0x{}", hex::encode(sig)))
}

// ---------------------------------------------------------------------------
// POLY_1271 (signature type 3) - deposit-wallet delegated signing (D3)
//
// This is the *non-custodial* path: the maker/funder is the user's deposit
// wallet (a Safe with a custom EIP-1271 handler, domain name="DepositWallet"),
// and the SIGNER is the platform's session-signer key - which the user
// authorised once and which cannot move funds. The CLOB validates the order via
// IERC1271(depositWallet).isValidSignature(hash, sig), so the signature must be
// wrapped per ERC-7739 TypedDataSign rather than a bare 65-byte ECDSA sig.
//
// UNVERIFIED BYTE LAYOUT. ERC-7739 is spec-sensitive and this wrapping has
// NOT been checked against a real deposit-wallet isValidSignature or a captured
// reference. It is implemented to the spec's shape and HARD-GATED: the live
// executor refuses signatureType 3 unless POLYMARKET_DELEGATION_VERIFIED=true,
// which an operator sets only after confirming the wrapping with a real deposit
// wallet (see the D3 probe + POLYMARKET_CUSTODY.md). Treat as scaffolding whose
// structure is right and whose exact bytes need a KAT before real funds.
// ---------------------------------------------------------------------------

/// EIP-712 signer types the CLOB understands.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SignatureType {
    /// The signer *is* the maker (an EOA). The house path.
    Eoa,
    /// Polymarket email/Magic proxy wallet.
    PolyProxy,
    /// Polymarket browser-wallet Gnosis Safe.
    PolyGnosisSafe,
    /// Deposit wallet validated via EIP-1271 / ERC-7739 (the D3 path).
    Poly1271,
}

impl SignatureType {
    pub fn as_u8(self) -> u8 {
        match self {
            SignatureType::Eoa => 0,
            SignatureType::PolyProxy => 1,
            SignatureType::PolyGnosisSafe => 2,
            SignatureType::Poly1271 => 3,
        }
    }

    pub fn from_u8(v: u8) -> Option<Self> {
        Some(match v {
            0 => SignatureType::Eoa,
            1 => SignatureType::PolyProxy,
            2 => SignatureType::PolyGnosisSafe,
            3 => SignatureType::Poly1271,
            _ => return None,
        })
    }
}

/// The account (deposit-wallet) EIP-712 domain the ERC-7739 wrapper commits to.
/// Distinct from [`ExchangeDomain`] (the app/CLOB domain the order lives under).
#[derive(Debug, Clone)]
pub struct DepositWalletDomain {
    pub name: String,
    pub version: String,
    pub verifying_contract: [u8; 20],
}

impl DepositWalletDomain {
    /// The observed Polymarket deposit-wallet domain: name="DepositWallet",
    /// version="1", verifyingContract = the deposit wallet itself.
    pub fn for_wallet(deposit_wallet: [u8; 20]) -> Self {
        Self {
            name: "DepositWallet".to_string(),
            version: "1".to_string(),
            verifying_contract: deposit_wallet,
        }
    }
}

/// The ERC-7739 `TypedDataSign` type string: the `contents` (our Order) plus
/// the account domain fields, then the Order type appended (ERC-712 nested-type
/// rule). The contents type name is `Order`.
fn typed_data_sign_type() -> String {
    format!(
        "TypedDataSign(Order contents,string name,string version,uint256 chainId,address verifyingContract){ORDER_TYPE}"
    )
}

fn deposit_domain_separator(domain: &DepositWalletDomain) -> [u8; 32] {
    let mut buf = Vec::with_capacity(160);
    buf.extend_from_slice(&keccak(EIP712_DOMAIN_TYPE.as_bytes()));
    buf.extend_from_slice(&keccak(domain.name.as_bytes()));
    buf.extend_from_slice(&keccak(domain.version.as_bytes()));
    buf.extend_from_slice(&u128_word(CHAIN_ID as u128));
    buf.extend_from_slice(&address_word(&domain.verifying_contract));
    keccak(&buf)
}

/// ERC-7739 defensively-nested signing hash: the account signs over the *app*
/// (CLOB) domain separator but a struct that also commits to the account's own
/// domain, so a signature can't be replayed to a different account.
fn typed_data_sign_digest(
    order: &ClobOrder,
    exchange_domain: &ExchangeDomain,
    deposit_domain: &DepositWalletDomain,
) -> ExchangeResult<([u8; 32], [u8; 32], [u8; 32])> {
    let app_domain_sep = exchange_domain_separator(exchange_domain)?;
    let contents_hash = order_struct_hash(order)?;

    // hashStruct(TypedDataSign)
    let mut st = Vec::with_capacity(32 * 6);
    st.extend_from_slice(&keccak(typed_data_sign_type().as_bytes()));
    st.extend_from_slice(&contents_hash);
    st.extend_from_slice(&keccak(deposit_domain.name.as_bytes()));
    st.extend_from_slice(&keccak(deposit_domain.version.as_bytes()));
    st.extend_from_slice(&u128_word(CHAIN_ID as u128));
    st.extend_from_slice(&address_word(&deposit_domain.verifying_contract));
    let struct_hash = keccak(&st);

    // keccak(0x1901 || APP_DOMAIN_SEPARATOR || struct_hash)
    let mut buf = Vec::with_capacity(66);
    buf.extend_from_slice(&[0x19, 0x01]);
    buf.extend_from_slice(&app_domain_sep);
    buf.extend_from_slice(&struct_hash);
    Ok((keccak(&buf), app_domain_sep, contents_hash))
}

/// Sign an order for a POLY_1271 deposit wallet and return the ERC-7739-wrapped
/// signature bytes as `0x...` hex, ready for `isValidSignature`.
///
/// Wrapped layout: `ecdsaSig(65)  ||  appDomainSeparator(32)  ||  contentsHash(32)  ||
/// contentsType  ||  uint16(contentsType.len)`.
pub fn sign_order_poly1271(
    order: &ClobOrder,
    exchange_domain: &ExchangeDomain,
    deposit_domain: &DepositWalletDomain,
    session_key: &SecretKey,
) -> ExchangeResult<String> {
    let (digest, app_domain_sep, contents_hash) =
        typed_data_sign_digest(order, exchange_domain, deposit_domain)?;
    let sig = sign_digest(&digest, session_key)?;

    // The contents type descriptor: the Order type string (implicit-name form).
    let contents_type = ORDER_TYPE.as_bytes();
    let len = u16::try_from(contents_type.len())
        .map_err(|_| "polymarket: contents type too long for uint16 length")?;

    let mut wrapped = Vec::with_capacity(65 + 32 + 32 + contents_type.len() + 2);
    wrapped.extend_from_slice(&sig);
    wrapped.extend_from_slice(&app_domain_sep);
    wrapped.extend_from_slice(&contents_hash);
    wrapped.extend_from_slice(contents_type);
    wrapped.extend_from_slice(&len.to_be_bytes());
    Ok(format!("0x{}", hex::encode(wrapped)))
}

/// The JSON envelope `POST /order` expects: the order dict (with `side` as
/// `"BUY"`/`"SELL"` and the signature attached), the owning `api_key`, and the
/// order type (e.g. `"FOK"`, `"GTC"`).
pub fn order_post_body(
    order: &ClobOrder,
    signature_hex: &str,
    owner_api_key: &str,
    order_type: &str,
) -> Value {
    json!({
        "order": {
            "salt": order.salt.to_string(),
            "maker": to_hex_addr(&order.maker),
            "signer": to_hex_addr(&order.signer),
            "taker": to_hex_addr(&order.taker),
            "tokenId": order.token_id,
            "makerAmount": order.maker_amount.to_string(),
            "takerAmount": order.taker_amount.to_string(),
            "expiration": order.expiration.to_string(),
            "nonce": order.nonce.to_string(),
            "feeRateBps": order.fee_rate_bps.to_string(),
            "side": order.side.as_str(),
            "signatureType": order.signature_type,
            "signature": signature_hex,
        },
        "owner": owner_api_key,
        "orderType": order_type,
    })
}

fn to_hex_addr(addr: &[u8; 20]) -> String {
    format!("0x{}", hex::encode(addr))
}

/// Derive the operator wallet address from its private key.
pub fn address_from_key(key: &SecretKey) -> [u8; 20] {
    secret_key_to_address(key)
}

/// Parse a hex private key into a secp256k1 secret key (reuses the on-chain
/// parser so key handling is identical across venues).
pub fn parse_private_key(value: &str) -> ExchangeResult<SecretKey> {
    parse_secret_key(value)
}

// ---------------------------------------------------------------------------
// L2 HMAC authentication headers
// ---------------------------------------------------------------------------

/// Compute the `POLY_SIGNATURE` value for an authenticated CLOB request.
///
/// `base64url( HMAC_SHA256( base64url_decode(secret), timestamp+METHOD+path+body ) )`,
/// matching py-clob-client's `build_hmac_signature`. `timestamp` is unix
/// seconds as a string; `body` is the exact JSON string sent (empty for GET).
pub fn l2_hmac_signature(
    secret: &str,
    timestamp: &str,
    method: &str,
    path: &str,
    body: &str,
) -> ExchangeResult<String> {
    use base64::Engine;
    let key = base64::engine::general_purpose::URL_SAFE
        .decode(secret)
        .map_err(|e| format!("polymarket: api secret is not base64url: {e}"))?;
    let mut mac = <Hmac<Sha256>>::new_from_slice(&key)
        .map_err(|e| format!("polymarket: hmac key error: {e}"))?;
    let message = format!("{timestamp}{}{path}{body}", method.to_uppercase());
    mac.update(message.as_bytes());
    let digest = mac.finalize().into_bytes();
    Ok(base64::engine::general_purpose::URL_SAFE.encode(digest))
}

/// The five L2 headers for an authenticated CLOB request.
pub struct L2Headers {
    pub address: String,
    pub signature: String,
    pub timestamp: String,
    pub api_key: String,
    pub passphrase: String,
}

impl L2Headers {
    /// Build the L2 headers for `method path body` at `timestamp` (unix secs).
    #[allow(clippy::too_many_arguments)]
    pub fn build(
        address: &[u8; 20],
        api_key: &str,
        secret: &str,
        passphrase: &str,
        timestamp: i64,
        method: &str,
        path: &str,
        body: &str,
    ) -> ExchangeResult<Self> {
        let ts = timestamp.to_string();
        let signature = l2_hmac_signature(secret, &ts, method, path, body)?;
        Ok(Self {
            address: to_hex_addr(address),
            signature,
            timestamp: ts,
            api_key: api_key.to_string(),
            passphrase: passphrase.to_string(),
        })
    }

    /// Apply the headers onto a reqwest request builder.
    pub fn apply(self, req: reqwest::RequestBuilder) -> reqwest::RequestBuilder {
        req.header("POLY_ADDRESS", self.address)
            .header("POLY_SIGNATURE", self.signature)
            .header("POLY_TIMESTAMP", self.timestamp)
            .header("POLY_API_KEY", self.api_key)
            .header("POLY_PASSPHRASE", self.passphrase)
    }
}

// ---------------------------------------------------------------------------
// L1 ClobAuth - one-time API-key derivation
// ---------------------------------------------------------------------------

/// Sign the L1 `ClobAuth` EIP-712 message used to derive/create API creds via
/// `POST /auth/api-key` (or `GET /auth/derive-api-key`). Returns the `0x...`
/// signature; the caller sends it with `POLY_ADDRESS`/`POLY_TIMESTAMP`/
/// `POLY_NONCE` headers.
pub fn sign_clob_auth(
    key: &SecretKey,
    address: &[u8; 20],
    timestamp: i64,
    nonce: u128,
) -> ExchangeResult<String> {
    // ClobAuth(address account,string timestamp,uint256 nonce,string message)
    const CLOB_AUTH_TYPE: &str =
        "ClobAuth(address address,string timestamp,uint256 nonce,string message)";
    // Domain separator: EIP712Domain(string name,string version,uint256 chainId)
    const DOMAIN_TYPE_NO_CONTRACT: &str =
        "EIP712Domain(string name,string version,uint256 chainId)";

    let mut dom = Vec::new();
    dom.extend_from_slice(&keccak(DOMAIN_TYPE_NO_CONTRACT.as_bytes()));
    dom.extend_from_slice(&keccak(CLOB_AUTH_DOMAIN_NAME.as_bytes()));
    dom.extend_from_slice(&keccak(CLOB_AUTH_DOMAIN_VERSION.as_bytes()));
    dom.extend_from_slice(&u128_word(CHAIN_ID as u128));
    let domain_sep = keccak(&dom);

    let ts = timestamp.to_string();
    let mut st = Vec::new();
    st.extend_from_slice(&keccak(CLOB_AUTH_TYPE.as_bytes()));
    st.extend_from_slice(&address_word(address));
    st.extend_from_slice(&keccak(ts.as_bytes()));
    st.extend_from_slice(&u128_word(nonce));
    st.extend_from_slice(&keccak(CLOB_AUTH_MESSAGE.as_bytes()));
    let struct_hash = keccak(&st);

    let mut buf = Vec::with_capacity(66);
    buf.extend_from_slice(&[0x19, 0x01]);
    buf.extend_from_slice(&domain_sep);
    buf.extend_from_slice(&struct_hash);
    let digest = keccak(&buf);

    let sig = sign_digest(&digest, key)?;
    Ok(format!("0x{}", hex::encode(sig)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    #[test]
    fn amounts_buy_and_sell_are_6_decimal_microunits() {
        // BUY 100 shares @ $0.40: spend $40 -> maker=40_000_000, taker=100_000_000.
        let (maker, taker) = amounts_for(ClobSide::Buy, dec!(0.40), dec!(100)).unwrap();
        assert_eq!(maker, 40_000_000);
        assert_eq!(taker, 100_000_000);
        // SELL 100 shares @ $0.40: give 100 shares, expect $40.
        let (maker, taker) = amounts_for(ClobSide::Sell, dec!(0.40), dec!(100)).unwrap();
        assert_eq!(maker, 100_000_000);
        assert_eq!(taker, 40_000_000);
    }

    #[test]
    fn uint256_dec_word_matches_known_values() {
        assert_eq!(uint256_dec_word("0").unwrap(), [0u8; 32]);
        let one = uint256_dec_word("1").unwrap();
        assert_eq!(one[31], 1);
        assert!(one[..31].iter().all(|b| *b == 0));
        // 256 = 0x0100
        let v = uint256_dec_word("256").unwrap();
        assert_eq!(v[30], 1);
        assert_eq!(v[31], 0);
        // A realistic 77-digit CLOB token id must parse without overflow.
        let big = "71321045679252212594626385532706912750332728571942532289631379312455583992563";
        assert!(uint256_dec_word(big).is_ok());
    }

    #[test]
    fn uint256_rejects_overflow_and_nondigits() {
        assert!(uint256_dec_word("0x10").is_err());
        // 2^256 has 78 digits and overflows a 32-byte word.
        let over = "1".to_string() + &"0".repeat(78);
        assert!(uint256_dec_word(&over).is_err());
    }

    #[test]
    fn address_and_u128_words_are_right_aligned() {
        let addr = parse_address("0x000000000000000000000000000000000000dEaD").unwrap();
        let w = address_word(&addr);
        assert_eq!(w[31], 0xad);
        assert_eq!(w[30], 0xde);
        assert!(w[..12].iter().all(|b| *b == 0));
        let n = u128_word(1);
        assert_eq!(n[31], 1);
        assert!(n[..31].iter().all(|b| *b == 0));
    }

    #[test]
    fn signing_is_deterministic_and_65_bytes() {
        // Fixed key (test vector only - never a real funded key).
        let key =
            parse_private_key("0x1111111111111111111111111111111111111111111111111111111111111111")
                .unwrap();
        let addr = address_from_key(&key);
        let order = ClobOrder {
            salt: 42,
            maker: addr,
            signer: addr,
            taker: [0u8; 20],
            token_id: "1234567890".to_string(),
            maker_amount: 40_000_000,
            taker_amount: 100_000_000,
            expiration: 0,
            nonce: 0,
            fee_rate_bps: 0,
            side: ClobSide::Buy,
            signature_type: 0,
        };
        let domain = ExchangeDomain::binary();
        let sig1 = sign_order(&order, &domain, &key).unwrap();
        let sig2 = sign_order(&order, &domain, &key).unwrap();
        assert_eq!(
            sig1, sig2,
            "ECDSA over a fixed digest is deterministic (RFC6979)"
        );
        // 0x + 130 hex chars = 65 bytes.
        assert_eq!(sig1.len(), 132);
        let v = &sig1[sig1.len() - 2..];
        assert!(v == "1b" || v == "1c", "recovery id must be 27/28, got {v}");
    }

    #[test]
    fn signature_type_round_trips() {
        for (v, t) in [
            (0u8, SignatureType::Eoa),
            (1, SignatureType::PolyProxy),
            (2, SignatureType::PolyGnosisSafe),
            (3, SignatureType::Poly1271),
        ] {
            assert_eq!(t.as_u8(), v);
            assert_eq!(SignatureType::from_u8(v), Some(t));
        }
        assert_eq!(SignatureType::from_u8(9), None);
    }

    #[test]
    fn poly1271_wrapping_has_the_erc7739_layout_and_is_deterministic() {
        let key =
            parse_private_key("0x3333333333333333333333333333333333333333333333333333333333333333")
                .unwrap();
        let deposit = parse_address("0x000000000000000000000000000000000000bEEF").unwrap();
        let order = ClobOrder {
            salt: 5,
            maker: deposit,                 // funder = the deposit wallet
            signer: address_from_key(&key), // session signer
            taker: [0u8; 20],
            token_id: "1".to_string(),
            maker_amount: 1_000_000,
            taker_amount: 2_000_000,
            expiration: 0,
            nonce: 0,
            fee_rate_bps: 0,
            side: ClobSide::Buy,
            signature_type: 3,
        };
        let exchange = ExchangeDomain::binary();
        let domain = DepositWalletDomain::for_wallet(deposit);
        let a = sign_order_poly1271(&order, &exchange, &domain, &key).unwrap();
        let b = sign_order_poly1271(&order, &exchange, &domain, &key).unwrap();
        assert_eq!(a, b, "wrapping is deterministic");

        // Layout: 0x + 65 (sig) + 32 (appDomainSep) + 32 (contentsHash) +
        // len(ORDER_TYPE) + 2 (uint16 length), all in hex.
        let raw = hex::decode(a.strip_prefix("0x").unwrap()).unwrap();
        let expected = 65 + 32 + 32 + ORDER_TYPE.len() + 2;
        assert_eq!(raw.len(), expected);
        // The trailing uint16 must equal the contents-type length.
        let tail = &raw[raw.len() - 2..];
        assert_eq!(
            u16::from_be_bytes([tail[0], tail[1]]) as usize,
            ORDER_TYPE.len()
        );
    }

    #[test]
    fn poly1271_binds_the_deposit_wallet_and_app_domain() {
        let key =
            parse_private_key("0x4444444444444444444444444444444444444444444444444444444444444444")
                .unwrap();
        let order = ClobOrder {
            salt: 5,
            maker: [0u8; 20],
            signer: address_from_key(&key),
            taker: [0u8; 20],
            token_id: "1".to_string(),
            maker_amount: 1_000_000,
            taker_amount: 2_000_000,
            expiration: 0,
            nonce: 0,
            fee_rate_bps: 0,
            side: ClobSide::Buy,
            signature_type: 3,
        };
        let exchange = ExchangeDomain::binary();
        let wallet_a = parse_address("0x00000000000000000000000000000000000000Aa").unwrap();
        let wallet_b = parse_address("0x00000000000000000000000000000000000000bB").unwrap();
        let sig_a = sign_order_poly1271(
            &order,
            &exchange,
            &DepositWalletDomain::for_wallet(wallet_a),
            &key,
        )
        .unwrap();
        let sig_b = sign_order_poly1271(
            &order,
            &exchange,
            &DepositWalletDomain::for_wallet(wallet_b),
            &key,
        )
        .unwrap();
        assert_ne!(
            sig_a, sig_b,
            "different deposit wallets must not share a signature"
        );
        // The app-domain differing also changes the wrapping.
        let neg = sign_order_poly1271(
            &order,
            &ExchangeDomain::neg_risk(),
            &DepositWalletDomain::for_wallet(wallet_a),
            &key,
        )
        .unwrap();
        assert_ne!(sig_a, neg, "the app (exchange) domain is committed too");
    }

    #[test]
    fn neg_risk_uses_a_different_domain_than_binary() {
        let key =
            parse_private_key("0x2222222222222222222222222222222222222222222222222222222222222222")
                .unwrap();
        let addr = address_from_key(&key);
        let order = ClobOrder {
            salt: 7,
            maker: addr,
            signer: addr,
            taker: [0u8; 20],
            token_id: "99".to_string(),
            maker_amount: 1_000_000,
            taker_amount: 2_000_000,
            expiration: 0,
            nonce: 0,
            fee_rate_bps: 0,
            side: ClobSide::Buy,
            signature_type: 0,
        };
        let binary = order_signing_digest(&order, &ExchangeDomain::binary()).unwrap();
        let neg = order_signing_digest(&order, &ExchangeDomain::neg_risk()).unwrap();
        assert_ne!(
            binary, neg,
            "domain separator must bind the verifying contract"
        );
    }

    #[test]
    fn l2_hmac_is_stable_and_base64url() {
        // Deterministic vector (secret is base64url of 32 zero bytes).
        let secret = {
            use base64::Engine;
            base64::engine::general_purpose::URL_SAFE.encode([0u8; 32])
        };
        let sig = l2_hmac_signature(&secret, "1700000000", "POST", "/order", "{\"a\":1}").unwrap();
        let sig2 = l2_hmac_signature(&secret, "1700000000", "post", "/order", "{\"a\":1}").unwrap();
        assert_eq!(sig, sig2, "method is upper-cased before signing");
        // base64url alphabet only, and changing the body changes the sig.
        assert!(
            sig.chars()
                .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_' || c == '=')
        );
        let other =
            l2_hmac_signature(&secret, "1700000000", "POST", "/order", "{\"a\":2}").unwrap();
        assert_ne!(sig, other);
    }

    #[test]
    fn order_post_body_has_string_amounts_and_side() {
        let order = ClobOrder {
            salt: 1,
            maker: [0u8; 20],
            signer: [0u8; 20],
            taker: [0u8; 20],
            token_id: "5".to_string(),
            maker_amount: 40_000_000,
            taker_amount: 100_000_000,
            expiration: 0,
            nonce: 0,
            fee_rate_bps: 0,
            side: ClobSide::Buy,
            signature_type: 0,
        };
        let body = order_post_body(&order, "0xsig", "api-key-123", "FOK");
        assert_eq!(body["order"]["side"], "BUY");
        assert_eq!(body["order"]["makerAmount"], "40000000");
        assert_eq!(body["order"]["signature"], "0xsig");
        assert_eq!(body["owner"], "api-key-123");
        assert_eq!(body["orderType"], "FOK");
    }
}
