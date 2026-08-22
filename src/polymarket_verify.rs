//! Phase 1: verify the Polymarket live path against the real venue, once,
//! with a throwaway wallet and a couple of dollars - before any real money
//! ever rides the tested code.
//!
//! Everything under [`crate::exchanges::polymarket_sign`] /
//! [`polymarket_exec`](crate::exchanges::polymarket_exec) is unit-tested for
//! *encoding*, but nothing has ever confirmed that Polymarket **accepts** our
//! EIP-712 order signature, our L2 HMAC headers, or that a `2xx` from the CLOB
//! actually settled on-chain. That gap is the single biggest risk in the whole
//! stack: a wrong struct-hash or domain means orders are silently rejected
//! (best case) or - with the phantom-fill class of bug - an on-chain
//! settlement runs against a position we don't hold (worst case).
//!
//! This module closes that gap empirically. It runs a **staged** check, cheap
//! and reversible steps first, stopping on the first failure:
//!
//!   1. **Digest KAT** - compare our EIP-712 order digest for a fixed canonical
//!      order against a reference captured from `py-clob-client` (offline, free).
//!   2. **L1 auth** - derive API creds via the ClobAuth signature (proves
//!      [`sign_clob_auth`](crate::exchanges::polymarket_sign::sign_clob_auth)).
//!   3. **L2 auth** - an authenticated GET with HMAC headers (proves
//!      [`L2Headers`](crate::exchanges::polymarket_sign::L2Headers)).
//!   4. **On-chain preflight** - balances + approvals, read-only.
//!   5. **Approvals** - grant any missing allowance/approval (cents of gas).
//!   6. **Tiny order + balance delta** - place ONE ~\$2 FOK buy, then read the
//!      ERC-1155 balance before/after. The delta - not the HTTP status - is the
//!      proof a fill really settled.
//!   7. **Unwind** - sell the tiny position back so the wallet ends flat.
//!
//! # Safety
//!
//! It refuses to do anything that costs money unless **all** of: the operator
//! set `POLYMARKET_VERIFY_LIVE=true`, typed the exact acknowledgement phrase
//! into `POLYMARKET_VERIFY_ACK`, the full operator credential set is present,
//! and the test size is within a hard cap. It is deliberately **independent of
//! `POLYMARKET_LIVE_ENABLED`** - the whole point is to verify the path *before*
//! arming production, so it must run while production is still paper.
//!
//! Run it with `ARB_RUN_MODE=verify-polymarket`.

use std::fmt::Write as _;

use rust_decimal::Decimal;
use rust_decimal_macros::dec;

use crate::exchanges::polymarket_exec::{PolymarketLiveConfig, submit_clob_order};
use crate::exchanges::polymarket_onchain::PolymarketOnchain;
use crate::exchanges::polymarket_sign::{self as sign, ClobOrder, ClobSide, ExchangeDomain};

/// The exact phrase the operator must set in `POLYMARKET_VERIFY_ACK`. Spelled
/// to be un-fat-fingerable and to state plainly what running this does.
pub const ACK_PHRASE: &str = "I ACCEPT REAL FUNDS ON A THROWAWAY WALLET";

/// Absolute ceiling on the verification order, regardless of config. This is a
/// *verification* run - a couple of dollars proves the path; anything larger is
/// a mistake we refuse rather than honour.
pub const MAX_VERIFY_USD: Decimal = dec!(25);

/// How much less than the ordered size we tolerate on-chain and still call the
/// fill confirmed (rounding / partial-tick dust). 2%.
const FILL_TOLERANCE: Decimal = dec!(0.02);

/// Parsed, validated verification config. Built only when every safety gate
/// passes.
#[derive(Debug, Clone)]
pub struct VerifyConfig {
    /// CLOB token id to test against - pick a deep, liquid YES token so a
    /// marketable FOK fills instantly.
    pub token_id: Option<String>,
    /// USD to spend on the single test order.
    pub size_usd: Decimal,
    /// Marketable limit price for the buy. Set it at or just above the current
    /// ask so a FOK crosses; a too-low price is a legitimate "unfilled".
    pub price: Decimal,
    /// Whether the market is neg-risk (selects the signing domain). Almost
    /// always false for a plain binary test market.
    pub neg_risk: bool,
    /// Optional reference digest captured from py-clob-client for the canonical
    /// order (see [`canonical_order`]). When set, the KAT stage runs.
    pub expect_digest: Option<String>,
    /// Skip the money stages (5-7); run only the free auth + digest checks.
    pub dry: bool,
}

/// Why the safety gate refused to run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GateError {
    NotEnabled,
    BadAck,
    SizeTooLarge(String),
    BadPrice(String),
    OrderStageNeedsToken,
}

impl std::fmt::Display for GateError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            GateError::NotEnabled => write!(
                f,
                "POLYMARKET_VERIFY_LIVE is not true - verification is off"
            ),
            GateError::BadAck => write!(
                f,
                "POLYMARKET_VERIFY_ACK must be set to exactly: {ACK_PHRASE:?}"
            ),
            GateError::SizeTooLarge(s) => write!(
                f,
                "POLYMARKET_VERIFY_MAX_USD {s} exceeds the {MAX_VERIFY_USD} verification cap"
            ),
            GateError::BadPrice(s) => write!(f, "POLYMARKET_VERIFY_PRICE {s} must be in (0, 1)"),
            GateError::OrderStageNeedsToken => write!(
                f,
                "the order stage needs POLYMARKET_VERIFY_TOKEN_ID (or set POLYMARKET_VERIFY_DRY=true)"
            ),
        }
    }
}

/// Parse + gate the verification config from an environment accessor. Injecting
/// the accessor keeps this pure, so every gate branch is unit-tested rather
/// than hoped about at 2am against real money.
pub fn parse_verify_config(
    env: &dyn Fn(&str) -> Option<String>,
) -> Result<VerifyConfig, GateError> {
    let flag = |key: &str| {
        env(key)
            .map(|v| matches!(v.trim().to_ascii_lowercase().as_str(), "1" | "true" | "yes"))
            .unwrap_or(false)
    };

    if !flag("POLYMARKET_VERIFY_LIVE") {
        return Err(GateError::NotEnabled);
    }
    if env("POLYMARKET_VERIFY_ACK").as_deref() != Some(ACK_PHRASE) {
        return Err(GateError::BadAck);
    }

    let size_usd = env("POLYMARKET_VERIFY_MAX_USD")
        .and_then(|v| v.parse::<Decimal>().ok())
        .unwrap_or(dec!(2));
    if size_usd <= Decimal::ZERO || size_usd > MAX_VERIFY_USD {
        return Err(GateError::SizeTooLarge(size_usd.to_string()));
    }

    let price = env("POLYMARKET_VERIFY_PRICE")
        .and_then(|v| v.parse::<Decimal>().ok())
        .unwrap_or(dec!(0.99));
    if price <= Decimal::ZERO || price >= Decimal::ONE {
        return Err(GateError::BadPrice(price.to_string()));
    }

    let dry = flag("POLYMARKET_VERIFY_DRY");
    let token_id = env("POLYMARKET_VERIFY_TOKEN_ID").filter(|s| !s.trim().is_empty());
    if !dry && token_id.is_none() {
        return Err(GateError::OrderStageNeedsToken);
    }

    Ok(VerifyConfig {
        token_id,
        size_usd,
        price,
        neg_risk: flag("POLYMARKET_VERIFY_NEG_RISK"),
        expect_digest: env("POLYMARKET_VERIFY_EXPECT_DIGEST")
            .map(|s| s.trim().to_ascii_lowercase())
            .filter(|s| !s.is_empty()),
        dry,
    })
}

/// The fixed order used for the digest known-answer test. Every field is
/// deterministic so the operator can feed the *same* inputs to py-clob-client
/// and compare the two digests byte-for-byte. Do not change these values
/// casually - a captured reference digest is tied to them.
pub fn canonical_order() -> ClobOrder {
    ClobOrder {
        salt: 0,
        // A well-known burn-ish address; only its bytes matter for the hash.
        maker: sign::parse_address("0x000000000000000000000000000000000000dEaD").unwrap(),
        signer: sign::parse_address("0x000000000000000000000000000000000000dEaD").unwrap(),
        taker: [0u8; 20],
        token_id: "1".to_string(),
        maker_amount: 1_000_000,
        taker_amount: 2_000_000,
        expiration: 0,
        nonce: 0,
        fee_rate_bps: 0,
        side: ClobSide::Buy,
        signature_type: 0,
    }
}

/// Decide, from the on-chain balance delta, whether a buy really settled.
///
/// This is the crux of the whole exercise: a `2xx`/`matched` from the CLOB is
/// necessary but **not sufficient** - only the outcome-token balance actually
/// increasing proves the fill reached the chain. Requires a positive gain of
/// at least `ordered_shares` net of the tolerance.
pub fn fill_confirmed(before: Decimal, after: Decimal, ordered_shares: Decimal) -> bool {
    let gained = after - before;
    gained > Decimal::ZERO && gained >= ordered_shares * (Decimal::ONE - FILL_TOLERANCE)
}

/// Outcome of one stage.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StageStatus {
    Pass,
    Fail,
    Skip,
}

impl StageStatus {
    fn glyph(&self) -> &'static str {
        match self {
            StageStatus::Pass => "PASS",
            StageStatus::Fail => "FAIL",
            StageStatus::Skip => "SKIP",
        }
    }
}

#[derive(Debug, Clone)]
pub struct StageResult {
    pub name: &'static str,
    pub status: StageStatus,
    pub detail: String,
}

impl StageResult {
    fn pass(name: &'static str, detail: impl Into<String>) -> Self {
        Self {
            name,
            status: StageStatus::Pass,
            detail: detail.into(),
        }
    }
    fn fail(name: &'static str, detail: impl Into<String>) -> Self {
        Self {
            name,
            status: StageStatus::Fail,
            detail: detail.into(),
        }
    }
    fn skip(name: &'static str, detail: impl Into<String>) -> Self {
        Self {
            name,
            status: StageStatus::Skip,
            detail: detail.into(),
        }
    }
}

/// Entry point for `ARB_RUN_MODE=verify-polymarket`.
pub async fn run_from_env() -> anyhow::Result<()> {
    let getenv = |key: &str| std::env::var(key).ok();
    let cfg = match parse_verify_config(&getenv) {
        Ok(cfg) => cfg,
        Err(error) => {
            print_gate_help(&error);
            anyhow::bail!("verification gate refused: {error}");
        }
    };

    let live = PolymarketLiveConfig::from_env().ok_or_else(|| {
        anyhow::anyhow!(
            "operator credentials missing - set POLYMARKET_OPERATOR_KEY, \
             POLYMARKET_API_KEY/SECRET/PASSPHRASE and POLYMARKET_RPC_URL"
        )
    })?;

    let exchange = crate::exchanges::PolymarketExchange::new();
    let clob_base = exchange.clob_base().to_string();

    tracing::warn!(
        size_usd = %cfg.size_usd,
        dry = cfg.dry,
        "polymarket live verification starting - this spends REAL funds"
    );

    let results = run_stages(&cfg, &live, &clob_base).await;
    let ok = report(&results);
    if ok {
        Ok(())
    } else {
        anyhow::bail!("polymarket verification FAILED - do not arm live trading");
    }
}

/// Run the staged checks, stopping at the first failure so a broken signature
/// never reaches the order stage.
async fn run_stages(
    cfg: &VerifyConfig,
    live: &PolymarketLiveConfig,
    clob_base: &str,
) -> Vec<StageResult> {
    let mut out = Vec::new();

    // Stage 1 - digest KAT (free, offline).
    out.push(stage_digest_kat(cfg));
    if out.last().is_some_and(|r| r.status == StageStatus::Fail) {
        return out;
    }

    // Stage 2 - L1 auth (free, derives creds).
    out.push(stage_l1_auth(live, clob_base).await);
    if out.last().is_some_and(|r| r.status == StageStatus::Fail) {
        return out;
    }

    // Stage 3 - L2 auth (free, authenticated read).
    out.push(stage_l2_auth(live, clob_base).await);
    if out.last().is_some_and(|r| r.status == StageStatus::Fail) {
        return out;
    }

    // Stage 4 - on-chain preflight (free, read-only).
    let onchain = PolymarketOnchain::new(live.clone());
    out.push(stage_preflight(&onchain, cfg).await);

    if cfg.dry {
        out.push(StageResult::skip(
            "order + balance delta",
            "POLYMARKET_VERIFY_DRY=true - skipped the money stages",
        ));
        return out;
    }
    // A failed preflight (e.g. no gas) can't be papered over by the order.
    if out.last().is_some_and(|r| r.status == StageStatus::Fail) {
        return out;
    }

    // Stage 5 - approvals (cheap gas, only if missing).
    out.push(stage_approvals(&onchain).await);
    if out.last().is_some_and(|r| r.status == StageStatus::Fail) {
        return out;
    }

    // Stage 6 - the tiny order + on-chain balance-delta confirmation.
    let Some(token_id) = cfg.token_id.clone() else {
        out.push(StageResult::skip("order + balance delta", "no token id"));
        return out;
    };
    let shares = (cfg.size_usd / cfg.price).round_dp(2);
    out.push(stage_order(&onchain, cfg, live, clob_base, &token_id, shares).await);
    if out.last().is_some_and(|r| r.status != StageStatus::Pass) {
        // Don't try to unwind a position we're not sure we hold.
        return out;
    }

    // Stage 7 - unwind so the wallet ends flat.
    out.push(stage_unwind(live, clob_base, cfg, &token_id, shares).await);
    out
}

fn stage_digest_kat(cfg: &VerifyConfig) -> StageResult {
    let name = "digest KAT";
    let order = canonical_order();
    let domain = ExchangeDomain::for_market(cfg.neg_risk);
    let digest = match sign::order_signing_digest(&order, &domain) {
        Ok(d) => format!("0x{}", hex::encode(d)),
        Err(error) => return StageResult::fail(name, format!("digest error: {error}")),
    };
    match &cfg.expect_digest {
        None => StageResult::skip(
            name,
            format!(
                "no reference set. Ours = {digest}. Capture py-clob-client's digest for the \
                 canonical order and set POLYMARKET_VERIFY_EXPECT_DIGEST to cross-check."
            ),
        ),
        Some(expected) if *expected == digest => {
            StageResult::pass(name, format!("matches py-clob-client reference {digest}"))
        }
        Some(expected) => StageResult::fail(
            name,
            format!(
                "MISMATCH - ours {digest}, expected {expected}. The order struct/domain hash is wrong."
            ),
        ),
    }
}

async fn stage_l1_auth(live: &PolymarketLiveConfig, clob_base: &str) -> StageResult {
    let name = "L1 auth (derive api key)";
    let timestamp = chrono::Utc::now().timestamp();
    let nonce: u128 = 0;
    let signature =
        match sign::sign_clob_auth(&live.operator_key, &live.operator_address, timestamp, nonce) {
            Ok(sig) => sig,
            Err(error) => return StageResult::fail(name, format!("sign error: {error}")),
        };
    let http = crate::exchanges::http_client::build_low_latency_client();
    // py-clob-client derives via GET /auth/derive-api-key with the ClobAuth
    // headers; a 2xx means the venue accepted our L1 signature.
    let resp = http
        .get(format!("{clob_base}/auth/derive-api-key"))
        .header(
            "POLY_ADDRESS",
            format!("0x{}", hex::encode(live.operator_address)),
        )
        .header("POLY_SIGNATURE", signature)
        .header("POLY_TIMESTAMP", timestamp.to_string())
        .header("POLY_NONCE", nonce.to_string())
        .send()
        .await;
    match resp {
        Ok(r) if r.status().is_success() => {
            StageResult::pass(name, "venue accepted the ClobAuth (L1) signature")
        }
        Ok(r) => {
            let status = r.status();
            let body = r.text().await.unwrap_or_default();
            StageResult::fail(
                name,
                format!("rejected ({status}): {}", truncate(&body, 200)),
            )
        }
        Err(error) => StageResult::fail(name, format!("request failed: {error}")),
    }
}

async fn stage_l2_auth(live: &PolymarketLiveConfig, clob_base: &str) -> StageResult {
    let name = "L2 auth (HMAC headers)";
    let timestamp = chrono::Utc::now().timestamp();
    let path = "/auth/api-keys";
    let headers = match sign::L2Headers::build(
        &live.operator_address,
        &live.api_key,
        &live.api_secret,
        &live.api_passphrase,
        timestamp,
        "GET",
        path,
        "",
    ) {
        Ok(h) => h,
        Err(error) => return StageResult::fail(name, format!("header build error: {error}")),
    };
    let http = crate::exchanges::http_client::build_low_latency_client();
    let resp = headers
        .apply(http.get(format!("{clob_base}{path}")))
        .send()
        .await;
    match resp {
        Ok(r) if r.status().is_success() => {
            StageResult::pass(name, "venue accepted the L2 HMAC headers")
        }
        Ok(r) => {
            let status = r.status();
            let body = r.text().await.unwrap_or_default();
            StageResult::fail(
                name,
                format!("rejected ({status}): {}", truncate(&body, 200)),
            )
        }
        Err(error) => StageResult::fail(name, format!("request failed: {error}")),
    }
}

async fn stage_preflight(onchain: &PolymarketOnchain, cfg: &VerifyConfig) -> StageResult {
    let name = "on-chain preflight";
    match onchain.check_ready(cfg.size_usd).await {
        Ok(status) if status.ready => StageResult::pass(
            name,
            format!(
                "ready - {} USDC.e, {} MATIC, all approvals set",
                status.balances.usdc_e, status.balances.matic
            ),
        ),
        Ok(status) => StageResult::fail(name, format!("not ready: {}", status.issues.join("; "))),
        Err(error) => StageResult::fail(name, format!("preflight read failed: {error}")),
    }
}

async fn stage_approvals(onchain: &PolymarketOnchain) -> StageResult {
    let name = "approvals";
    match onchain.approve_all().await {
        Ok(sent) if sent.is_empty() => StageResult::pass(name, "already approved - nothing to do"),
        Ok(sent) => {
            let detail = sent
                .iter()
                .map(|(what, hash)| format!("{what} -> {hash}"))
                .collect::<Vec<_>>()
                .join(", ");
            StageResult::pass(name, format!("granted: {detail}"))
        }
        Err(error) => StageResult::fail(name, format!("approval failed: {error}")),
    }
}

async fn stage_order(
    onchain: &PolymarketOnchain,
    cfg: &VerifyConfig,
    live: &PolymarketLiveConfig,
    clob_base: &str,
    token_id: &str,
    shares: Decimal,
) -> StageResult {
    let name = "order + balance delta";
    let before = match onchain.position_balance(token_id).await {
        Ok(b) => b,
        Err(error) => return StageResult::fail(name, format!("pre-balance read failed: {error}")),
    };
    let fill = match submit_clob_order(
        clob_base,
        live,
        token_id,
        ClobSide::Buy,
        cfg.price,
        shares,
        cfg.neg_risk,
        "FOK",
    )
    .await
    {
        Ok(fill) => fill,
        Err(error) => return StageResult::fail(name, format!("order rejected: {error}")),
    };
    if !fill.matched {
        return StageResult::fail(
            name,
            format!(
                "venue reported UNFILLED (order {}). If the book was there, the price was too \
                 low - raise POLYMARKET_VERIFY_PRICE toward the ask and retry.",
                fill.order_id
            ),
        );
    }
    let after = match onchain.position_balance(token_id).await {
        Ok(b) => b,
        Err(error) => return StageResult::fail(name, format!("post-balance read failed: {error}")),
    };
    if fill_confirmed(before, after, shares) {
        StageResult::pass(
            name,
            format!(
                "CONFIRMED on-chain: balance {before} -> {after} (+{}), order {}",
                after - before,
                fill.order_id
            ),
        )
    } else {
        // The dangerous case: the CLOB said matched, but the chain disagrees.
        StageResult::fail(
            name,
            format!(
                "PHANTOM FILL: venue said matched (order {}) but on-chain balance only moved \
                 {before} -> {after}. Do NOT trust the fill flag - investigate before live.",
                fill.order_id,
            ),
        )
    }
}

async fn stage_unwind(
    live: &PolymarketLiveConfig,
    clob_base: &str,
    cfg: &VerifyConfig,
    token_id: &str,
    shares: Decimal,
) -> StageResult {
    let name = "unwind (sell back)";
    // Sell into the bid with room to cross; getting flat matters more than the
    // last cent on a $2 test.
    let sell_price = (cfg.price * dec!(0.90)).max(dec!(0.01));
    match submit_clob_order(
        clob_base,
        live,
        token_id,
        ClobSide::Sell,
        sell_price,
        shares,
        cfg.neg_risk,
        "FOK",
    )
    .await
    {
        Ok(fill) if fill.matched => StageResult::pass(
            name,
            format!("sold the test position back (order {})", fill.order_id),
        ),
        Ok(_) => StageResult::fail(
            name,
            "sell FOK did not fill - you still hold the tiny test position; unwind it manually",
        ),
        Err(error) => StageResult::fail(name, format!("sell failed: {error} - unwind manually")),
    }
}

/// Print the staged report; returns true iff every non-skipped stage passed.
fn report(results: &[StageResult]) -> bool {
    let mut all_ok = true;
    let mut out = String::from("\n=== Polymarket live verification ===\n");
    for (i, r) in results.iter().enumerate() {
        if r.status == StageStatus::Fail {
            all_ok = false;
        }
        let _ = writeln!(
            out,
            "  {}. [{}] {} - {}",
            i + 1,
            r.status.glyph(),
            r.name,
            r.detail
        );
    }
    let _ = writeln!(
        out,
        "\n{}",
        if all_ok {
            "VERDICT: PASS - the live path is verified end-to-end. Safe to consider arming."
        } else {
            "VERDICT: FAIL - do NOT set POLYMARKET_LIVE_ENABLED. Fix the failed stage first."
        }
    );
    tracing::warn!("{out}");
    all_ok
}

fn print_gate_help(error: &GateError) {
    tracing::error!(
        "verification gate refused: {error}\n\
         To run: set POLYMARKET_VERIFY_LIVE=true, POLYMARKET_VERIFY_ACK={ACK_PHRASE:?}, \
         the operator credentials, and (for the order stage) POLYMARKET_VERIFY_TOKEN_ID to a \
         deep, liquid YES token. Use POLYMARKET_VERIFY_DRY=true to run only the free checks."
    );
}

fn truncate(s: &str, max: usize) -> String {
    if s.len() <= max {
        s.to_string()
    } else {
        format!("{}...", &s[..max])
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    /// Build an env accessor from a map for the pure gate tests.
    fn env_of(pairs: &[(&str, &str)]) -> impl Fn(&str) -> Option<String> {
        let map: HashMap<String, String> = pairs
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect();
        move |key: &str| map.get(key).cloned()
    }

    #[test]
    fn gate_refuses_without_the_live_flag() {
        let env = env_of(&[("POLYMARKET_VERIFY_ACK", ACK_PHRASE)]);
        assert_eq!(
            parse_verify_config(&env).unwrap_err(),
            GateError::NotEnabled
        );
    }

    #[test]
    fn gate_refuses_without_the_exact_ack_phrase() {
        let env = env_of(&[
            ("POLYMARKET_VERIFY_LIVE", "true"),
            ("POLYMARKET_VERIFY_ACK", "i accept"),
            ("POLYMARKET_VERIFY_DRY", "true"),
        ]);
        assert_eq!(parse_verify_config(&env).unwrap_err(), GateError::BadAck);
    }

    #[test]
    fn gate_refuses_an_oversized_test() {
        let env = env_of(&[
            ("POLYMARKET_VERIFY_LIVE", "true"),
            ("POLYMARKET_VERIFY_ACK", ACK_PHRASE),
            ("POLYMARKET_VERIFY_MAX_USD", "500"),
            ("POLYMARKET_VERIFY_DRY", "true"),
        ]);
        assert!(matches!(
            parse_verify_config(&env),
            Err(GateError::SizeTooLarge(_))
        ));
    }

    #[test]
    fn gate_rejects_a_price_outside_the_probability_band() {
        let env = env_of(&[
            ("POLYMARKET_VERIFY_LIVE", "true"),
            ("POLYMARKET_VERIFY_ACK", ACK_PHRASE),
            ("POLYMARKET_VERIFY_PRICE", "1.5"),
            ("POLYMARKET_VERIFY_DRY", "true"),
        ]);
        assert!(matches!(
            parse_verify_config(&env),
            Err(GateError::BadPrice(_))
        ));
    }

    #[test]
    fn order_stage_needs_a_token_unless_dry() {
        let base = [
            ("POLYMARKET_VERIFY_LIVE", "true"),
            ("POLYMARKET_VERIFY_ACK", ACK_PHRASE),
        ];
        // Without a token and not dry -> refused.
        assert_eq!(
            parse_verify_config(&env_of(&base)).unwrap_err(),
            GateError::OrderStageNeedsToken
        );
        // Dry run needs no token.
        let mut dry = base.to_vec();
        dry.push(("POLYMARKET_VERIFY_DRY", "true"));
        assert!(parse_verify_config(&env_of(&dry)).is_ok());
    }

    #[test]
    fn full_gate_parses_a_valid_config() {
        let env = env_of(&[
            ("POLYMARKET_VERIFY_LIVE", "true"),
            ("POLYMARKET_VERIFY_ACK", ACK_PHRASE),
            ("POLYMARKET_VERIFY_TOKEN_ID", "12345"),
            ("POLYMARKET_VERIFY_MAX_USD", "2"),
            ("POLYMARKET_VERIFY_PRICE", "0.98"),
        ]);
        let cfg = parse_verify_config(&env).expect("valid");
        assert_eq!(cfg.token_id.as_deref(), Some("12345"));
        assert_eq!(cfg.size_usd, dec!(2));
        assert_eq!(cfg.price, dec!(0.98));
        assert!(!cfg.dry);
    }

    #[test]
    fn fill_confirmed_needs_a_real_on_chain_gain() {
        // Full gain -> confirmed.
        assert!(fill_confirmed(dec!(0), dec!(2.02), dec!(2.02)));
        // Within tolerance (1% short of 2.02) -> still confirmed.
        assert!(fill_confirmed(dec!(10), dec!(12.0), dec!(2.02)));
        // No movement despite a "matched" flag -> phantom, NOT confirmed.
        assert!(!fill_confirmed(dec!(5), dec!(5), dec!(2.02)));
        // Way short -> not confirmed.
        assert!(!fill_confirmed(dec!(0), dec!(0.5), dec!(2.02)));
    }

    #[test]
    fn canonical_order_digest_is_deterministic_and_domain_sensitive() {
        let order = canonical_order();
        let binary = sign::order_signing_digest(&order, &ExchangeDomain::binary()).unwrap();
        let binary_again = sign::order_signing_digest(&order, &ExchangeDomain::binary()).unwrap();
        let neg_risk = sign::order_signing_digest(&order, &ExchangeDomain::neg_risk()).unwrap();
        assert_eq!(binary, binary_again, "same inputs -> same digest");
        assert_ne!(
            binary, neg_risk,
            "neg-risk must sign under a different domain"
        );
    }

    #[test]
    fn digest_kat_skips_without_a_reference_and_fails_on_mismatch() {
        let mut cfg = parse_verify_config(&env_of(&[
            ("POLYMARKET_VERIFY_LIVE", "true"),
            ("POLYMARKET_VERIFY_ACK", ACK_PHRASE),
            ("POLYMARKET_VERIFY_DRY", "true"),
        ]))
        .unwrap();
        assert_eq!(stage_digest_kat(&cfg).status, StageStatus::Skip);

        cfg.expect_digest = Some("0xdeadbeef".into());
        assert_eq!(stage_digest_kat(&cfg).status, StageStatus::Fail);

        // Feed our own digest back as the "reference" -> pass.
        let ours = format!(
            "0x{}",
            hex::encode(
                sign::order_signing_digest(&canonical_order(), &ExchangeDomain::binary()).unwrap()
            )
        );
        cfg.expect_digest = Some(ours);
        assert_eq!(stage_digest_kat(&cfg).status, StageStatus::Pass);
    }
}
