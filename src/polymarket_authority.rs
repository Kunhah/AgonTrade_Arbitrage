//! Per-user live authority resolution for Polymarket (custody model D3).
//!
//! The house live path is a single server-side operator wallet
//! ([`PolymarketLiveConfig::from_env`]). That is fine for the platform's own
//! trading, but a *per-user* bot must never trade from the house wallet or from
//! another user's authority. This module answers, for one `user_id`, "what live
//! authority - if any - may this bot use?", and resolves it into a
//! [`PolymarketLiveConfig`] whose **funder is the user's own deposit wallet**
//! while the **signer stays the platform session key** (non-custodial: the
//! session key can trade the deposit wallet but cannot withdraw from it).
//!
//! The cardinal rule: **no silent fallback to the house wallet.** A user who
//! hasn't completed the "approve once" delegation simply doesn't trade live -
//! their bot stays paper. Trading one user's funds under another's intent, or
//! the house's funds under a user's, is the exact failure this prevents.
//!
//! The decision is a pure function ([`decide`]) so every branch is unit-tested;
//! [`live_config_for`] is the thin async wrapper that reads the delegation from
//! the database and builds the config.

use crate::database::PgClient;
use crate::exchanges::polymarket_exec::PolymarketLiveConfig;
use crate::exchanges::polymarket_sign::{self as sign, SignatureType};

/// The outcome of resolving a user's live authority.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AuthorityDecision {
    /// Trade live for this user against their own deposit wallet.
    Delegated { deposit_wallet: String },
    /// No live authority - stay paper. Carries why, for telemetry.
    Paper(PaperReason),
}

/// Why a user's bot resolved to paper.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PaperReason {
    /// No house/operator config at all (no `POLYMARKET_*` creds).
    NoHouseConfig,
    /// Operator creds present but `POLYMARKET_LIVE_ENABLED` is off.
    LiveDisabled,
    /// The user hasn't completed the delegation ("approve once") flow.
    NoDelegation,
    /// The user's delegation uses a signature type this executor can't sign.
    UnsupportedSignatureType(i16),
}

impl PaperReason {
    pub fn as_str(&self) -> &'static str {
        match self {
            PaperReason::NoHouseConfig => "no_house_config",
            PaperReason::LiveDisabled => "live_disabled",
            PaperReason::NoDelegation => "no_delegation",
            PaperReason::UnsupportedSignatureType(_) => "unsupported_signature_type",
        }
    }
}

/// Pure decision: given whether a house config exists, whether live is enabled,
/// and the user's active delegation (deposit wallet + signature type), decide
/// the authority. No I/O - the whole policy is testable here.
pub fn decide(
    house_present: bool,
    live_enabled: bool,
    delegation: Option<(String, i16)>,
) -> AuthorityDecision {
    if !house_present {
        return AuthorityDecision::Paper(PaperReason::NoHouseConfig);
    }
    if !live_enabled {
        return AuthorityDecision::Paper(PaperReason::LiveDisabled);
    }
    match delegation {
        // Only POLY_1271 (deposit wallet) is a supported per-user path.
        Some((wallet, sig))
            if SignatureType::from_u8(sig as u8) == Some(SignatureType::Poly1271) =>
        {
            AuthorityDecision::Delegated {
                deposit_wallet: wallet,
            }
        }
        Some((_, sig)) => AuthorityDecision::Paper(PaperReason::UnsupportedSignatureType(sig)),
        None => AuthorityDecision::Paper(PaperReason::NoDelegation),
    }
}

/// Resolve a per-user live config, or `None` (stay paper). Reads the user's
/// delegation from the DB; never falls back to the house wallet.
///
/// A returned config still won't place a live order unless the bot is non-paper
/// AND `delegation_verified` is set on the config (the ERC-7739 signing gate) -
/// this only decides *whose* authority, not whether the signing path is proven.
pub async fn live_config_for(user_id: &str, pg: &PgClient) -> Option<PolymarketLiveConfig> {
    let house = PolymarketLiveConfig::from_env();
    let house_present = house.is_some();
    let live_enabled = house.as_ref().map(|c| c.live_enabled).unwrap_or(false);

    let delegation = pg
        .active_polymarket_delegation(user_id)
        .await
        .ok()
        .flatten();

    match decide(house_present, live_enabled, delegation) {
        AuthorityDecision::Delegated { deposit_wallet } => {
            let house = house?;
            match sign::parse_address(&deposit_wallet) {
                Ok(addr) => Some(house.delegated_for(addr)),
                Err(error) => {
                    tracing::warn!(
                        user = user_id,
                        ?error,
                        "polymarket: bad deposit wallet in delegation - staying paper"
                    );
                    None
                }
            }
        }
        AuthorityDecision::Paper(reason) => {
            tracing::debug!(
                user = user_id,
                reason = reason.as_str(),
                "polymarket: no live authority - paper"
            );
            None
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // POLY_1271 = signature type 3.
    const POLY_1271: i16 = 3;

    #[test]
    fn no_house_config_is_paper() {
        assert_eq!(
            decide(false, true, Some(("0xwallet".into(), POLY_1271))),
            AuthorityDecision::Paper(PaperReason::NoHouseConfig)
        );
    }

    #[test]
    fn live_disabled_is_paper_even_with_a_delegation() {
        assert_eq!(
            decide(true, false, Some(("0xwallet".into(), POLY_1271))),
            AuthorityDecision::Paper(PaperReason::LiveDisabled)
        );
    }

    #[test]
    fn no_delegation_never_falls_back_to_house() {
        // The cardinal rule: a user without a delegation does NOT trade the
        // house wallet - they stay paper.
        assert_eq!(
            decide(true, true, None),
            AuthorityDecision::Paper(PaperReason::NoDelegation)
        );
    }

    #[test]
    fn a_valid_delegation_authorises_the_users_own_wallet() {
        assert_eq!(
            decide(true, true, Some(("0xdeadbeef".into(), POLY_1271))),
            AuthorityDecision::Delegated {
                deposit_wallet: "0xdeadbeef".into()
            }
        );
    }

    #[test]
    fn an_unsupported_signature_type_is_paper() {
        // e.g. a legacy proxy (type 1) - this executor only signs POLY_1271.
        assert_eq!(
            decide(true, true, Some(("0xwallet".into(), 1))),
            AuthorityDecision::Paper(PaperReason::UnsupportedSignatureType(1))
        );
    }
}
