//! Subscription tier limits for the arbitrage service.
//!
//! EpochalQuant gates every paid capability on the user's subscription tier.
//! This service shares the EpochalQuant Postgres, so the **authoritative** tier
//! (and the live-trading risk acknowledgement) come from `public.users` — never
//! from the JWT, which a client could in principle forge. The JWT `tier` claim
//! is only a fallback when the row can't be read.
//!
//! The arbitrage ladder mirrors the backend's bot ladder (`active_bots`,
//! `max_exchanges`) and capital ladder (`amount_tradeable`) so the product is
//! consistent across the platform:
//!
//! | Tier       | bots | active | accounts | max notional | live |
//! |------------|------|--------|----------|--------------|------|
//! | Free       |  1   |   1    |    1     | $10,000      | no   |
//! | Basic      |  3   |   3    |    2     | $25,000      | yes  |
//! | Pro        | 10   |  10    |    3     | $100,000     | yes  |
//! | Advanced   | 25   |  25    |    5     | $250,000     | yes  |
//! | VIP        | 50   |  50    |    8     | $750,000     | yes  |
//! | Fund       | 100  | 100    |   15     | $2,000,000   | yes  |
//! | Enterprise |  ∞   |  ∞     |   ∞      | $9,999,999   | yes  |

use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use serde_json::Value;

/// "Unlimited" sentinel — matches the backend's `999999` convention.
pub const UNLIMITED: u32 = 999_999;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UserTier {
    Free,
    Basic,
    Pro,
    Advanced,
    VIP,
    Fund,
    Enterprise,
}

impl UserTier {
    /// Map the Postgres `users.tier` integer (0-6) to a tier; unknown → Free.
    pub fn from_i32(tier: i32) -> Self {
        match tier {
            1 => UserTier::Basic,
            2 => UserTier::Pro,
            3 => UserTier::Advanced,
            4 => UserTier::VIP,
            5 => UserTier::Fund,
            6 => UserTier::Enterprise,
            _ => UserTier::Free,
        }
    }

    /// Lenient string parse, matching the backend (`"starter"` == Free). Used
    /// only for the JWT-claim fallback when the DB row can't be read.
    pub fn from_str_lenient(value: &str) -> Self {
        match value.trim().to_lowercase().as_str() {
            "basic" => UserTier::Basic,
            "pro" => UserTier::Pro,
            "advanced" => UserTier::Advanced,
            "vip" => UserTier::VIP,
            "fund" => UserTier::Fund,
            "enterprise" => UserTier::Enterprise,
            _ => UserTier::Free, // "free", "starter", anything else
        }
    }

    pub fn label(&self) -> &'static str {
        match self {
            UserTier::Free => "Free",
            UserTier::Basic => "Basic",
            UserTier::Pro => "Pro",
            UserTier::Advanced => "Advanced",
            UserTier::VIP => "VIP",
            UserTier::Fund => "Fund",
            UserTier::Enterprise => "Enterprise",
        }
    }
}

/// Per-tier caps the arbitrage API enforces.
#[derive(Debug, Clone)]
pub struct ArbTierLimits {
    /// Total arbitrage bots (profiles) a user may own.
    pub max_profiles: u32,
    /// Profiles that may be active (running) at once.
    pub max_active_profiles: u32,
    /// Connected exchange accounts (API-key sets).
    pub max_exchange_accounts: u32,
    /// Ceiling on any single configured per-trade notional (quote USD).
    pub max_trade_notional_usd: Decimal,
    /// Whether the tier may run LIVE (real-money) bots at all. Live also always
    /// requires the user to have accepted the risk disclosure (see
    /// [`UserEntitlement::risk_acknowledged`]).
    pub allow_live: bool,
}

impl ArbTierLimits {
    pub fn for_tier(tier: UserTier) -> Self {
        match tier {
            UserTier::Free => Self {
                max_profiles: 1,
                max_active_profiles: 1,
                max_exchange_accounts: 1,
                max_trade_notional_usd: dec!(10_000),
                allow_live: false,
            },
            UserTier::Basic => Self {
                max_profiles: 3,
                max_active_profiles: 3,
                max_exchange_accounts: 2,
                max_trade_notional_usd: dec!(25_000),
                allow_live: true,
            },
            UserTier::Pro => Self {
                max_profiles: 10,
                max_active_profiles: 10,
                max_exchange_accounts: 3,
                max_trade_notional_usd: dec!(100_000),
                allow_live: true,
            },
            UserTier::Advanced => Self {
                max_profiles: 25,
                max_active_profiles: 25,
                max_exchange_accounts: 5,
                max_trade_notional_usd: dec!(250_000),
                allow_live: true,
            },
            UserTier::VIP => Self {
                max_profiles: 50,
                max_active_profiles: 50,
                max_exchange_accounts: 8,
                max_trade_notional_usd: dec!(750_000),
                allow_live: true,
            },
            UserTier::Fund => Self {
                max_profiles: 100,
                max_active_profiles: 100,
                max_exchange_accounts: 15,
                max_trade_notional_usd: dec!(2_000_000),
                allow_live: true,
            },
            UserTier::Enterprise => Self {
                max_profiles: UNLIMITED,
                max_active_profiles: UNLIMITED,
                max_exchange_accounts: UNLIMITED,
                max_trade_notional_usd: dec!(9_999_999),
                allow_live: true,
            },
        }
    }

    /// Apply per-org Enterprise overrides from the `users.enterprise_config`
    /// JSONB column (shape: `{ "limits": { "max_profiles": 500, ... } }` or the
    /// keys at top level), mirroring the backend's `apply_enterprise_overrides`.
    pub fn apply_enterprise_overrides(&mut self, config: &Value) {
        let get = |key: &str| -> Option<&Value> {
            config
                .get("limits")
                .and_then(|l| l.get(key))
                .or_else(|| config.get(key))
        };
        if let Some(v) = get("max_profiles").and_then(Value::as_u64) {
            self.max_profiles = v as u32;
        }
        if let Some(v) = get("max_active_profiles").and_then(Value::as_u64) {
            self.max_active_profiles = v as u32;
        }
        if let Some(v) = get("max_exchange_accounts").and_then(Value::as_u64) {
            self.max_exchange_accounts = v as u32;
        }
        if let Some(v) = get("max_trade_notional_usd")
            .and_then(|x| x.as_f64())
            .and_then(Decimal::from_f64_retain)
        {
            self.max_trade_notional_usd = v;
        }
        if let Some(v) = get("allow_live").and_then(Value::as_bool) {
            self.allow_live = v;
        }
    }
}

/// A user's resolved entitlement: tier, whether they accepted the live-trading
/// risk disclosure, and the concrete caps.
#[derive(Debug, Clone)]
pub struct UserEntitlement {
    pub tier: UserTier,
    pub risk_acknowledged: bool,
    pub limits: ArbTierLimits,
}

impl UserEntitlement {
    /// Build from a tier + risk flag (+ optional enterprise config).
    pub fn new(tier: UserTier, risk_acknowledged: bool, enterprise_config: Option<&Value>) -> Self {
        let mut limits = ArbTierLimits::for_tier(tier);
        if matches!(tier, UserTier::Enterprise) {
            if let Some(config) = enterprise_config {
                limits.apply_enterprise_overrides(config);
            }
        }
        Self {
            tier,
            risk_acknowledged,
            limits,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn free_is_paper_only_with_tight_caps() {
        let e = UserEntitlement::new(UserTier::Free, true, None);
        assert!(!e.limits.allow_live);
        assert_eq!(e.limits.max_profiles, 1);
        assert_eq!(e.limits.max_exchange_accounts, 1);
        assert_eq!(e.limits.max_trade_notional_usd, dec!(10_000));
    }

    #[test]
    fn paid_tiers_scale_up_and_allow_live() {
        for tier in [
            UserTier::Basic,
            UserTier::Pro,
            UserTier::VIP,
            UserTier::Fund,
        ] {
            let e = UserEntitlement::new(tier, false, None);
            assert!(e.limits.allow_live, "{} should allow live", tier.label());
        }
        assert!(
            ArbTierLimits::for_tier(UserTier::VIP).max_profiles
                > ArbTierLimits::for_tier(UserTier::Pro).max_profiles
        );
    }

    #[test]
    fn enterprise_overrides_apply() {
        let cfg = serde_json::json!({ "limits": { "max_profiles": 500, "allow_live": false } });
        let e = UserEntitlement::new(UserTier::Enterprise, true, Some(&cfg));
        assert_eq!(e.limits.max_profiles, 500);
        assert!(!e.limits.allow_live);
    }

    #[test]
    fn tier_from_i32_ladder() {
        assert_eq!(UserTier::from_i32(0), UserTier::Free);
        assert_eq!(UserTier::from_i32(5), UserTier::Fund);
        assert_eq!(UserTier::from_i32(99), UserTier::Free);
    }
}
