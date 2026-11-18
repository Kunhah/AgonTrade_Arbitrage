//! Agon risk desk rulings, as they apply to this service's carry positions.
//!
//! The AgonTrade backend's risk desk publishes, every minute, the rulings in
//! force for each user who has Agon live (`public.agon_user_rulings`, on the
//! same Postgres). This module reads them for the carry manager's owner:
//!
//! * level 3 or more on either leg's venue, or on the asset → no new carry;
//! * level 4 or more → unwind the whole carry, both legs, through the normal
//!   unwind path (which only marks a position closed once both legs are
//!   flat). A carry is a single delta-neutral unit, so "reduce part" is
//!   applied as a full unwind; closing one leg would add directional risk.
//!
//! Users in shadow mode have no rows, so nothing here acts for them. When the
//! table cannot be read, nothing is held and nothing is closed: Agon is an
//! extra safety net, not a dependency of the carry engine.

use std::time::{Duration, Instant};

use once_cell::sync::Lazy;
use sqlx::postgres::{PgConnectOptions, PgPoolOptions, PgSslMode};
use sqlx::{PgPool, Row};
use tokio::sync::Mutex;

#[derive(Debug, Clone, PartialEq)]
pub struct AgonHold {
    pub exchange: Option<String>,
    pub asset: Option<String>,
    pub level: i16,
    pub title: String,
}

pub const BLOCK_ENTRIES: i16 = 3;
pub const REDUCE_POSITIONS: i16 = 4;

/// `binance_futures` → `binance`, matching the backend's venue names.
pub fn venue_name(exchange_id: &str) -> String {
    let first = exchange_id.split(['_', '-']).next().unwrap_or(exchange_id).to_ascii_lowercase();
    match first.as_str() {
        "huobi" => "htx".into(),
        "gateio" => "gate".into(),
        "okex" => "okx".into(),
        _ => first,
    }
}

/// `BTC/USDT` → (`BTC`, `USDT`).
pub fn split_symbol(symbol: &str) -> (String, String) {
    let up = symbol.to_ascii_uppercase();
    for sep in ['/', '-', '_', ':'] {
        if let Some((b, q)) = up.split_once(sep) {
            return (b.to_string(), q.split(':').next().unwrap_or(q).to_string());
        }
    }
    for q in ["USDT", "USDC", "FDUSD", "USD"] {
        if let Some(b) = up.strip_suffix(q) {
            if !b.is_empty() {
                return (b.to_string(), q.to_string());
            }
        }
    }
    (up, String::new())
}

fn hits(h: &AgonHold, venues: &[String], base: &str, quote: &str) -> bool {
    let venue_ok = h.exchange.as_ref().map(|e| venues.iter().any(|v| v == e)).unwrap_or(true);
    let asset_ok = h
        .asset
        .as_ref()
        .map(|a| a.eq_ignore_ascii_case(base) || a.eq_ignore_ascii_case(quote))
        .unwrap_or(true);
    venue_ok && asset_ok
}

/// The strongest hold at or above `min_level` touching a carry on these venues
/// and this symbol.
pub fn strongest<'a>(holds: &'a [AgonHold], spot_venue: &str, perp_venue: &str, symbol: &str, min_level: i16) -> Option<&'a AgonHold> {
    let venues = [venue_name(spot_venue), venue_name(perp_venue)];
    let (base, quote) = split_symbol(symbol);
    holds
        .iter()
        .filter(|h| h.level >= min_level && hits(h, &venues, &base, &quote))
        .max_by_key(|h| h.level)
}

static POOL: Lazy<Mutex<Option<(Instant, Option<PgPool>)>>> = Lazy::new(|| Mutex::new(None));

async fn pool() -> Option<PgPool> {
    let mut guard = POOL.lock().await;
    if let Some((at, p)) = guard.as_ref() {
        // Retry a failed connect every five minutes, not on every tick.
        if p.is_some() || at.elapsed() < Duration::from_secs(300) {
            return p.clone();
        }
    }
    let url = std::env::var("DATABASE_URL").ok()?;
    let mut opts: PgConnectOptions = url.parse().ok()?;
    if let Ok(mode) = std::env::var("DATABASE_SSLMODE") {
        if let Ok(m) = mode.trim().parse::<PgSslMode>() {
            opts = opts.ssl_mode(m);
        }
    }
    if let Ok(cert) = std::env::var("DATABASE_SSL_ROOT_CERT") {
        if !cert.trim().is_empty() {
            opts = opts.ssl_root_cert(cert.trim());
        }
    }
    let p = PgPoolOptions::new()
        .max_connections(1)
        .acquire_timeout(Duration::from_secs(5))
        .connect_with(opts)
        .await
        .map_err(|e| tracing::warn!(target: "agon_holds", error = %e, "cannot connect for Agon rulings"))
        .ok();
    *guard = Some((Instant::now(), p.clone()));
    p
}

/// The rulings in force for this user. Empty when none, when the user is in
/// shadow mode, or when the table cannot be read.
pub async fn load(user_id: &str) -> Vec<AgonHold> {
    let Some(pool) = pool().await else { return Vec::new() };
    let rows = sqlx::query(
        "SELECT exchange, asset, level, title FROM public.agon_user_rulings \
         WHERE user_id::text = $1 AND expires_at > NOW()",
    )
    .bind(user_id)
    .fetch_all(&pool)
    .await;
    match rows {
        Ok(rows) => rows
            .into_iter()
            .map(|r| AgonHold {
                exchange: r.get("exchange"),
                asset: r.get("asset"),
                level: r.get("level"),
                title: r.get("title"),
            })
            .collect(),
        Err(e) => {
            // Before the backend has created the table this is expected.
            tracing::debug!(target: "agon_holds", error = %e, "Agon rulings unreadable; nothing held");
            Vec::new()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn hold(exchange: Option<&str>, asset: Option<&str>, level: i16) -> AgonHold {
        AgonHold { exchange: exchange.map(str::to_owned), asset: asset.map(str::to_owned), level, title: "t".into() }
    }

    #[test]
    fn matches_either_leg_or_asset() {
        let holds = vec![hold(Some("bybit"), None, 3), hold(None, Some("USDE"), 5)];
        assert_eq!(strongest(&holds, "binance", "bybit_futures", "BTC/USDT", 3).unwrap().level, 3);
        assert!(strongest(&holds, "binance", "okx_swap", "BTC/USDT", 3).is_none());
        assert_eq!(strongest(&holds, "binance", "okx", "ETH/USDE", 4).unwrap().level, 5);
        assert!(strongest(&holds, "binance", "bybit", "BTC/USDT", 4).is_none(), "level 3 never closes");
    }

    #[test]
    fn market_wide_hold_touches_everything() {
        let holds = vec![hold(None, None, 4)];
        assert!(strongest(&holds, "kucoin", "gateio_futures", "SOL/USDT", 4).is_some());
    }

    #[test]
    fn names() {
        assert_eq!(venue_name("binance_futures"), "binance");
        assert_eq!(venue_name("gateio"), "gate");
        assert_eq!(split_symbol("BTC/USDT:USDT"), ("BTC".into(), "USDT".into()));
        assert_eq!(split_symbol("ETHUSDC"), ("ETH".into(), "USDC".into()));
    }
}

/// Reads a ruling the backend published, from a real Postgres:
/// `AGON_TEST_DATABASE_URL=... cargo test --lib agon_holds::db -- --ignored`
/// (the backend's Agon schema must exist in that database).
#[cfg(test)]
mod db {
    use super::*;

    #[tokio::test]
    #[ignore]
    async fn reads_published_rulings() {
        let Ok(url) = std::env::var("AGON_TEST_DATABASE_URL") else { return };
        unsafe { std::env::set_var("DATABASE_URL", &url) };
        let pool = PgPool::connect(&url).await.unwrap();
        let user = uuid::Uuid::new_v4();
        sqlx::query(
            "INSERT INTO agon_user_rulings (user_id, event_id, exchange, asset, level, reduce_fraction, expires_at, title) \
             VALUES ($1, $2, 'kucoin', NULL, 4, 0.5, NOW() + INTERVAL '1 hour', 'Withdrawals halted across kucoin'), \
                    ($1, $3, NULL, 'USDE', 3, 0.5, NOW() - INTERVAL '1 hour', 'expired one')",
        )
        .bind(user)
        .bind(uuid::Uuid::new_v4())
        .bind(uuid::Uuid::new_v4())
        .execute(&pool)
        .await
        .unwrap();
        let holds = load(&user.to_string()).await;
        assert_eq!(holds.len(), 1, "expired rulings are ignored");
        let h = strongest(&holds, "binance", "kucoin_futures", "BTC/USDT", REDUCE_POSITIONS).unwrap();
        assert_eq!(h.level, 4);
        assert!(load(&uuid::Uuid::new_v4().to_string()).await.is_empty(), "other users get nothing");
    }
}
