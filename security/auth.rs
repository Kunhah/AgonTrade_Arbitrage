use std::env;
use std::sync::Arc;

use anyhow::{Result, anyhow};
use axum::Json;
use axum::extract::{Request, State};
use axum::http::{HeaderMap, StatusCode, header};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use chrono::Utc;
use jsonwebtoken::{Algorithm, DecodingKey, Validation, decode};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tracing::warn;

/// Claims as issued by the EpochalQuant backend (`EpochalQuant_Bot`). The
/// backend signs Ed25519 (EdDSA) access tokens whose `sub` is the user's UUID.
/// We keep this permissive (extra fields flattened, `tier`/`token_use` as raw
/// JSON) so the arbitrage service never has to track the backend's exact enum
/// representations — it only needs the subject, expiry, and a best-effort tier.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EpochalQuantClaims {
    pub sub: String,
    pub exp: i64,
    #[serde(default)]
    pub iat: Option<i64>,
    #[serde(default)]
    pub iss: Option<String>,
    #[serde(default)]
    pub aud: Option<Value>,
    #[serde(default)]
    pub username: Option<String>,
    #[serde(default)]
    pub email: Option<String>,
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default)]
    pub tier: Option<Value>,
    /// Token kind as minted by the backend (`access` or `refresh`, snake_case).
    /// Captured as a named field (not via `extra`) so it can be enforced: only
    /// short-lived `access` tokens may authenticate here — long-lived `refresh`
    /// tokens must never reach a fund-moving endpoint.
    #[serde(default)]
    pub token_use: Option<String>,
    #[serde(flatten)]
    pub extra: Value,
}

#[derive(Debug, Clone)]
pub struct AuthenticatedUser {
    pub user_id: String,
    pub email: Option<String>,
    pub name: Option<String>,
    pub tier: String,
    pub claims: EpochalQuantClaims,
}

#[derive(Clone)]
pub struct AuthService {
    decoding_key: DecodingKey,
    issuer: Option<String>,
    audience: Option<String>,
}

fn read_pem_env(key: &str) -> Result<String> {
    let raw = env::var(key)?;
    // Compose/.env files commonly store the PEM with escaped newlines.
    Ok(raw.replace("\\n", "\n").trim().to_string())
}

impl AuthService {
    /// Build the validator from the SAME environment the EpochalQuant backend
    /// uses, so a session minted by the backend authenticates here verbatim:
    /// `JWT_PUBLIC_SECRET` (Ed25519 public PEM), `JWT_ISSUER`, `JWT_AUDIENCE`.
    pub fn from_env() -> Result<Self> {
        let public_pem = read_pem_env("JWT_PUBLIC_SECRET")
            .map_err(|_| anyhow!("missing JWT_PUBLIC_SECRET (Ed25519 public PEM)"))?;
        if !public_pem.contains("BEGIN PUBLIC KEY") {
            return Err(anyhow!("JWT_PUBLIC_SECRET must contain a PEM public key"));
        }
        let decoding_key = DecodingKey::from_ed_pem(public_pem.as_bytes())
            .map_err(|e| anyhow!("invalid JWT_PUBLIC_SECRET PEM: {e}"))?;

        Ok(Self {
            decoding_key,
            issuer: env::var("JWT_ISSUER").ok().filter(|v| !v.trim().is_empty()),
            audience: env::var("JWT_AUDIENCE")
                .ok()
                .filter(|v| !v.trim().is_empty()),
        })
    }

    pub fn validate_token(&self, token: &str) -> Result<AuthenticatedUser> {
        let mut validation = Validation::new(Algorithm::EdDSA);
        validation.validate_exp = true;
        validation.leeway = 30;

        if let Some(issuer) = &self.issuer {
            validation.set_issuer(&[issuer]);
        }
        if let Some(audience) = &self.audience {
            validation.set_audience(&[audience]);
        }

        let data = decode::<EpochalQuantClaims>(token, &self.decoding_key, &validation)
            .map_err(|error| anyhow!("token validation failed: {error}"))?;

        if data.claims.sub.trim().is_empty() {
            return Err(anyhow!("token subject is empty"));
        }

        // Reject anything that is not an `access` token. The backend mints
        // `token_use` on every token it signs, so a missing/`refresh` value is
        // either a refresh token (30-day lifetime) or a malformed token —
        // neither may authenticate to the arbitrage (fund-moving) endpoints.
        match data.claims.token_use.as_deref() {
            Some(value) if value.eq_ignore_ascii_case("access") => {}
            other => {
                return Err(anyhow!(
                    "token_use must be \"access\" (got {})",
                    other.unwrap_or("<missing>")
                ));
            }
        }

        let tier = tier_to_string(data.claims.tier.as_ref());
        Ok(AuthenticatedUser {
            user_id: data.claims.sub.clone(),
            email: data.claims.email.clone(),
            name: data
                .claims
                .name
                .clone()
                .or_else(|| data.claims.username.clone()),
            tier,
            claims: data.claims,
        })
    }
}

/// EpochalQuant serializes `UserTier` as a lowercase string ("free", "pro", ...)
/// but be liberal: also accept the numeric ladder (0=free .. 6=enterprise).
fn tier_to_string(tier: Option<&Value>) -> String {
    match tier {
        Some(Value::String(s)) if !s.trim().is_empty() => s.trim().to_lowercase(),
        Some(Value::Number(n)) => match n.as_i64() {
            Some(0) => "free",
            Some(1) => "basic",
            Some(2) => "pro",
            Some(3) => "advanced",
            Some(4) => "vip",
            Some(5) => "fund",
            Some(6) => "enterprise",
            _ => "free",
        }
        .to_string(),
        _ => "free".to_string(),
    }
}

pub async fn auth_middleware(
    State(auth): State<Arc<AuthService>>,
    mut request: Request,
    next: Next,
) -> Response {
    let token = match extract_token(request.headers()) {
        Some(token) => token,
        None => {
            return (
                StatusCode::UNAUTHORIZED,
                Json(json!({
                    "error": "missing_auth",
                    "message": "Expected an EpochalQuant Bearer token or access_token session cookie"
                })),
            )
                .into_response();
        }
    };

    match auth.validate_token(&token) {
        Ok(user) => {
            request.extensions_mut().insert(user);
            next.run(request).await
        }
        Err(error) => {
            warn!(?error, "authentication failed");
            (
                StatusCode::UNAUTHORIZED,
                Json(json!({
                    "error": "invalid_auth",
                    "message": "Invalid or expired EpochalQuant session token.",
                })),
            )
                .into_response()
        }
    }
}

pub fn extract_token(headers: &HeaderMap) -> Option<String> {
    extract_bearer_token(headers).or_else(|| extract_session_cookie(headers))
}

fn extract_bearer_token(headers: &HeaderMap) -> Option<String> {
    let value = headers.get(header::AUTHORIZATION)?.to_str().ok()?;
    let token = value.strip_prefix("Bearer ")?;
    Some(token.trim().to_string())
}

/// Read the access token from the cookies the EpochalQuant frontend sets
/// (`access_token` / `access_token_public`), matching the backend's
/// `bearer_or_cookie_access_token` extraction so same-origin browser calls
/// authenticate without any Authorization header.
fn extract_session_cookie(headers: &HeaderMap) -> Option<String> {
    let raw = headers.get(header::COOKIE)?.to_str().ok()?;

    for part in raw.split(';') {
        let trimmed = part.trim();
        for name in ["access_token", "access_token_public"] {
            if let Some(value) = trimmed.strip_prefix(&format!("{name}=")) {
                let value = value.trim();
                if !value.is_empty() {
                    return Some(value.to_string());
                }
            }
        }
    }

    None
}

pub fn current_unix_timestamp() -> usize {
    Utc::now().timestamp().max(0) as usize
}

#[cfg(test)]
mod tests {
    use super::*;
    use jsonwebtoken::{EncodingKey, Header, encode};
    use serde_json::json;

    // Ed25519 keypair (PKCS#8 PEM) used only for the auth round-trip test.
    const TEST_PRIVATE_PEM: &str = "-----BEGIN PRIVATE KEY-----\nMC4CAQAwBQYDK2VwBCIEIEdv4at39c08CgtprJ85cu9YxS0l8FTFs5KUdN8+ZG/0\n-----END PRIVATE KEY-----";
    const TEST_PUBLIC_PEM: &str = "-----BEGIN PUBLIC KEY-----\nMCowBQYDK2VwAyEAzQA3RQNbgxSAMu+qtDdi3r9GkaIT9wtmON1RiAca+Ww=\n-----END PUBLIC KEY-----";

    #[test]
    fn extracts_access_token_cookie() {
        let mut headers = HeaderMap::new();
        headers.insert(
            header::COOKIE,
            "csrf_token=abc; access_token=test-token; foo=bar"
                .parse()
                .unwrap(),
        );

        assert_eq!(extract_token(&headers).as_deref(), Some("test-token"));
    }

    #[test]
    fn validates_eddsa_token() {
        let claims = json!({
            "sub": "11111111-1111-1111-1111-111111111111",
            "username": "trader",
            "tier": "pro",
            "token_use": "access",
            "iss": "epochalquant",
            "aud": "epochalquant-users",
            "exp": current_unix_timestamp() + 3600,
            "iat": current_unix_timestamp(),
            "jti": "test",
        });

        let mut header = Header::new(Algorithm::EdDSA);
        header.typ = Some("JWT".to_string());
        let token = encode(
            &header,
            &claims,
            &EncodingKey::from_ed_pem(TEST_PRIVATE_PEM.as_bytes()).unwrap(),
        )
        .unwrap();

        let service = AuthService {
            decoding_key: DecodingKey::from_ed_pem(TEST_PUBLIC_PEM.as_bytes()).unwrap(),
            issuer: Some("epochalquant".to_string()),
            audience: Some("epochalquant-users".to_string()),
        };

        let user = service.validate_token(&token).unwrap();
        assert_eq!(user.user_id, "11111111-1111-1111-1111-111111111111");
        assert_eq!(user.tier, "pro");
    }

    fn sign(claims: Value) -> String {
        let mut header = Header::new(Algorithm::EdDSA);
        header.typ = Some("JWT".to_string());
        encode(
            &header,
            &claims,
            &EncodingKey::from_ed_pem(TEST_PRIVATE_PEM.as_bytes()).unwrap(),
        )
        .unwrap()
    }

    fn test_service() -> AuthService {
        AuthService {
            decoding_key: DecodingKey::from_ed_pem(TEST_PUBLIC_PEM.as_bytes()).unwrap(),
            issuer: Some("epochalquant".to_string()),
            audience: Some("epochalquant-users".to_string()),
        }
    }

    #[test]
    fn rejects_refresh_token() {
        // A 30-day refresh token is signed by the same key, so it passes the
        // signature/issuer/audience checks — only the token_use guard stops it
        // from authenticating to fund-moving endpoints.
        let token = sign(json!({
            "sub": "11111111-1111-1111-1111-111111111111",
            "tier": "pro",
            "token_use": "refresh",
            "iss": "epochalquant",
            "aud": "epochalquant-users",
            "exp": current_unix_timestamp() + 30 * 24 * 3600,
            "iat": current_unix_timestamp(),
        }));
        assert!(test_service().validate_token(&token).is_err());
    }

    #[test]
    fn rejects_token_without_token_use() {
        let token = sign(json!({
            "sub": "11111111-1111-1111-1111-111111111111",
            "tier": "pro",
            "iss": "epochalquant",
            "aud": "epochalquant-users",
            "exp": current_unix_timestamp() + 3600,
            "iat": current_unix_timestamp(),
        }));
        assert!(test_service().validate_token(&token).is_err());
    }
}
