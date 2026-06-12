use crate::security::crypto::verify_password_secure;
use anyhow::{Result, anyhow};
use axum::http::HeaderMap;
use once_cell::sync::Lazy;
use regex::Regex;

// Compiled regex patterns for performance
static EMAIL_REGEX: Lazy<Regex> =
    Lazy::new(|| Regex::new(r"^[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}$").unwrap());

static USERNAME_REGEX: Lazy<Regex> = Lazy::new(|| Regex::new(r"^[a-zA-Z0-9_-]{3,50}$").unwrap());

static SYMBOL_REGEX: Lazy<Regex> =
    Lazy::new(|| Regex::new(r"^[A-Z]{2,10}(?:USD|USDT|BTC|ETH)?$").unwrap());

static API_KEY_REGEX: Lazy<Regex> = Lazy::new(|| Regex::new(r"^[A-Za-z0-9+/=]{20,500}$").unwrap());

/// Validate password from headers against the stored password hash.
pub fn validate_password(headers: &HeaderMap, stored_hash: &str) -> bool {
    // Extract password from headers (e.g., Authorization: Bearer <password>)
    let auth_header = match headers.get("authorization") {
        Some(header) => match header.to_str() {
            Ok(h) => h,
            Err(_) => return false,
        },
        None => return false,
    };

    // Remove "Bearer " prefix if present
    let password = auth_header.trim_start_matches("Bearer ").trim();

    verify_password_secure(password, stored_hash).unwrap_or(false)
}

/// Validate password strength
pub fn validate_password_strength(password: &str) -> Result<()> {
    if password.len() < 12 {
        return Err(anyhow!("Password must be at least 12 characters long"));
    }

    if password.len() > 128 {
        return Err(anyhow!("Password must be less than 128 characters long"));
    }

    let has_lower = password.chars().any(|c| c.is_lowercase());
    let has_upper = password.chars().any(|c| c.is_uppercase());
    let has_digit = password.chars().any(|c| c.is_numeric());
    let has_special = password
        .chars()
        .any(|c| "!@#$%^&*()_+-=[]{}|;:,.<>?".contains(c));

    if !has_lower {
        return Err(anyhow!(
            "Password must contain at least one lowercase letter"
        ));
    }

    if !has_upper {
        return Err(anyhow!(
            "Password must contain at least one uppercase letter"
        ));
    }

    if !has_digit {
        return Err(anyhow!("Password must contain at least one digit"));
    }

    if !has_special {
        return Err(anyhow!(
            "Password must contain at least one special character"
        ));
    }

    // Check for common weak passwords
    let lowercase_password = password.to_lowercase();
    let weak_passwords = [
        "password", "123456", "qwerty", "admin", "letmein", "welcome", "monkey", "dragon",
        "princess", "sunshine",
    ];

    for weak in weak_passwords {
        if lowercase_password.contains(weak) {
            return Err(anyhow!("Password contains common weak patterns"));
        }
    }

    Ok(())
}

/// Validate email format
pub fn validate_email(email: &str) -> Result<()> {
    if email.len() > 254 {
        return Err(anyhow!("Email address too long"));
    }

    if !EMAIL_REGEX.is_match(email) {
        return Err(anyhow!("Invalid email format"));
    }

    Ok(())
}

/// Validate username
pub fn validate_username(username: &str) -> Result<()> {
    if !USERNAME_REGEX.is_match(username) {
        return Err(anyhow!(
            "Username must be 3-50 characters, alphanumeric, underscore, or hyphen only"
        ));
    }

    let reserved_usernames = [
        "admin",
        "root",
        "administrator",
        "api",
        "system",
        "null",
        "undefined",
    ];

    if reserved_usernames.contains(&username.to_lowercase().as_str()) {
        return Err(anyhow!("Username is reserved"));
    }

    Ok(())
}

/// Validate trading symbol
pub fn validate_trading_symbol(symbol: &str) -> Result<()> {
    if !SYMBOL_REGEX.is_match(symbol) {
        return Err(anyhow!("Invalid trading symbol format"));
    }

    Ok(())
}

/// Validate API key format
pub fn validate_api_key(api_key: &str) -> Result<()> {
    if api_key.trim().is_empty() {
        return Err(anyhow!("API key cannot be empty"));
    }

    if !API_KEY_REGEX.is_match(api_key) {
        return Err(anyhow!("Invalid API key format"));
    }

    Ok(())
}

/// Sanitize user input to prevent XSS
pub fn sanitize_input(input: &str) -> String {
    input
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
        .replace('\'', "&#x27;")
        .replace('&', "&amp;")
}

/// Validate numeric ranges for trading parameters
pub fn validate_trading_params(
    quantity: f64,
    leverage: Option<i32>,
    stop_loss: f64,
    take_profit: f64,
) -> Result<()> {
    if quantity <= 0.0 || quantity > 1_000_000.0 {
        return Err(anyhow!("Quantity must be between 0 and 1,000,000"));
    }

    if let Some(lev) = leverage {
        if lev < 1 || lev > 125 {
            return Err(anyhow!("Leverage must be between 1x and 125x"));
        }
    }

    if stop_loss < 0.0 || stop_loss > 1.0 {
        return Err(anyhow!("Stop loss must be between 0% and 100%"));
    }

    if take_profit < 0.0 || take_profit > 10.0 {
        return Err(anyhow!("Take profit must be between 0% and 1000%"));
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_password_validation() {
        assert!(validate_password_strength("StrongP@ssw0rd123").is_ok());
        assert!(validate_password_strength("weak").is_err());
        assert!(validate_password_strength("NoSpecialChars123").is_err());
        assert!(validate_password_strength("password123").is_err()); // Common weak password
    }

    #[test]
    fn test_email_validation() {
        assert!(validate_email("user@example.com").is_ok());
        assert!(validate_email("invalid-email").is_err());
        assert!(validate_email("@invalid.com").is_err());
    }

    #[test]
    fn test_username_validation() {
        assert!(validate_username("validuser123").is_ok());
        assert!(validate_username("admin").is_err()); // Reserved
        assert!(validate_username("us").is_err()); // Too short
        assert!(validate_username("user@invalid").is_err()); // Invalid chars
    }

    #[test]
    fn test_trading_symbol_validation() {
        assert!(validate_trading_symbol("BTCUSDT").is_ok());
        assert!(validate_trading_symbol("ETH").is_ok());
        assert!(validate_trading_symbol("invalid123").is_err());
    }
}
