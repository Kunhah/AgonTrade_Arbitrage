//! Shared request-signing primitives for the venue adapters.
//!
//! Every private REST API reduces to "HMAC some venue-specific prehash with the
//! secret, then encode it". The prehash layout is where venues genuinely differ
//! and stays in each adapter, next to the docs it follows; the HMAC and the
//! encodings are identical everywhere and live here so the long tail of venues
//! doesn't carry a dozen copies of the same four lines.

use base64::{Engine as _, engine::general_purpose};
use hmac::{Hmac, Mac};
use sha2::{Digest, Sha256, Sha384, Sha512};

fn hmac_bytes<M: Mac + hmac::digest::KeyInit>(secret: &str, payload: &str) -> Vec<u8> {
    let mut mac = <M as hmac::digest::KeyInit>::new_from_slice(secret.as_bytes())
        .expect("HMAC accepts keys of any length");
    mac.update(payload.as_bytes());
    mac.finalize().into_bytes().to_vec()
}

pub fn hmac_sha256_hex(secret: &str, payload: &str) -> String {
    hex::encode(hmac_bytes::<Hmac<Sha256>>(secret, payload))
}

pub fn hmac_sha256_base64(secret: &str, payload: &str) -> String {
    general_purpose::STANDARD.encode(hmac_bytes::<Hmac<Sha256>>(secret, payload))
}

pub fn hmac_sha384_hex(secret: &str, payload: &str) -> String {
    hex::encode(hmac_bytes::<Hmac<Sha384>>(secret, payload))
}

pub fn hmac_sha512_hex(secret: &str, payload: &str) -> String {
    hex::encode(hmac_bytes::<Hmac<Sha512>>(secret, payload))
}

pub fn sha512_hex(payload: &str) -> String {
    hex::encode(Sha512::digest(payload.as_bytes()))
}

pub fn base64_encode(payload: &str) -> String {
    general_purpose::STANDARD.encode(payload.as_bytes())
}

/// RFC 3986 percent-encoding: unreserved characters pass through, everything
/// else becomes `%XX` with uppercase hex. Signed query strings must be encoded
/// byte-identically to what is sent, and `application/x-www-form-urlencoded`
/// (`+` for space) is *not* what HTX or Poloniex hash.
pub fn percent_encode(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    for byte in raw.bytes() {
        match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                out.push(byte as char)
            }
            other => out.push_str(&format!("%{other:02X}")),
        }
    }
    out
}

/// `key=value&...` sorted by key, values percent-encoded. The one canonical
/// query form the query-signing venues (BingX, HTX, Poloniex, XT) all hash.
pub fn sorted_query(params: &[(&str, String)]) -> String {
    let mut pairs: Vec<(&str, &String)> = params.iter().map(|(k, v)| (*k, v)).collect();
    pairs.sort_by(|a, b| a.0.cmp(b.0));
    pairs
        .iter()
        .map(|(key, value)| format!("{key}={}", percent_encode(value)))
        .collect::<Vec<_>>()
        .join("&")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hmac_sha256_hex_matches_rfc_4231_case_2() {
        // RFC 4231 test case 2: key "Jefe", data "what do ya want for nothing?".
        assert_eq!(
            hmac_sha256_hex("Jefe", "what do ya want for nothing?"),
            "5bdcc146bf60754e6a042426089575c75a003f089d2739839dec58b964ec3843"
        );
    }

    #[test]
    fn hmac_sha512_hex_matches_rfc_4231_case_2() {
        assert_eq!(
            hmac_sha512_hex("Jefe", "what do ya want for nothing?"),
            "164b7a7bfcf819e2e395fbe73b56e0a387bd64222e831fd610270cd7ea250554\
             9758bf75c05a994a6d034f65f8f0e6fdcaeab1a34d4a6b4b636e070a38bce737"
        );
    }

    #[test]
    fn hmac_sha384_hex_matches_rfc_4231_case_2() {
        assert_eq!(
            hmac_sha384_hex("Jefe", "what do ya want for nothing?"),
            "af45d2e376484031617f78d2b58a6b1b9c7ef464f5a01b47e42ec3736322445e\
             8e2240ca5e69e2c78b3239ecfab21649"
        );
    }

    #[test]
    fn percent_encode_keeps_unreserved_and_escapes_the_rest() {
        assert_eq!(percent_encode("2026-09-11T10:00:00"), "2026-09-11T10%3A00%3A00");
        assert_eq!(percent_encode("a b+c/~"), "a%20b%2Bc%2F~");
    }

    #[test]
    fn sorted_query_orders_by_key() {
        let query = sorted_query(&[
            ("symbol", "BTC-USDT".to_string()),
            ("amount", "1".to_string()),
            ("timestamp", "5".to_string()),
        ]);
        assert_eq!(query, "amount=1&symbol=BTC-USDT&timestamp=5");
    }
}
