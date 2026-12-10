//! The token some brokers take as a password (LetsMesh's analyzer and
//! others): a JWT the observer's own key signs, so that only the node can
//! publish as itself. As meshcore-decoder's `createAuthToken` and the
//! observers' firmware make it: a header saying Ed25519, the claims, both
//! in unpadded base64url, and the signature over `header.claims` in hex,
//! not base64url. The user that goes with it is `v1_<KEY>`.

use serde_json::{Map, Value};

/// How long a token lasts: a day, as meshcore-packet-capture's do.
pub const LIFETIME_SECS: i64 = 24 * 3600;

/// Unpadded base64url (RFC 4648 §5).
fn base64url(bytes: &[u8]) -> String {
    const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
    let mut out = String::with_capacity(bytes.len().div_ceil(3) * 4);
    for chunk in bytes.chunks(3) {
        let n = chunk
            .iter()
            .enumerate()
            .fold(0u32, |n, (i, &b)| n | u32::from(b) << (16 - 8 * i));
        for i in 0..=chunk.len() {
            out.push(char::from(ALPHABET[(n >> (18 - 6 * i) & 63) as usize]));
        }
    }
    out
}

/// What the token says.
pub struct Claims<'a> {
    /// The observer's public key, upper-case hex.
    pub key: &'a str,
    /// The broker's host, bare, as LetsMesh wants it.
    pub audience: &'a str,
    pub issued: i64,
    /// The owner's public key, and their email, if they said them.
    pub owner: Option<&'a str>,
    pub email: Option<&'a str>,
    pub client: &'a str,
}

/// The part of the token to be signed: `header.claims`.
pub fn unsigned(claims: &Claims) -> String {
    let header = r#"{"alg":"Ed25519","typ":"JWT"}"#;
    let mut c = Map::new();
    c.insert("publicKey".into(), claims.key.into());
    c.insert("aud".into(), claims.audience.into());
    c.insert("iat".into(), claims.issued.into());
    c.insert("exp".into(), (claims.issued + LIFETIME_SECS).into());
    if let Some(owner) = claims.owner {
        c.insert("owner".into(), owner.to_uppercase().into());
    }
    if let Some(email) = claims.email {
        c.insert("email".into(), email.to_lowercase().into());
    }
    c.insert("client".into(), claims.client.into());
    let claims = Value::Object(c).to_string();
    format!(
        "{}.{}",
        base64url(header.as_bytes()),
        base64url(claims.as_bytes())
    )
}

/// The token whole: what was signed, and the signature in hex.
pub fn signed(unsigned: &str, signature: &[u8; 64]) -> String {
    format!("{unsigned}.{}", hex::encode(signature))
}

/// The user that goes with the token.
pub fn user(key: &str) -> String {
    format!("v1_{}", key.to_uppercase())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn base64url_is_rfc_4648_s_without_padding() {
        for (plain, coded) in [
            ("", ""),
            ("f", "Zg"),
            ("fo", "Zm8"),
            ("foo", "Zm9v"),
            ("foob", "Zm9vYg"),
            ("fooba", "Zm9vYmE"),
            ("foobar", "Zm9vYmFy"),
        ] {
            assert_eq!(base64url(plain.as_bytes()), coded);
        }
        assert_eq!(base64url(&[0xfb, 0xff]), "-_8");
    }

    #[test]
    fn the_token_is_header_claims_and_signature() {
        let unsigned = unsigned(&Claims {
            key: "AB",
            audience: "mqtt-eu-v1.letsmesh.net",
            issued: 1000,
            owner: Some("cd"),
            email: Some("Me@Example.org"),
            client: "coresplitter/3",
        });
        let (header, claims) = unsigned.split_once('.').unwrap();
        assert_eq!(header, "eyJhbGciOiJFZDI1NTE5IiwidHlwIjoiSldUIn0");
        let claims = claims.replace('-', "+").replace('_', "/");
        // Decoded the long way round, to check what it says.
        let alphabet = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
        let bits: Vec<u8> = claims
            .chars()
            .flat_map(|c| {
                let v = alphabet.find(c).unwrap();
                (0..6).rev().map(move |i| ((v >> i) & 1) as u8)
            })
            .collect();
        let bytes: Vec<u8> = bits
            .as_chunks::<8>()
            .0
            .iter()
            .map(|b| b.iter().fold(0, |n, &bit| n << 1 | bit))
            .collect();
        let json: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(json["publicKey"], "AB");
        assert_eq!(json["aud"], "mqtt-eu-v1.letsmesh.net");
        assert_eq!(json["exp"], 1000 + LIFETIME_SECS);
        assert_eq!(json["owner"], "CD");
        assert_eq!(json["email"], "me@example.org");
        let token = signed(&unsigned, &[0xab; 64]);
        assert!(token.ends_with(&format!(".{}", "ab".repeat(64))));
        assert_eq!(user("ab"), "v1_AB");
    }
}
