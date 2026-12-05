//! Who may use the panel, decided in one place.
//!
//! Whoever has the token, or everyone when there is none: then it is up to
//! whoever runs it to leave it so, or to put a proxy with its own
//! authentication in front. Scripts give the token in a header; a browser
//! cannot put one on a page it opens or on an event stream, so the login
//! page leaves it in a cookie, and either is enough.

use std::sync::Arc;

use axum::extract::{Request, State};
use axum::http::{HeaderMap, StatusCode, header};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};

use super::api::ApiError;

/// The header scripts give the token in.
pub const TOKEN_HEADER: &str = "x-coresplitter-token";

/// The cookie the login page leaves the token in, hex encoded so that any
/// token fits in one.
pub const TOKEN_COOKIE: &str = "coresplitter_token";

/// What the panel asks for.
#[derive(Debug, Clone)]
pub struct Auth {
    token: Option<Arc<str>>,
}

impl Auth {
    pub fn new(token: Option<String>) -> Self {
        Self {
            // An empty token would be one anybody guesses.
            token: token.filter(|t| !t.is_empty()).map(Into::into),
        }
    }

    /// Whether there is a token to ask for.
    pub fn required(&self) -> bool {
        self.token.is_some()
    }

    /// Whether whoever gave this token, or none, may use the panel.
    pub fn allows(&self, given: Option<&[u8]>) -> bool {
        match (&self.token, given) {
            (None, _) => true,
            (Some(expected), Some(given)) => same(given, expected.as_bytes()),
            (Some(_), None) => false,
        }
    }

    /// Whether a request carries the token, in the header or the cookie.
    pub fn allows_request(&self, headers: &HeaderMap) -> bool {
        if !self.required() {
            return true;
        }
        if let Some(given) = headers.get(TOKEN_HEADER) {
            return self.allows(Some(given.as_bytes()));
        }
        cookie(headers, TOKEN_COOKIE)
            .and_then(from_hex)
            .is_some_and(|given| self.allows(Some(&given)))
    }

    /// The cookie that keeps a browser let in after it gave the token.
    pub fn login_cookie(&self) -> Option<String> {
        let token = self.token.as_ref()?;
        Some(format!(
            "{TOKEN_COOKIE}={}; Path=/; HttpOnly; SameSite=Strict",
            to_hex(token.as_bytes())
        ))
    }
}

/// The cookie that forgets it.
pub fn logout_cookie() -> String {
    format!("{TOKEN_COOKIE}=; Path=/; HttpOnly; SameSite=Strict; Max-Age=0")
}

/// Lets the request through, or answers 401.
pub async fn check(State(auth): State<Auth>, request: Request, next: Next) -> Response {
    if auth.allows_request(request.headers()) {
        next.run(request).await
    } else {
        (StatusCode::UNAUTHORIZED, ApiError::Unauthorized).into_response()
    }
}

/// The value of a cookie of the request, if it has it.
fn cookie<'a>(headers: &'a HeaderMap, name: &str) -> Option<&'a str> {
    headers
        .get_all(header::COOKIE)
        .iter()
        .filter_map(|value| value.to_str().ok())
        .flat_map(|value| value.split(';'))
        .find_map(|pair| {
            let (key, value) = pair.trim().split_once('=')?;
            (key == name).then_some(value)
        })
}

fn to_hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

fn from_hex(text: &str) -> Option<Vec<u8>> {
    if !text.len().is_multiple_of(2) {
        return None;
    }
    (0..text.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(text.get(i..i + 2)?, 16).ok())
        .collect()
}

/// Compares in a time that depends on the length alone, so that how long a
/// refusal takes says nothing about how much of a guess was right.
fn same(a: &[u8], b: &[u8]) -> bool {
    a.len() == b.len() && a.iter().zip(b).fold(0u8, |acc, (x, y)| acc | (x ^ y)) == 0
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::http::HeaderValue;

    fn headers(pairs: &[(&'static str, &str)]) -> HeaderMap {
        let mut map = HeaderMap::new();
        for (name, value) in pairs {
            map.append(*name, HeaderValue::from_str(value).unwrap());
        }
        map
    }

    #[test]
    fn without_a_token_everything_is_let_in() {
        let auth = Auth::new(None);
        assert!(auth.allows_request(&HeaderMap::new()));
        // Nor does an empty one count as one.
        assert!(Auth::new(Some(String::new())).allows_request(&HeaderMap::new()));
    }

    #[test]
    fn with_one_the_header_is_enough() {
        let auth = Auth::new(Some("s3cret".into()));
        assert!(!auth.allows_request(&HeaderMap::new()));
        assert!(!auth.allows_request(&headers(&[(TOKEN_HEADER, "s3creT")])));
        assert!(auth.allows_request(&headers(&[(TOKEN_HEADER, "s3cret")])));
    }

    #[test]
    fn and_so_is_the_cookie_the_login_leaves() {
        let auth = Auth::new(Some("s3 c;ret".into()));
        let set = auth.login_cookie().unwrap();
        let pair = set.split(';').next().unwrap();
        assert!(auth.allows_request(&headers(&[("cookie", &format!("theme=dark; {pair}"))])));
        assert!(!auth.allows_request(&headers(&[("cookie", "coresplitter_token=00")])));
        assert!(!auth.allows_request(&headers(&[("cookie", "coresplitter_token=zz")])));
    }

    #[test]
    fn a_wrong_header_is_not_saved_by_a_good_cookie() {
        let auth = Auth::new(Some("s3cret".into()));
        let pair = auth.login_cookie().unwrap();
        let pair = pair.split(';').next().unwrap().to_owned();
        assert!(!auth.allows_request(&headers(&[(TOKEN_HEADER, "wrong"), ("cookie", &pair),])));
    }
}
