//! A broker, as it is given: a URL, or the name of one known.
//!
//! `mqtt://` and `mqtts://` (TLS) are MQTT over TCP, on 1883 and 8883 by
//! default; `ws://` and `wss://`, over a WebSocket, on 80 and 443, asking
//! for `/mqtt` unless the URL has a path. A user and password go before
//! the host, percent-encoded. After a `?`, separated by `&`:
//!
//! - `token`: a token the radio signs as the password, `v1_<KEY>` as the
//!   user (LetsMesh's analyzer and the brokers like it);
//! - `iata=XXX`: this broker's region, instead of `--mqtt-iata`;
//! - `prefix=x`: the topics' first part, `meshcore` by default;
//! - `version=5` or `version=3.1.1`: only that one. Both are tried, MQTT 5
//!   first, by default.
//!
//! A known broker takes the same options after its name, as
//! `letsmesh-eu?iata=VGO`: they go after its own.

use lora_mqtt::Version;

/// Brokers known by name: LetsMesh's analyzer, in Europe and America.
const KNOWN: &[(&str, &str)] = &[
    ("letsmesh-eu", "wss://mqtt-eu-v1.letsmesh.net/mqtt?token"),
    ("letsmesh-us", "wss://mqtt-us-v1.letsmesh.net/mqtt?token"),
];

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BrokerSpec {
    /// As the log and the panel say it: no user, no password.
    pub name: String,
    pub host: String,
    pub port: u16,
    pub tls: bool,
    /// Over a WebSocket, the path asked for.
    pub websocket: Option<String>,
    pub user: Option<String>,
    pub password: Option<String>,
    pub token: bool,
    pub iata: Option<String>,
    pub prefix: String,
    /// Only this version; both, MQTT 5 first, when none.
    pub version: Option<Version>,
}

/// `%XX` turned back into its byte.
fn percent_decoded(s: &str) -> Result<String, String> {
    let bytes = s.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' {
            let byte = s
                .get(i + 1..i + 3)
                .and_then(|h| u8::from_str_radix(h, 16).ok())
                .ok_or_else(|| format!("a bad escape in {s:?}"))?;
            out.push(byte);
            i += 3;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8(out).map_err(|_| format!("{s:?} is not UTF-8"))
}

/// A region, or a prefix: one level of a topic.
fn topic_level(what: &str, s: &str) -> Result<String, String> {
    if s.is_empty() || s.len() > 32 || s.contains(['/', '+', '#']) {
        return Err(format!("{what} {s:?} cannot be a level of a topic"));
    }
    Ok(s.to_owned())
}

/// A region as the observers write it: upper case.
pub fn iata(s: &str) -> Result<String, String> {
    topic_level("the region", &s.to_uppercase())
}

impl BrokerSpec {
    pub fn parse(given: &str) -> Result<Self, String> {
        let (head, options) = given.split_once('?').unwrap_or((given, ""));
        let url = match KNOWN
            .iter()
            .find(|(name, _)| name.eq_ignore_ascii_case(head))
        {
            Some((_, url)) if options.is_empty() => (*url).to_owned(),
            Some((_, url)) => {
                let joint = if url.contains('?') { '&' } else { '?' };
                format!("{url}{joint}{options}")
            }
            None => given.to_owned(),
        };
        let url = url.as_str();
        let (scheme, rest) = url
            .split_once("://")
            .ok_or_else(|| format!("{given:?} is neither a broker's URL nor a known broker"))?;
        let (tls, websocket, default_port) = match scheme {
            "mqtt" => (false, false, 1883),
            "mqtts" => (true, false, 8883),
            "ws" => (false, true, 80),
            "wss" => (true, true, 443),
            _ => return Err(format!("{scheme}:// is not mqtt, mqtts, ws or wss")),
        };
        let (rest, query) = rest.split_once('?').unwrap_or((rest, ""));
        let (authority, path) = match rest.find('/') {
            Some(at) => (&rest[..at], Some(&rest[at..])),
            None => (rest, None),
        };
        let (userinfo, hostport) = match authority.rsplit_once('@') {
            Some((u, h)) => (Some(u), h),
            None => (None, authority),
        };
        let (user, password) = match userinfo {
            Some(u) => {
                let (user, password) = u.split_once(':').map_or((u, None), |(u, p)| (u, Some(p)));
                (
                    Some(percent_decoded(user)?),
                    password.map(percent_decoded).transpose()?,
                )
            }
            None => (None, None),
        };
        let (host, port) = if let Some(v6) = hostport.strip_prefix('[') {
            let (host, after) = v6
                .split_once(']')
                .ok_or_else(|| format!("{given:?}: an IPv6 address without its ]"))?;
            (host, after.strip_prefix(':'))
        } else {
            match hostport.rsplit_once(':') {
                Some((h, p)) => (h, Some(p)),
                None => (hostport, None),
            }
        };
        if host.is_empty() {
            return Err(format!("{given:?} has no host"));
        }
        let port = match port {
            Some(p) => p
                .parse()
                .map_err(|_| format!("{given:?}: {p:?} is not a port"))?,
            None => default_port,
        };
        let mut spec = Self {
            name: String::new(),
            host: host.to_owned(),
            port,
            tls,
            websocket: websocket.then(|| path.unwrap_or("/mqtt").to_owned()),
            user,
            password,
            token: false,
            iata: None,
            prefix: "meshcore".into(),
            version: None,
        };
        for option in query.split('&').filter(|o| !o.is_empty()) {
            let (key, value) = option.split_once('=').unwrap_or((option, ""));
            match key {
                "token" => spec.token = true,
                "iata" => spec.iata = Some(iata(value)?),
                "prefix" => spec.prefix = topic_level("the prefix", value)?,
                "version" => {
                    spec.version = Some(match value {
                        "5" => Version::V5,
                        "3.1.1" | "311" => Version::V311,
                        _ => return Err(format!("MQTT {value:?}: 5 or 3.1.1")),
                    });
                }
                _ => return Err(format!("{given:?}: no option {key:?}")),
            }
        }
        if spec.token && spec.user.is_some() {
            return Err(format!("{given:?}: a token comes with its own user"));
        }
        let host = if spec.host.contains(':') {
            format!("[{}]", spec.host)
        } else {
            spec.host.clone()
        };
        spec.name = format!("{scheme}://{host}:{}", spec.port);
        Ok(spec)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_known_broker_is_its_url() {
        let b = BrokerSpec::parse("letsmesh-eu").unwrap();
        assert_eq!(b.host, "mqtt-eu-v1.letsmesh.net");
        assert_eq!(b.port, 443);
        assert!(b.tls && b.token);
        assert_eq!(b.websocket.as_deref(), Some("/mqtt"));
        assert_eq!(b.name, "wss://mqtt-eu-v1.letsmesh.net:443");
    }

    #[test]
    fn a_known_broker_takes_options_after_its_own() {
        let b = BrokerSpec::parse("letsmesh-us?iata=vgo&version=3.1.1").unwrap();
        assert_eq!(b.host, "mqtt-us-v1.letsmesh.net");
        assert!(b.token);
        assert_eq!(b.iata.as_deref(), Some("VGO"));
        assert_eq!(b.version, Some(Version::V311));
        assert!(BrokerSpec::parse("letsmesh-eu?nope").is_err());
    }

    #[test]
    fn a_url_says_its_user_port_path_and_options() {
        let b = BrokerSpec::parse("mqtt://me:p%40ss@localhost:1884?iata=gal&prefix=mesh").unwrap();
        assert_eq!(b.user.as_deref(), Some("me"));
        assert_eq!(b.password.as_deref(), Some("p@ss"));
        assert_eq!((b.host.as_str(), b.port, b.tls), ("localhost", 1884, false));
        assert_eq!(b.websocket, None);
        assert_eq!(b.iata.as_deref(), Some("GAL"));
        assert_eq!(b.prefix, "mesh");
        assert_eq!(b.name, "mqtt://localhost:1884");

        let b = BrokerSpec::parse("wss://[::1]/ws?version=3.1.1").unwrap();
        assert_eq!((b.host.as_str(), b.port), ("::1", 443));
        assert_eq!(b.websocket.as_deref(), Some("/ws"));
        assert_eq!(b.version, Some(Version::V311));
        assert_eq!(b.name, "wss://[::1]:443");

        assert_eq!(BrokerSpec::parse("mqtts://h").unwrap().port, 8883);
    }

    #[test]
    fn what_cannot_be_a_broker_is_said() {
        for bad in [
            "localhost",
            "http://h",
            "mqtt://",
            "mqtt://h:x",
            "mqtt://h?nope",
            "mqtt://h?iata=a/b",
            "mqtt://u@h?token",
            "mqtt://h?version=4",
        ] {
            assert!(BrokerSpec::parse(bad).is_err(), "{bad}");
        }
    }
}
