//! A record as a NATS message: the value is the payload; the key, the
//! timestamp, tombstones and headers that are not plain text go in
//! `Franzoxide-*` headers, so that NATS clients can read the messages too.
//!
//! | Header | |
//! |---|---|
//! | `Franzoxide-Key` | the key, when it is plain text |
//! | `Franzoxide-Key-B64` | the key, base64, otherwise |
//! | `Franzoxide-Timestamp` | the timestamp, milliseconds since the epoch |
//! | `Franzoxide-Tombstone` | `true` for a null value |
//! | `Franzoxide-B64-Headers` | the headers whose values are base64 |
//! | `Franzoxide-Null-Headers` | the headers with a null value |
//!
//! Other headers are the record's own.

use async_nats::HeaderMap;
use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use franzoxide_backbone::RawHeaders;

pub const KEY: &str = "Franzoxide-Key";
pub const KEY_B64: &str = "Franzoxide-Key-B64";
pub const TIMESTAMP: &str = "Franzoxide-Timestamp";
pub const TOMBSTONE: &str = "Franzoxide-Tombstone";
pub const B64_HEADERS: &str = "Franzoxide-B64-Headers";
pub const NULL_HEADERS: &str = "Franzoxide-Null-Headers";

const RESERVED: [&str; 6] = [
    KEY,
    KEY_B64,
    TIMESTAMP,
    TOMBSTONE,
    B64_HEADERS,
    NULL_HEADERS,
];

/// Text a header value can hold as is.
fn plain(bytes: &[u8]) -> Option<&str> {
    std::str::from_utf8(bytes)
        .ok()
        .filter(|s| !s.chars().any(|c| c.is_control()) && s.trim() == *s)
}

/// A header name NATS accepts.
fn valid_name(name: &str) -> bool {
    !name.is_empty()
        && name
            .bytes()
            .all(|b| b.is_ascii_graphic() && b != b':' && b != b',')
}

/// The headers of a record, its payload aside.
pub fn encode(
    key: Option<&[u8]>,
    value: Option<&[u8]>,
    timestamp: Option<i64>,
    headers: &RawHeaders,
) -> HeaderMap {
    let mut map = HeaderMap::new();
    if let Some(k) = key {
        match plain(k) {
            Some(text) => map.insert(KEY, text),
            None => map.insert(KEY_B64, STANDARD.encode(k)),
        }
    }
    if let Some(ts) = timestamp {
        map.insert(TIMESTAMP, ts.to_string());
    }
    if value.is_none() {
        map.insert(TOMBSTONE, "true");
    }
    let mut b64 = Vec::new();
    let mut null = Vec::new();
    for (name, value) in headers {
        if !valid_name(name) || RESERVED.iter().any(|r| r.eq_ignore_ascii_case(name)) {
            tracing::debug!(header = %name, "header not representable in NATS, dropped");
            continue;
        }
        match value {
            None => {
                if !null.contains(name) {
                    null.push(name.clone());
                }
            }
            Some(v) => match plain(v) {
                Some(text) if !b64.contains(name) => map.append(name.as_str(), text),
                _ => {
                    if !b64.contains(name) {
                        b64.push(name.clone());
                    }
                    map.append(name.as_str(), STANDARD.encode(v));
                }
            },
        }
    }
    if !b64.is_empty() {
        map.insert(B64_HEADERS, b64.join(","));
    }
    if !null.is_empty() {
        map.insert(NULL_HEADERS, null.join(","));
    }
    map
}

/// A record decoded from a message.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct Decoded {
    pub key: Option<Vec<u8>>,
    pub value: Option<Vec<u8>>,
    pub timestamp: Option<i64>,
    pub headers: RawHeaders,
}

/// The record of a message (headers and payload).
pub fn decode(headers: Option<&HeaderMap>, payload: &[u8]) -> Decoded {
    let Some(map) = headers else {
        return Decoded {
            value: Some(payload.to_vec()),
            ..Default::default()
        };
    };
    let get = |name: &str| map.get(name).map(|v| v.as_str().to_owned());
    let list = |name: &str| -> Vec<String> {
        get(name)
            .map(|v| v.split(',').map(str::to_owned).collect())
            .unwrap_or_default()
    };
    let key = match (get(KEY), get(KEY_B64)) {
        (Some(k), _) => Some(k.into_bytes()),
        (None, Some(b)) => STANDARD.decode(b.as_bytes()).ok(),
        (None, None) => None,
    };
    let tombstone = get(TOMBSTONE).as_deref() == Some("true");
    let b64 = list(B64_HEADERS);
    let mut headers: RawHeaders = Vec::new();
    let mut names: Vec<&str> = map
        .iter()
        .map(|(name, _)| name.as_ref())
        .filter(|n: &&str| !RESERVED.iter().any(|r| r.eq_ignore_ascii_case(n)))
        .collect();
    names.sort_unstable();
    for name in names {
        let binary = b64.iter().any(|b| b == name);
        for value in map.get_all(name) {
            let text = value.as_str();
            let bytes = if binary {
                STANDARD
                    .decode(text.as_bytes())
                    .unwrap_or_else(|_| text.as_bytes().to_vec())
            } else {
                text.as_bytes().to_vec()
            };
            headers.push((name.to_owned(), Some(bytes)));
        }
    }
    for name in list(NULL_HEADERS) {
        headers.push((name, None));
    }
    Decoded {
        key,
        value: (!tombstone).then(|| payload.to_vec()),
        timestamp: get(TIMESTAMP).and_then(|t| t.parse().ok()),
        headers,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn round_trip() {
        let headers: RawHeaders = vec![
            ("a".into(), Some(b"text".to_vec())),
            ("b".into(), Some(vec![0, 159, 146, 150])),
            ("c".into(), None),
        ];
        let map = encode(Some(b"k1"), Some(b"v"), Some(42), &headers);
        assert_eq!(map.get(KEY).unwrap().as_str(), "k1");
        assert_eq!(map.get("a").unwrap().as_str(), "text");
        let d = decode(Some(&map), b"v");
        assert_eq!(d.key.as_deref(), Some(&b"k1"[..]));
        assert_eq!(d.value.as_deref(), Some(&b"v"[..]));
        assert_eq!(d.timestamp, Some(42));
        assert_eq!(d.headers, headers);
    }

    #[test]
    fn binary_key_and_tombstone() {
        let map = encode(Some(&[0, 1, 2]), None, None, &Vec::new());
        assert!(map.get(KEY).is_none());
        let d = decode(Some(&map), b"");
        assert_eq!(d.key, Some(vec![0, 1, 2]));
        assert_eq!(d.value, None);
        assert_eq!(d.timestamp, None);
        // A message of another publisher: its payload, nothing else.
        let d = decode(None, b"raw");
        assert_eq!(d.value.as_deref(), Some(&b"raw"[..]));
        assert_eq!(d.key, None);
    }
}
