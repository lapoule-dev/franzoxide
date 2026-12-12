//! Records as Pulsar messages, and message ids as offsets.
//!
//! | Record | Pulsar message |
//! |---|---|
//! | key | partition key (Base64 with `partition_key_b64_encoded` when not UTF-8) |
//! | value | payload; a null value is the property `franzoxide.tombstone=true` |
//! | timestamp | event time, else the publish time |
//! | headers | properties; `franzoxide.b64-headers` and `franzoxide.null-headers` list the binary and null ones |

use std::collections::{BTreeSet, HashMap};

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use franzoxide_backbone::RawHeaders;
use pulsar::message::proto::{MessageIdData, MessageMetadata};
use pulsar::producer;

pub const TOMBSTONE: &str = "franzoxide.tombstone";
pub const B64_HEADERS: &str = "franzoxide.b64-headers";
pub const NULL_HEADERS: &str = "franzoxide.null-headers";

const ENTRY_BITS: u32 = 20;
const BATCH_BITS: u32 = 12;

/// The offset of a message id: `ledger << 32 | entry << 12 | batch index`.
/// Offsets increase with the message ids of a partition, as long as ledger
/// ids stay below 2^31, entries per ledger below 2^20 (Pulsar rolls ledgers
/// over at 50 000 entries by default) and batches below 4096 messages.
pub fn offset(id: &MessageIdData) -> i64 {
    let batch = id.batch_index.filter(|b| *b >= 0).unwrap_or(0) as u64;
    ((id.ledger_id << (ENTRY_BITS + BATCH_BITS))
        | ((id.entry_id & ((1 << ENTRY_BITS) - 1)) << BATCH_BITS)
        | (batch & ((1 << BATCH_BITS) - 1))) as i64
}

/// Whether a message id fits in an offset.
pub fn fits(id: &MessageIdData) -> bool {
    id.ledger_id < (1 << 31)
        && id.entry_id < (1 << ENTRY_BITS)
        && id.batch_index.unwrap_or(0) < (1 << BATCH_BITS)
}

/// The message id of an offset.
pub fn message_id(offset: i64) -> MessageIdData {
    let o = offset.max(0) as u64;
    let batch = (o & ((1 << BATCH_BITS) - 1)) as i32;
    MessageIdData {
        ledger_id: o >> (ENTRY_BITS + BATCH_BITS),
        entry_id: (o >> BATCH_BITS) & ((1 << ENTRY_BITS) - 1),
        batch_index: (batch > 0).then_some(batch),
        ..Default::default()
    }
}

/// The message of a record.
pub fn encode(
    key: Option<&[u8]>,
    value: Option<&[u8]>,
    timestamp: Option<i64>,
    headers: &RawHeaders,
) -> producer::Message {
    let mut properties = HashMap::new();
    let mut b64 = Vec::new();
    let mut nulls = Vec::new();
    for (name, value) in headers {
        match value {
            None => nulls.push(name.clone()),
            Some(v) => match std::str::from_utf8(v) {
                Ok(s) => {
                    properties.insert(name.clone(), s.to_owned());
                }
                Err(_) => {
                    properties.insert(name.clone(), STANDARD.encode(v));
                    b64.push(name.clone());
                }
            },
        }
    }
    if !b64.is_empty() {
        properties.insert(B64_HEADERS.into(), serde_json::to_string(&b64).unwrap());
    }
    if !nulls.is_empty() {
        properties.insert(NULL_HEADERS.into(), serde_json::to_string(&nulls).unwrap());
    }
    if value.is_none() {
        properties.insert(TOMBSTONE.into(), "true".into());
    }
    let (partition_key, partition_key_b64_encoded) = match key.map(std::str::from_utf8) {
        None => (None, None),
        Some(Ok(k)) => (Some(k.to_owned()), None),
        Some(Err(_)) => (Some(STANDARD.encode(key.unwrap())), Some(true)),
    };
    producer::Message {
        payload: value.map(<[u8]>::to_vec).unwrap_or_default(),
        properties,
        partition_key,
        partition_key_b64_encoded,
        event_time: timestamp.filter(|t| *t > 0).map(|t| t as u64),
        ..Default::default()
    }
}

/// A record read from Pulsar.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Decoded {
    pub key: Option<Vec<u8>>,
    pub value: Option<Vec<u8>>,
    /// The event time, if set.
    pub timestamp: Option<i64>,
    /// The publish time.
    pub published: i64,
    pub headers: RawHeaders,
}

fn names(properties: &HashMap<&str, &str>, key: &str) -> BTreeSet<String> {
    properties
        .get(key)
        .and_then(|v| serde_json::from_str::<Vec<String>>(v).ok())
        .unwrap_or_default()
        .into_iter()
        .collect()
}

/// The record of a message; messages of other producers read as values
/// with their properties as headers.
pub fn decode(metadata: &MessageMetadata, payload: &[u8]) -> Decoded {
    let properties: HashMap<&str, &str> = metadata
        .properties
        .iter()
        .map(|kv| (kv.key.as_str(), kv.value.as_str()))
        .collect();
    let b64 = names(&properties, B64_HEADERS);
    let nulls = names(&properties, NULL_HEADERS);
    let mut headers: RawHeaders = metadata
        .properties
        .iter()
        .filter(|kv| ![TOMBSTONE, B64_HEADERS, NULL_HEADERS].contains(&kv.key.as_str()))
        .map(|kv| {
            let value = if b64.contains(&kv.key) {
                STANDARD
                    .decode(&kv.value)
                    .unwrap_or_else(|_| kv.value.clone().into_bytes())
            } else {
                kv.value.clone().into_bytes()
            };
            (kv.key.clone(), Some(value))
        })
        .collect();
    headers.extend(nulls.into_iter().map(|n| (n, None)));
    let tombstone = properties.get(TOMBSTONE) == Some(&"true") || metadata.null_value();
    let key = metadata.partition_key.as_ref().map(|k| {
        if metadata.partition_key_b64_encoded() {
            STANDARD
                .decode(k)
                .unwrap_or_else(|_| k.clone().into_bytes())
        } else {
            k.clone().into_bytes()
        }
    });
    Decoded {
        key,
        value: (!tombstone).then(|| payload.to_vec()),
        timestamp: metadata.event_time.filter(|t| *t > 0).map(|t| t as i64),
        published: metadata.publish_time as i64,
        headers,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use pulsar::message::proto::KeyValue;

    fn metadata(m: &producer::Message) -> MessageMetadata {
        MessageMetadata {
            properties: m
                .properties
                .iter()
                .map(|(k, v)| KeyValue {
                    key: k.clone(),
                    value: v.clone(),
                })
                .collect(),
            partition_key: m.partition_key.clone(),
            partition_key_b64_encoded: m.partition_key_b64_encoded,
            event_time: m.event_time,
            publish_time: 7,
            ..Default::default()
        }
    }

    #[test]
    fn round_trip() {
        let headers: RawHeaders = vec![
            ("a".into(), Some(b"1".to_vec())),
            ("bin".into(), Some(vec![0xff, 0])),
            ("nul".into(), None),
        ];
        let m = encode(Some(b"k"), Some(b"v"), Some(42), &headers);
        let d = decode(&metadata(&m), &m.payload);
        assert_eq!(d.key.as_deref(), Some(&b"k"[..]));
        assert_eq!(d.value.as_deref(), Some(&b"v"[..]));
        assert_eq!(d.timestamp, Some(42));
        assert_eq!(d.published, 7);
        let mut got = d.headers.clone();
        got.sort();
        let mut want = headers.clone();
        want.sort();
        assert_eq!(got, want);
    }

    #[test]
    fn binary_key_and_tombstone() {
        let m = encode(Some(&[0xff, 1]), None, None, &Vec::new());
        assert_eq!(m.partition_key_b64_encoded, Some(true));
        let d = decode(&metadata(&m), &m.payload);
        assert_eq!(d.key, Some(vec![0xff, 1]));
        assert_eq!(d.value, None);
        assert_eq!(d.timestamp, None);
        assert!(d.headers.is_empty());
    }

    #[test]
    fn offsets_follow_message_ids() {
        let id = |ledger, entry, batch| MessageIdData {
            ledger_id: ledger,
            entry_id: entry,
            batch_index: batch,
            ..Default::default()
        };
        let ids = [
            id(5, 0, None),
            id(5, 1, Some(0)),
            id(5, 1, Some(3)),
            id(5, 49_999, None),
            id(6, 0, None),
        ];
        let offsets: Vec<i64> = ids.iter().map(offset).collect();
        assert!(offsets.windows(2).all(|w| w[0] < w[1]));
        for (i, o) in ids.iter().zip(&offsets) {
            assert!(fits(i));
            let back = message_id(*o);
            assert_eq!((back.ledger_id, back.entry_id), (i.ledger_id, i.entry_id));
            assert_eq!(back.batch_index, i.batch_index.filter(|b| *b > 0));
        }
        assert!(!fits(&id(1 << 31, 0, None)));
    }
}
