//! The state of the workers in NATS key-value buckets, so that a worker
//! can run on NATS alone.
//!
//! - Internal log: a bucket `<kv.prefix>log-<name>` keeping one revision
//!   per key (a compacted topic), keys escaped as in [`kv_token`]. Records
//!   are read in the order of the bucket's stream; the offset of a record
//!   is its stream sequence; a null value is a delete marker.
//! - Group of workers: one entry per group in `<kv.prefix>groups`, the
//!   JSON of its [`GroupState`], changed by compare-and-set on its
//!   revision.

use std::sync::Arc;
use std::time::Duration;

use async_nats::jetstream::consumer::{DeliverPolicy, pull};
use async_nats::jetstream::kv;
use async_trait::async_trait;
use bytes::Bytes;
use franzoxide_backbone::{
    BackboneError, BackboneResult, GroupError, GroupResult, GroupState, GroupStorage, LogPosition,
    LogRecord, TopicLog,
};
use futures::StreamExt;

use crate::consumer::kv_token;
use crate::{NAME, Shared};

/// How long a read waits for a record it knows is there.
const READ_TIMEOUT: Duration = Duration::from_secs(10);

/// Reverses [`kv_token`].
pub(crate) fn kv_untoken(token: &str) -> Vec<u8> {
    if token == "=" {
        return Vec::new();
    }
    let bytes = token.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'='
            && i + 2 < bytes.len()
            && let Ok(b) = u8::from_str_radix(&token[i + 1..i + 3], 16)
        {
            out.push(b);
            i += 3;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    out
}

/// A key as a key-value key: never empty.
fn log_key(key: &[u8]) -> String {
    if key.is_empty() {
        return "=".to_owned();
    }
    let mut out = String::with_capacity(key.len());
    for &b in key {
        if b.is_ascii_alphanumeric() || b == b'-' || b == b'_' {
            out.push(b as char);
        } else {
            out.push_str(&format!("={b:02X}"));
        }
    }
    out
}

fn err(e: impl std::fmt::Display) -> BackboneError {
    BackboneError::Other(format!("{NAME} state: {e}"))
}

/// The bucket of an internal log.
pub(crate) fn log_bucket(shared: &Shared, name: &str) -> String {
    let safe: String = name
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '-' || c == '_' {
                c
            } else {
                '_'
            }
        })
        .collect();
    format!("{}log-{safe}", shared.settings.kv_prefix)
}

/// Creates the bucket of an internal log if needed.
pub(crate) async fn create_log(shared: &Shared, name: &str) -> BackboneResult<kv::Store> {
    let s = &shared.settings;
    let bucket = log_bucket(shared, name);
    shared
        .js
        .create_or_update_key_value(kv::Config {
            bucket: bucket.clone(),
            description: format!("franzoxide internal log {name}"),
            history: 1,
            num_replicas: s.replicas,
            storage: s.storage,
            ..Default::default()
        })
        .await
        .map_err(|e| BackboneError::topic(NAME, name, e))
}

/// An internal log in a key-value bucket.
pub struct NatsLog {
    shared: Arc<Shared>,
    name: String,
    store: kv::Store,
    bucket: String,
}

impl NatsLog {
    pub(crate) async fn open(shared: Arc<Shared>, name: &str) -> BackboneResult<Self> {
        let store = create_log(&shared, name).await?;
        let bucket = log_bucket(&shared, name);
        Ok(NatsLog {
            shared,
            name: name.to_owned(),
            store,
            bucket,
        })
    }
}

#[async_trait]
impl TopicLog for NatsLog {
    fn topic(&self) -> &str {
        &self.name
    }

    async fn send(&self, key: Vec<u8>, value: Option<Vec<u8>>) -> BackboneResult<()> {
        let k = log_key(&key);
        match value {
            Some(v) => self
                .store
                .put(k, Bytes::from(v))
                .await
                .map(|_| ())
                .map_err(err),
            None => self.store.delete(k).await.map_err(err),
        }
    }

    async fn read_to_end(&self, position: &mut LogPosition) -> BackboneResult<Vec<LogRecord>> {
        let from = position.get(&0).copied().unwrap_or(0).max(1) as u64;
        let mut stream = self
            .shared
            .js
            .get_stream(format!("KV_{}", self.bucket))
            .await
            .map_err(err)?;
        let last = stream.info().await.map_err(err)?.state.last_sequence;
        if last < from {
            return Ok(Vec::new());
        }
        let prefix = format!("$KV.{}.", self.bucket);
        let consumer = stream
            .create_consumer(pull::OrderedConfig {
                filter_subject: format!("{prefix}>"),
                deliver_policy: DeliverPolicy::ByStartSequence {
                    start_sequence: from,
                },
                ..Default::default()
            })
            .await
            .map_err(err)?;
        let mut messages = consumer.messages().await.map_err(err)?;
        let mut records = Vec::new();
        loop {
            let message = match tokio::time::timeout(READ_TIMEOUT, messages.next()).await {
                Ok(Some(Ok(m))) => m,
                Ok(Some(Err(e))) => return Err(err(e)),
                // Records up to `last` were compacted away meanwhile.
                Ok(None) | Err(_) => break,
            };
            let seq = message.info().map_err(err)?.stream_sequence;
            let deleted = message
                .headers
                .as_ref()
                .and_then(|h| h.get("KV-Operation"))
                .is_some_and(|op| op.as_str() != "PUT");
            let key = message
                .subject
                .as_str()
                .strip_prefix(&prefix)
                .map(kv_untoken)
                .unwrap_or_default();
            records.push(LogRecord {
                partition: 0,
                offset: seq as i64,
                key: Some(key),
                value: (!deleted).then(|| message.payload.to_vec()),
            });
            position.insert(0, seq as i64 + 1);
            if seq >= last {
                break;
            }
        }
        Ok(records)
    }
}

/// The state of one group, in an entry of the groups bucket.
pub struct NatsGroupStorage {
    store: kv::Store,
    key: String,
}

impl NatsGroupStorage {
    pub(crate) fn new(shared: &Shared, group_id: &str) -> Self {
        NatsGroupStorage {
            store: shared.groups.clone(),
            key: kv_token(group_id),
        }
    }
}

fn retriable(e: impl std::fmt::Display) -> GroupError {
    GroupError::Retriable(format!("{NAME} state: {e}"))
}

impl GroupStorage for NatsGroupStorage {
    async fn transact<T, F>(&self, f: &F) -> GroupResult<T>
    where
        T: Send,
        F: Fn(&mut GroupState) -> T + Send + Sync,
    {
        let entry = self
            .store
            .entry(self.key.clone())
            .await
            .map_err(retriable)?;
        let (before, revision) = match entry {
            Some(e) if e.operation == kv::Operation::Put => (
                serde_json::from_slice::<GroupState>(&e.value)
                    .map_err(|e| GroupError::Fatal(format!("corrupt group state: {e}")))?,
                Some(e.revision),
            ),
            _ => (GroupState::default(), None),
        };
        let mut after = before.clone();
        let out = f(&mut after);
        if after != before {
            let value = Bytes::from(
                serde_json::to_vec(&after).map_err(|e| GroupError::Fatal(e.to_string()))?,
            );
            match revision {
                // Fails if another member wrote first: the client retries.
                Some(r) => self
                    .store
                    .update(self.key.clone(), value, r)
                    .await
                    .map(|_| ())
                    .map_err(retriable)?,
                None => self
                    .store
                    .create(self.key.clone(), value)
                    .await
                    .map(|_| ())
                    .map_err(retriable)?,
            }
        }
        Ok(out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn keys_round_trip() {
        for k in [&b"connector-a"[..], b"commit-x.y", b"\x00\xff z", b""] {
            let token = log_key(k);
            assert!(!token.is_empty());
            assert_eq!(kv_untoken(&token), k.to_vec());
        }
    }
}
