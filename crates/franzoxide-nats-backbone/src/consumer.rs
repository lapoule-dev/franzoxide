//! The consumer of sink tasks.
//!
//! The members of a consumer group announce themselves in the members
//! bucket (`<group>.<member>` → last heartbeat) every heartbeat interval,
//! and each computes the same assignment from the live members and the
//! partitions of the subscribed topics: partition `i` of the sorted list
//! goes to member `i mod n` of the sorted members. A member reads each of
//! its partitions through an ordered consumer that starts after the
//! committed offset (offsets bucket, `<group>.<topic>.<partition>` → next
//! offset). While members disagree on the membership (a member joining or
//! leaving, for up to a heartbeat interval), a partition may be read by
//! two members: delivery is at least once.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_nats::jetstream::consumer::{DeliverPolicy, pull};
use async_trait::async_trait;
use bytes::Bytes;
use franzoxide_backbone::{
    BackboneError, BackboneResult, ConsumerSpec, Polled, Rebalance, Record, StreamConsumer,
    Subscription,
};
use franzoxide_connect_data::{TimestampType, TopicPartition};
use futures::StreamExt;
use regex::Regex;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio::time::Instant;

use crate::{NAME, Shared, codec};

/// Records buffered per partition.
const BUFFER: usize = 512;
const IDLE: Duration = Duration::from_millis(5);

/// Escapes a name for a key-value key (`[-_a-zA-Z0-9]` kept, other bytes as
/// `=XX`), so that dots do not split it into tokens.
pub(crate) fn kv_token(name: &str) -> String {
    let mut out = String::with_capacity(name.len());
    for b in name.bytes() {
        if b.is_ascii_alphanumeric() || b == b'-' || b == b'_' {
            out.push(b as char);
        } else {
            out.push_str(&format!("={b:02X}"));
        }
    }
    out
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as i64)
}

fn err(e: impl std::fmt::Display) -> BackboneError {
    BackboneError::Other(format!("{NAME}: {e}"))
}

/// The partitions of `all` that member `me` of `members` owns.
pub(crate) fn assign(
    all: &[TopicPartition],
    members: &BTreeSet<String>,
    me: &str,
) -> BTreeSet<TopicPartition> {
    let Some(index) = members.iter().position(|m| m == me) else {
        return BTreeSet::new();
    };
    all.iter()
        .enumerate()
        .filter(|(i, _)| i % members.len() == index)
        .map(|(_, tp)| tp.clone())
        .collect()
}

/// The stream sequence and publication time (nanoseconds) of a JetStream
/// message, from its reply subject
/// (`$JS.ACK.[<domain>.<hash>.]<stream>.<consumer>.<delivered>.<sseq>.<cseq>.<ts>.<pending>`).
fn ack_info(reply: &str) -> Option<(u64, i64)> {
    let tokens: Vec<&str> = reply.split('.').collect();
    let base = match tokens.len() {
        9 => 2,
        n if n >= 11 => 4,
        _ => return None,
    };
    let seq = tokens.get(base + 3)?.parse().ok()?;
    let ts = tokens.get(base + 5)?.parse().ok()?;
    Some((seq, ts))
}

/// Reads one partition into a channel.
struct Reader {
    rx: mpsc::Receiver<Record>,
    task: JoinHandle<()>,
}

impl Drop for Reader {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl Reader {
    /// Starts reading at `next` (an offset), or per `policy` without one.
    fn spawn(shared: Arc<Shared>, tp: TopicPartition, stream: String, start: Start) -> Self {
        let (tx, rx) = mpsc::channel(BUFFER);
        let task = tokio::spawn(read(shared, tp, stream, start, tx));
        Reader { rx, task }
    }
}

#[derive(Debug, Clone, Copy)]
enum Start {
    At(i64),
    Earliest,
    Latest,
}

async fn read(
    shared: Arc<Shared>,
    tp: TopicPartition,
    stream_name: String,
    mut start: Start,
    tx: mpsc::Sender<Record>,
) {
    let subject = shared.settings.subject(&tp.topic, tp.partition);
    loop {
        let deliver_policy = match start {
            Start::At(next) if next > 1 => DeliverPolicy::ByStartSequence {
                start_sequence: next as u64,
            },
            Start::At(_) | Start::Earliest => DeliverPolicy::All,
            Start::Latest => DeliverPolicy::New,
        };
        let messages = async {
            let stream = shared.js.get_stream(&stream_name).await.map_err(err)?;
            let consumer = stream
                .create_consumer(pull::OrderedConfig {
                    filter_subject: subject.clone(),
                    deliver_policy,
                    ..Default::default()
                })
                .await
                .map_err(err)?;
            consumer.messages().await.map_err(err)
        };
        let mut messages = match messages.await {
            Ok(m) => m,
            Err(e) => {
                tracing::warn!(topic = %tp.topic, partition = tp.partition, "cannot read: {e}");
                tokio::time::sleep(Duration::from_secs(1)).await;
                continue;
            }
        };
        while let Some(message) = messages.next().await {
            let message = match message {
                Ok(m) => m,
                Err(e) => {
                    tracing::warn!(topic = %tp.topic, partition = tp.partition, "read error: {e}");
                    break;
                }
            };
            let Some((seq, published)) = message.reply.as_deref().and_then(ack_info) else {
                continue;
            };
            let d = codec::decode(message.headers.as_ref(), &message.payload);
            let (timestamp, timestamp_type) = match d.timestamp {
                Some(t) => (Some(t), TimestampType::CreateTime),
                None => (Some(published / 1_000_000), TimestampType::LogAppendTime),
            };
            let record = Record {
                topic: tp.topic.clone(),
                partition: tp.partition,
                offset: seq as i64,
                timestamp,
                timestamp_type,
                key: d.key,
                value: d.value,
                headers: d.headers,
            };
            if tx.send(record).await.is_err() {
                return;
            }
            start = Start::At(seq as i64 + 1);
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

enum Matcher {
    Topics(Vec<String>),
    Pattern(Regex),
}

/// A member of a consumer group on NATS.
pub struct NatsConsumer {
    shared: Arc<Shared>,
    group: String,
    member: String,
    matcher: Matcher,
    latest: bool,
    readers: BTreeMap<TopicPartition, Reader>,
    paused: BTreeSet<TopicPartition>,
    next_refresh: Instant,
    joined: bool,
    /// Where the next drain starts.
    rotation: usize,
}

impl NatsConsumer {
    pub(crate) fn new(shared: Arc<Shared>, spec: &ConsumerSpec) -> BackboneResult<Self> {
        let matcher = match &spec.subscription {
            Subscription::Topics(t) => Matcher::Topics(t.clone()),
            Subscription::Pattern(p) => Matcher::Pattern(
                Regex::new(&format!(
                    "^(?:{})$",
                    p.trim_start_matches('^').trim_end_matches('$')
                ))
                .map_err(err)?,
            ),
        };
        Ok(NatsConsumer {
            shared,
            group: spec.group.clone(),
            member: format!(
                "{}-{}",
                kv_token(&spec.client_id),
                uuid::Uuid::new_v4().simple()
            ),
            matcher,
            latest: spec.settings.get("auto.offset.reset") == Some("latest"),
            readers: BTreeMap::new(),
            paused: BTreeSet::new(),
            next_refresh: Instant::now(),
            joined: false,
            rotation: 0,
        })
    }

    fn member_key(&self, member: &str) -> String {
        format!("{}.{member}", kv_token(&self.group))
    }

    fn offset_key(&self, tp: &TopicPartition) -> String {
        format!(
            "{}.{}.{}",
            kv_token(&self.group),
            kv_token(&tp.topic),
            tp.partition
        )
    }

    /// Live members of the group, this one included.
    async fn members(&self) -> BackboneResult<BTreeSet<String>> {
        let s = &self.shared;
        s.members
            .put(
                self.member_key(&self.member),
                Bytes::from(now_ms().to_string()),
            )
            .await
            .map_err(err)?;
        let prefix = format!("{}.", kv_token(&self.group));
        let keys: Vec<String> = s
            .members
            .keys()
            .await
            .map_err(err)?
            .filter_map(|k| async move { k.ok() })
            .filter(|k| futures::future::ready(k.starts_with(&prefix)))
            .collect()
            .await;
        let now = now_ms();
        let timeout = s.settings.session_timeout.as_millis() as i64;
        let mut live = BTreeSet::from([self.member.clone()]);
        for key in keys {
            let member = key[prefix.len()..].to_owned();
            if member == self.member {
                continue;
            }
            let seen = s
                .members
                .get(key.clone())
                .await
                .map_err(err)?
                .and_then(|v: Bytes| std::str::from_utf8(&v).ok()?.parse::<i64>().ok());
            match seen {
                Some(t) if now - t <= timeout => {
                    live.insert(member);
                }
                _ => {
                    // Gone: forget it.
                    let _ = s.members.delete(&key).await;
                }
            }
        }
        Ok(live)
    }

    /// The partitions of the subscribed topics that exist, sorted.
    async fn partitions(&self) -> BackboneResult<Vec<(TopicPartition, String)>> {
        let topics = match &self.matcher {
            Matcher::Topics(t) => t.clone(),
            Matcher::Pattern(re) => self
                .shared
                .all_topics()
                .await?
                .into_iter()
                .filter(|t| re.is_match(t))
                .collect(),
        };
        let mut out = Vec::new();
        for topic in topics {
            if let Some(info) = self.shared.topic(&topic).await? {
                for p in 0..info.partitions {
                    out.push((TopicPartition::new(topic.clone(), p), info.stream.clone()));
                }
            }
        }
        out.sort();
        out.dedup();
        Ok(out)
    }

    async fn committed(&self, tp: &TopicPartition) -> BackboneResult<Option<i64>> {
        Ok(self
            .shared
            .offsets
            .get(self.offset_key(tp))
            .await
            .map_err(err)?
            .and_then(|v: Bytes| std::str::from_utf8(&v).ok()?.parse().ok()))
    }

    /// Announces this member and rebalances if the assignment changed.
    async fn refresh(&mut self) -> BackboneResult<Vec<Rebalance>> {
        self.next_refresh = Instant::now() + self.shared.settings.heartbeat_interval;
        let members = self.members().await?;
        let partitions = self.partitions().await?;
        let all: Vec<TopicPartition> = partitions.iter().map(|(tp, _)| tp.clone()).collect();
        let mine = assign(&all, &members, &self.member);
        let current: BTreeSet<TopicPartition> = self.readers.keys().cloned().collect();
        let revoked: Vec<_> = current.difference(&mine).cloned().collect();
        let added: Vec<_> = mine.difference(&current).cloned().collect();
        let mut events = Vec::new();
        if !revoked.is_empty() {
            for tp in &revoked {
                self.readers.remove(tp);
                self.paused.remove(tp);
            }
            events.push(Rebalance::Revoked(revoked));
        }
        if !added.is_empty() {
            for tp in &added {
                let stream = partitions
                    .iter()
                    .find(|(p, _)| p == tp)
                    .map(|(_, s)| s.clone())
                    .unwrap_or_default();
                let start = match self.committed(tp).await? {
                    Some(next) => Start::At(next),
                    None if self.latest => Start::Latest,
                    None => Start::Earliest,
                };
                self.readers.insert(
                    tp.clone(),
                    Reader::spawn(self.shared.clone(), tp.clone(), stream, start),
                );
            }
            events.push(Rebalance::Assigned(added));
        }
        if !self.joined {
            self.joined = true;
            tracing::debug!(group = %self.group, member = %self.member, members = members.len(), "joined consumer group");
        }
        Ok(events)
    }

    /// Takes buffered records, starting from a different partition each
    /// time so that a busy partition does not starve the others.
    fn drain(&mut self, max: usize) -> Vec<Record> {
        let mut out = Vec::new();
        let keys: Vec<TopicPartition> = self
            .readers
            .keys()
            .filter(|tp| !self.paused.contains(*tp))
            .cloned()
            .collect();
        if keys.is_empty() {
            return out;
        }
        self.rotation = (self.rotation + 1) % keys.len();
        for i in 0..keys.len() {
            let tp = &keys[(self.rotation + i) % keys.len()];
            let Some(reader) = self.readers.get_mut(tp) else {
                continue;
            };
            while out.len() < max {
                match reader.rx.try_recv() {
                    Ok(r) => out.push(r),
                    Err(_) => break,
                }
            }
        }
        out
    }
}

#[async_trait]
impl StreamConsumer for NatsConsumer {
    async fn poll(&mut self, max: usize, timeout: Duration) -> BackboneResult<Polled> {
        let deadline = Instant::now() + timeout;
        loop {
            let rebalances = if Instant::now() >= self.next_refresh {
                match self.refresh().await {
                    Ok(r) => r,
                    Err(e) => {
                        tracing::warn!(group = %self.group, "cannot refresh the consumer group: {e}");
                        Vec::new()
                    }
                }
            } else {
                Vec::new()
            };
            let records = self.drain(max);
            if !rebalances.is_empty() || !records.is_empty() || Instant::now() >= deadline {
                return Ok(Polled {
                    rebalances,
                    records,
                });
            }
            tokio::time::sleep(IDLE).await;
        }
    }

    fn pause(&mut self, partitions: &[TopicPartition]) -> BackboneResult<()> {
        self.paused.extend(partitions.iter().cloned());
        Ok(())
    }

    fn resume(&mut self, partitions: &[TopicPartition]) -> BackboneResult<()> {
        for tp in partitions {
            self.paused.remove(tp);
        }
        Ok(())
    }

    fn seek(&mut self, partition: &TopicPartition, offset: i64) -> BackboneResult<()> {
        let Some(old) = self.readers.remove(partition) else {
            return Err(err(format!("{partition} is not assigned")));
        };
        let stream = self.shared.settings.stream_name(&partition.topic);
        drop(old);
        self.readers.insert(
            partition.clone(),
            Reader::spawn(
                self.shared.clone(),
                partition.clone(),
                stream,
                Start::At(offset),
            ),
        );
        Ok(())
    }

    async fn commit(
        &mut self,
        offsets: &BTreeMap<TopicPartition, i64>,
        _sync: bool,
    ) -> BackboneResult<()> {
        for (tp, next) in offsets {
            self.shared
                .offsets
                .put(self.offset_key(tp), Bytes::from(next.to_string()))
                .await
                .map_err(err)?;
        }
        Ok(())
    }

    async fn close(&mut self) {
        self.readers.clear();
        let key = self.member_key(&self.member);
        if let Err(e) = self.shared.members.delete(&key).await {
            tracing::debug!(group = %self.group, "cannot leave the consumer group: {e}");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tokens() {
        assert_eq!(kv_token("connect-my sink.v2"), "connect-my=20sink=2Ev2");
    }

    #[test]
    fn assignment_spreads_partitions() {
        let all: Vec<_> = (0..5).map(|p| TopicPartition::new("t", p)).collect();
        let members = BTreeSet::from(["a".to_owned(), "b".to_owned()]);
        let a = assign(&all, &members, "a");
        let b = assign(&all, &members, "b");
        assert_eq!(a.len(), 3);
        assert_eq!(b.len(), 2);
        assert!(a.is_disjoint(&b));
        assert!(assign(&all, &members, "c").is_empty());
    }

    #[test]
    fn reply_subjects() {
        assert_eq!(
            ack_info("$JS.ACK.orders.c1.1.42.7.1700000000000000000.3"),
            Some((42, 1_700_000_000_000_000_000))
        );
        assert_eq!(
            ack_info("$JS.ACK.dom.hash.orders.c1.1.42.7.1700000000000000000.3.tok"),
            Some((42, 1_700_000_000_000_000_000))
        );
        assert_eq!(ack_info("_INBOX.x"), None);
    }
}
