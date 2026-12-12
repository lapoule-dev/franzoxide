//! The consumer of sink tasks.
//!
//! A member of a consumer group subscribes to the members topic (shared
//! subscription named after the group, consumer name = member id): the
//! broker drops a member whose connection dies. Every heartbeat interval,
//! each member lists the consumers of that subscription through the admin
//! API and computes the same assignment from them and the sorted partitions
//! of the subscribed topics: partition `i` goes to member `i mod n`.
//!
//! A member reads each of its partitions through an exclusive subscription
//! named after the group: the broker lets one consumer at a time in, so a
//! partition changing hands waits until its former owner lets it go. The
//! subscription cursor is the committed offset: a commit acknowledges,
//! cumulatively, the last record read before the committed offset.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use franzoxide_backbone::{
    BackboneError, BackboneResult, ConsumerSpec, Polled, Rebalance, Record, StreamConsumer,
    Subscription,
};
use franzoxide_connect_data::{TimestampType, TopicPartition};
use futures::StreamExt;
use pulsar::consumer::{ConsumerOptions, InitialPosition};
use pulsar::message::proto::MessageIdData;
use pulsar::{Consumer, SubType, TokioExecutor};
use regex::Regex;
use tokio::sync::{mpsc, oneshot};
use tokio::time::Instant;

use crate::{NAME, Shared, codec};

/// Records buffered per partition.
const BUFFER: usize = 512;
const IDLE: Duration = Duration::from_millis(5);
/// Wait before subscribing again (a partition still held by its former
/// owner, a broker away).
const RETRY: Duration = Duration::from_millis(500);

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

enum Command {
    /// Acknowledges the records before an offset.
    Commit(i64, oneshot::Sender<BackboneResult<()>>),
    /// The next record read is the one at an offset.
    Seek(i64),
}

/// Reads one partition into a channel; dropping it closes the subscription.
struct Reader {
    rx: mpsc::Receiver<Record>,
    commands: mpsc::UnboundedSender<Command>,
}

impl Reader {
    fn spawn(shared: Arc<Shared>, tp: TopicPartition, target: Target) -> Self {
        let (tx, rx) = mpsc::channel(BUFFER);
        let (commands, commands_rx) = mpsc::unbounded_channel();
        tokio::spawn(read(shared, tp, target, tx, commands_rx));
        Reader { rx, commands }
    }
}

/// Where a reader reads.
#[derive(Clone)]
struct Target {
    topic: String,
    subscription: String,
    member: String,
    latest: bool,
}

type PulsarConsumerHandle = Consumer<Vec<u8>, TokioExecutor>;

async fn subscribe(shared: &Shared, target: &Target) -> Result<PulsarConsumerHandle, String> {
    shared
        .client
        .consumer()
        .with_topic(&target.topic)
        .with_subscription(&target.subscription)
        .with_subscription_type(SubType::Exclusive)
        .with_consumer_name(&target.member)
        .with_options(
            ConsumerOptions::default()
                .durable(true)
                .with_initial_position(if target.latest {
                    InitialPosition::Latest
                } else {
                    InitialPosition::Earliest
                }),
        )
        .build::<Vec<u8>>()
        .await
        .map_err(|e| e.to_string())
}

/// Acknowledges, cumulatively, the last record read before `next`.
async fn commit(
    consumer: &mut PulsarConsumerHandle,
    topic: &str,
    read: &mut BTreeMap<i64, MessageIdData>,
    next: i64,
) -> BackboneResult<()> {
    let Some((&offset, id)) = read.range(..next).next_back() else {
        return Ok(());
    };
    consumer
        .cumulative_ack_with_id(topic, id.clone())
        .await
        .map_err(err)?;
    read.retain(|o, _| *o > offset);
    Ok(())
}

async fn read(
    shared: Arc<Shared>,
    tp: TopicPartition,
    target: Target,
    tx: mpsc::Sender<Record>,
    mut commands: mpsc::UnboundedReceiver<Command>,
) {
    let mut seek: Option<i64> = None;
    'subscribe: loop {
        // The cursor moves while nobody is subscribed (the admin API would
        // otherwise disconnect the consumer).
        if let Some(offset) = seek {
            match shared
                .reset_cursor(&target.topic, &target.subscription, offset)
                .await
            {
                Ok(()) => seek = None,
                Err(e) => {
                    tracing::debug!(topic = %tp.topic, partition = tp.partition, "cannot seek yet: {e}")
                }
            }
        }
        let mut consumer = loop {
            match subscribe(&shared, &target).await {
                Ok(c) => break c,
                Err(e) => {
                    tracing::debug!(topic = %tp.topic, partition = tp.partition, "cannot subscribe yet: {e}");
                    let wait = tokio::time::sleep(RETRY);
                    tokio::pin!(wait);
                    loop {
                        tokio::select! {
                            _ = &mut wait => break,
                            command = commands.recv() => match command {
                                // Dropped: stop.
                                None => return,
                                Some(Command::Seek(offset)) => {
                                    seek = Some(offset);
                                    continue 'subscribe;
                                }
                                // Nothing read yet: nothing to acknowledge.
                                Some(Command::Commit(_, done)) => {
                                    let _ = done.send(Ok(()));
                                }
                            },
                        }
                    }
                }
            }
        };
        if seek.is_some() {
            // The subscription did not exist yet: now it does.
            let _ = consumer.close().await;
            tokio::time::sleep(RETRY / 5).await;
            continue 'subscribe;
        }
        // Message ids of the records read and not yet acknowledged.
        let mut read: BTreeMap<i64, MessageIdData> = BTreeMap::new();
        loop {
            // A free slot first, so that commands go on while the task
            // buffer is full.
            let permit = tokio::select! {
                command = commands.recv() => match command {
                    None => {
                        // Dropped: let the partition go for its next owner.
                        let _ = consumer.close().await;
                        break 'subscribe;
                    }
                    Some(Command::Commit(next, done)) => {
                        let _ = done.send(commit(&mut consumer, &target.topic, &mut read, next).await);
                        continue;
                    }
                    Some(Command::Seek(offset)) => {
                        seek = Some(offset);
                        let _ = consumer.close().await;
                        continue 'subscribe;
                    }
                },
                permit = tx.reserve() => match permit {
                    Ok(p) => p,
                    Err(_) => {
                        let _ = consumer.close().await;
                        break 'subscribe;
                    }
                },
            };
            let message = tokio::select! {
                command = commands.recv() => match command {
                    None => {
                        // Dropped: let the partition go for its next owner.
                        let _ = consumer.close().await;
                        break 'subscribe;
                    }
                    Some(Command::Commit(next, done)) => {
                        let _ = done.send(commit(&mut consumer, &target.topic, &mut read, next).await);
                        continue;
                    }
                    Some(Command::Seek(offset)) => {
                        seek = Some(offset);
                        let _ = consumer.close().await;
                        continue 'subscribe;
                    }
                },
                message = consumer.next() => message,
            };
            let message = match message {
                Some(Ok(m)) => m,
                Some(Err(e)) => {
                    tracing::warn!(topic = %tp.topic, partition = tp.partition, "read error: {e}");
                    continue;
                }
                None => {
                    tracing::warn!(topic = %tp.topic, partition = tp.partition, "subscription closed");
                    tokio::time::sleep(RETRY).await;
                    continue 'subscribe;
                }
            };
            let id = message.message_id().clone();
            if !codec::fits(&id) {
                tracing::error!(topic = %tp.topic, partition = tp.partition, ?id, "message id beyond the offset range: skipped");
                continue;
            }
            let offset = codec::offset(&id);
            let d = codec::decode(message.metadata(), &message.payload.data);
            let (timestamp, timestamp_type) = match d.timestamp {
                Some(t) => (Some(t), TimestampType::CreateTime),
                None => (Some(d.published), TimestampType::LogAppendTime),
            };
            read.insert(offset, id);
            permit.send(Record {
                topic: tp.topic.clone(),
                partition: tp.partition,
                offset,
                timestamp,
                timestamp_type,
                key: d.key,
                value: d.value,
                headers: d.headers,
            });
        }
    }
    tracing::debug!(topic = %tp.topic, partition = tp.partition, "partition released");
}

enum Matcher {
    Topics(Vec<String>),
    Pattern(Regex),
}

/// A member of a consumer group on Pulsar.
pub struct PulsarConsumer {
    shared: Arc<Shared>,
    group: String,
    member: String,
    matcher: Matcher,
    latest: bool,
    /// The membership subscription, held while the member lives.
    membership: Option<PulsarConsumerHandle>,
    readers: BTreeMap<TopicPartition, Reader>,
    paused: BTreeSet<TopicPartition>,
    next_refresh: Instant,
    /// Where the next drain starts.
    rotation: usize,
}

impl PulsarConsumer {
    pub(crate) async fn new(shared: Arc<Shared>, spec: &ConsumerSpec) -> BackboneResult<Self> {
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
        let member = format!("{}-{}", spec.client_id, uuid::Uuid::new_v4().simple());
        let members_topic = shared.members_topic().await?;
        let membership = shared
            .client
            .consumer()
            .with_topic(members_topic)
            .with_subscription(&spec.group)
            .with_subscription_type(SubType::Shared)
            .with_consumer_name(&member)
            .build::<Vec<u8>>()
            .await
            .map_err(err)?;
        Ok(PulsarConsumer {
            shared,
            group: spec.group.clone(),
            member,
            matcher,
            latest: spec.settings.get("auto.offset.reset") == Some("latest"),
            membership: Some(membership),
            readers: BTreeMap::new(),
            paused: BTreeSet::new(),
            next_refresh: Instant::now(),
            rotation: 0,
        })
    }

    /// The partitions of the subscribed topics that exist, sorted, with
    /// their Pulsar topics.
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
                    out.push((TopicPartition::new(topic.clone(), p), info.partition(p)));
                }
            }
        }
        out.sort();
        out.dedup();
        Ok(out)
    }

    /// Rebalances if the assignment changed.
    async fn refresh(&mut self) -> BackboneResult<Vec<Rebalance>> {
        self.next_refresh = Instant::now() + self.shared.settings.heartbeat_interval;
        let mut members = self.shared.members(&self.group).await?;
        members.insert(self.member.clone());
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
                let topic = partitions
                    .iter()
                    .find(|(p, _)| p == tp)
                    .map(|(_, t)| t.clone())
                    .unwrap_or_default();
                let target = Target {
                    topic,
                    subscription: self.group.clone(),
                    member: self.member.clone(),
                    latest: self.latest,
                };
                self.readers.insert(
                    tp.clone(),
                    Reader::spawn(self.shared.clone(), tp.clone(), target),
                );
            }
            events.push(Rebalance::Assigned(added));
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
impl StreamConsumer for PulsarConsumer {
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
        let Some(reader) = self.readers.get_mut(partition) else {
            return Err(err(format!("{partition} is not assigned")));
        };
        // Records buffered before the seek are dropped.
        while reader.rx.try_recv().is_ok() {}
        reader
            .commands
            .send(Command::Seek(offset))
            .map_err(|_| err(format!("the reader of {partition} stopped")))
    }

    async fn commit(
        &mut self,
        offsets: &BTreeMap<TopicPartition, i64>,
        sync: bool,
    ) -> BackboneResult<()> {
        let mut pending = Vec::new();
        for (tp, next) in offsets {
            let Some(reader) = self.readers.get(tp) else {
                continue;
            };
            let (done, wait) = oneshot::channel();
            if reader.commands.send(Command::Commit(*next, done)).is_ok() {
                pending.push((tp, wait));
            }
        }
        if sync {
            for (tp, wait) in pending {
                if let Ok(Err(e)) = wait.await {
                    return Err(err(format!("cannot commit {tp}: {e}")));
                }
            }
        }
        Ok(())
    }

    async fn close(&mut self) {
        self.readers.clear();
        if let Some(mut membership) = self.membership.take()
            && let Err(e) = membership.close().await
        {
            tracing::debug!(group = %self.group, "cannot leave the consumer group: {e}");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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
}
