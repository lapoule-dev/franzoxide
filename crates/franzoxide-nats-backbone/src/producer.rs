//! The producer of source tasks: publishes to the subject of the partition
//! and waits for the acks; the offset is the stream sequence.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use async_nats::jetstream::context::PublishAckFuture;
use async_trait::async_trait;
use bytes::Bytes;
use franzoxide_backbone::log::partition_for;
use franzoxide_backbone::{
    BackboneError, BackboneResult, Delivered, OutgoingRecord, ProducerSpec, StreamProducer,
};

use crate::{NAME, Shared, codec};

/// Publishes records to JetStream. No transactions: sources run at least
/// once on NATS.
pub struct NatsProducer {
    shared: Arc<Shared>,
    next: AtomicUsize,
}

impl NatsProducer {
    pub(crate) fn new(shared: Arc<Shared>, spec: &ProducerSpec) -> Self {
        if spec.transactional_id.is_some() {
            tracing::warn!(
                client = %spec.client_id,
                "the NATS backbone has no transactions: records are published at least once"
            );
        }
        NatsProducer {
            shared,
            next: AtomicUsize::new(0),
        }
    }
}

fn no_transactions() -> BackboneError {
    BackboneError::Other(
        "the NATS backbone has no transactions: exactly-once sources need a backbone with transactions"
            .into(),
    )
}

#[async_trait]
impl StreamProducer for NatsProducer {
    async fn send(&self, records: &[OutgoingRecord]) -> BackboneResult<Vec<Delivered>> {
        let mut pending: Vec<(i32, PublishAckFuture, &str)> = Vec::with_capacity(records.len());
        for r in records {
            let topic = self.shared.ensure_topic(&r.topic).await?;
            let partition = match (r.partition, &r.key) {
                (Some(p), _) if (0..topic.partitions).contains(&p) => p,
                (Some(p), _) => {
                    return Err(BackboneError::topic(
                        NAME,
                        &r.topic,
                        format!("no partition {p} ({} partitions)", topic.partitions),
                    ));
                }
                (None, Some(k)) => partition_for(k, topic.partitions),
                (None, None) => {
                    (self.next.fetch_add(1, Ordering::Relaxed) % topic.partitions as usize) as i32
                }
            };
            let headers = codec::encode(
                r.key.as_deref(),
                r.value.as_deref(),
                r.timestamp,
                &r.headers,
            );
            let payload = Bytes::from(r.value.clone().unwrap_or_default());
            let ack = self
                .shared
                .js
                .publish_with_headers(
                    self.shared.settings.subject(&r.topic, partition),
                    headers,
                    payload,
                )
                .await
                .map_err(|e| BackboneError::topic(NAME, &r.topic, e))?;
            pending.push((partition, ack, &r.topic));
        }
        let mut delivered = Vec::with_capacity(pending.len());
        for (partition, ack, topic) in pending {
            let ack = ack
                .await
                .map_err(|e| BackboneError::topic(NAME, topic, e))?;
            delivered.push(Delivered {
                partition,
                offset: ack.sequence as i64,
            });
        }
        Ok(delivered)
    }

    async fn begin_transaction(&self) -> BackboneResult<()> {
        Err(no_transactions())
    }

    async fn commit_transaction(&self) -> BackboneResult<()> {
        Err(no_transactions())
    }

    async fn abort_transaction(&self) -> BackboneResult<()> {
        Err(no_transactions())
    }

    async fn flush(&self, _timeout: Duration) -> BackboneResult<()> {
        // `send` waits for every ack.
        Ok(())
    }
}
