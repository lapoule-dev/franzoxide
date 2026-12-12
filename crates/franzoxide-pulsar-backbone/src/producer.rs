//! The producer of source tasks: sends to the topic of the partition and
//! waits for the receipts; the offset packs the message id.

use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use franzoxide_backbone::log::partition_for;
use franzoxide_backbone::{
    BackboneError, BackboneResult, Delivered, OutgoingRecord, ProducerSpec, StreamProducer,
};
use pulsar::producer::SendFuture;
use pulsar::{Producer, TokioExecutor};

use crate::{NAME, Shared, codec};

type Sender = Arc<tokio::sync::Mutex<Producer<TokioExecutor>>>;

/// Sends records to Pulsar, one producer per partition, without batching.
/// No transactions: sources run at least once on Pulsar.
pub struct PulsarProducer {
    shared: Arc<Shared>,
    producers: Mutex<HashMap<String, Sender>>,
    next: AtomicUsize,
}

impl PulsarProducer {
    pub(crate) fn new(shared: Arc<Shared>, spec: &ProducerSpec) -> Self {
        if spec.transactional_id.is_some() {
            tracing::warn!(
                client = %spec.client_id,
                "the Pulsar backbone has no transactions: records are sent at least once"
            );
        }
        PulsarProducer {
            shared,
            producers: Mutex::new(HashMap::new()),
            next: AtomicUsize::new(0),
        }
    }

    async fn producer(&self, topic: &str) -> BackboneResult<Sender> {
        if let Some(p) = self.producers.lock().unwrap().get(topic) {
            return Ok(p.clone());
        }
        let producer = self
            .shared
            .client
            .producer()
            .with_topic(topic)
            .build()
            .await
            .map_err(|e| BackboneError::topic(NAME, topic, e))?;
        let producer = Arc::new(tokio::sync::Mutex::new(producer));
        Ok(self
            .producers
            .lock()
            .unwrap()
            .entry(topic.to_owned())
            .or_insert(producer)
            .clone())
    }
}

fn no_transactions() -> BackboneError {
    BackboneError::Other(
        "the Pulsar backbone has no transactions: exactly-once sources need a backbone with transactions"
            .into(),
    )
}

#[async_trait]
impl StreamProducer for PulsarProducer {
    async fn send(&self, records: &[OutgoingRecord]) -> BackboneResult<Vec<Delivered>> {
        let mut pending: Vec<(i32, SendFuture, &str)> = Vec::with_capacity(records.len());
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
            let message = codec::encode(
                r.key.as_deref(),
                r.value.as_deref(),
                r.timestamp,
                &r.headers,
            );
            let producer = self.producer(&topic.partition(partition)).await?;
            let receipt = producer
                .lock()
                .await
                .send_non_blocking(message)
                .await
                .map_err(|e| BackboneError::topic(NAME, &r.topic, e))?;
            pending.push((partition, receipt, &r.topic));
        }
        let mut delivered = Vec::with_capacity(pending.len());
        for (partition, receipt, topic) in pending {
            let receipt = receipt
                .await
                .map_err(|e| BackboneError::topic(NAME, topic, e))?;
            let offset = receipt.message_id.as_ref().map_or(-1, codec::offset);
            delivered.push(Delivered { partition, offset });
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
        // `send` waits for every receipt.
        Ok(())
    }
}
