//! The NATS JetStream backbone of Franzoxide: the records of the connectors
//! travel through JetStream, laid out like Kafka topics.
//!
//! - A topic is a stream (`<stream.prefix><topic>`, dots replaced by `_`),
//!   created on first write with `topic.partitions` partitions; its
//!   metadata keeps the topic name and the partition count.
//! - A partition is a subject of the stream, `<subject.prefix><topic>.<n>`;
//!   records with a key land on the partition of the key (murmur2, as the
//!   Java producer), records without one are spread round robin.
//! - An offset is the stream sequence of the record: increasing within a
//!   partition, with gaps where other partitions' records sit.
//! - A consumer group (`connect-<connector>` for sink tasks) shares the
//!   partitions of its topics among its live members, registered in the
//!   `<kv.prefix>members` bucket; committed offsets live in the
//!   `<kv.prefix>offsets` bucket. A member reads its partitions through
//!   ordered consumers, which keep no state on the server.
//!
//! Keys, timestamps, tombstones and binary headers go in `Franzoxide-*`
//! headers (see [`codec`]).
//!
//! NATS can also keep the state of the workers ([`StateStore`], see
//! [`state`](crate::state)): internal logs and the group of workers in
//! key-value buckets, so that a worker runs on NATS alone. There are no
//! transactions: sources run at least once.

pub mod codec;
mod consumer;
mod producer;
mod state;

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_nats::jetstream::{self, kv, stream};
use async_trait::async_trait;
use franzoxide_backbone::{
    Backbone, BackboneError, BackboneResult, ConsumerSpec, CoordinatedGroupClient, GroupClient,
    GroupSpec, LogSpec, ProducerSpec, StateStore, StreamConsumer, StreamProducer, TopicLog,
};
use franzoxide_config::ConfigMap;

pub use consumer::NatsConsumer;
pub use producer::NatsProducer;
pub use state::{NatsGroupStorage, NatsLog};

pub(crate) const NAME: &str = "nats";

/// Stream metadata keys.
pub(crate) const META_TOPIC: &str = "franzoxide.topic";
pub(crate) const META_PARTITIONS: &str = "franzoxide.partitions";

/// Settings of the NATS backbone (`[backbone.settings]`, or
/// `franzoxide.backbone.*` in a Kafka Connect file).
#[derive(Debug, Clone)]
pub struct NatsSettings {
    /// `url`: servers, comma-separated.
    pub urls: Vec<String>,
    /// `credentials.file`
    pub credentials_file: Option<String>,
    /// `token`
    pub token: Option<String>,
    /// `username` and `password`
    pub user: Option<(String, String)>,
    /// `connection.timeout.ms`
    pub connection_timeout: Duration,
    /// `subject.prefix`: prepended to the subjects of the topics.
    pub subject_prefix: String,
    /// `stream.prefix`: prepended to the stream names.
    pub stream_prefix: String,
    /// `topic.partitions`: partitions of the topics created on write.
    pub partitions: i32,
    /// `topic.auto.create`
    pub auto_create: bool,
    /// `stream.replicas`
    pub replicas: usize,
    /// `stream.storage`: `file` or `memory`.
    pub storage: stream::StorageType,
    /// `stream.max.age.ms`: 0 keeps records forever.
    pub max_age: Duration,
    /// `kv.prefix`: prefix of the `members` and `offsets` buckets.
    pub kv_prefix: String,
    /// `group.session.timeout.ms`: a consumer silent for longer leaves its
    /// group.
    pub session_timeout: Duration,
    /// `group.heartbeat.interval.ms`: how often a consumer announces itself
    /// and looks at the members and partitions of its group.
    pub heartbeat_interval: Duration,
    /// `workers.initial.rebalance.delay.ms`: lets workers starting together
    /// land in the first generation of their group.
    pub initial_rebalance_delay: Duration,
    /// `workers.poll.interval.ms`: how often a worker waiting for a
    /// rebalance of its group looks at it.
    pub workers_poll_interval: Duration,
}

fn err(e: impl std::fmt::Display) -> BackboneError {
    BackboneError::Other(format!("{NAME}: {e}"))
}

impl NatsSettings {
    pub fn from_config(m: &ConfigMap) -> BackboneResult<Self> {
        let number = |key: &str, default: i64| -> BackboneResult<i64> {
            m.get_i64(key, default).map_err(err)
        };
        let text = |key: &str| m.get_non_blank(key).map(str::to_owned);
        let mut urls = m.get_list("url");
        if urls.is_empty() {
            urls.push("nats://localhost:4222".into());
        }
        let user = match (text("username"), text("password")) {
            (Some(u), Some(p)) => Some((u, p)),
            (None, None) => None,
            _ => return Err(err("username and password go together")),
        };
        let storage = match m.get("stream.storage").unwrap_or("file") {
            "file" => stream::StorageType::File,
            "memory" => stream::StorageType::Memory,
            other => return Err(err(format!("stream.storage {other}: file or memory"))),
        };
        let ms = |key: &str, default: i64| -> BackboneResult<Duration> {
            Ok(Duration::from_millis(number(key, default)?.max(0) as u64))
        };
        Ok(NatsSettings {
            urls,
            credentials_file: text("credentials.file"),
            token: text("token"),
            user,
            connection_timeout: ms("connection.timeout.ms", 10_000)?.max(Duration::from_millis(1)),
            subject_prefix: m.get("subject.prefix").unwrap_or_default().to_owned(),
            stream_prefix: m.get("stream.prefix").unwrap_or_default().to_owned(),
            partitions: number("topic.partitions", 1)?.clamp(1, 10_000) as i32,
            auto_create: m.get("topic.auto.create").unwrap_or("true") != "false",
            replicas: number("stream.replicas", 1)?.max(1) as usize,
            storage,
            max_age: ms("stream.max.age.ms", 0)?,
            kv_prefix: m.get("kv.prefix").unwrap_or("franzoxide-").to_owned(),
            session_timeout: ms("group.session.timeout.ms", 10_000)?,
            heartbeat_interval: ms("group.heartbeat.interval.ms", 1_000)?
                .max(Duration::from_millis(10)),
            initial_rebalance_delay: ms("workers.initial.rebalance.delay.ms", 1_000)?,
            workers_poll_interval: ms("workers.poll.interval.ms", 100)?
                .max(Duration::from_millis(1)),
        })
    }

    async fn connect(&self) -> BackboneResult<async_nats::Client> {
        let mut options = async_nats::ConnectOptions::new()
            .name("franzoxide")
            .connection_timeout(self.connection_timeout);
        if let Some(path) = &self.credentials_file {
            options = options
                .credentials_file(path)
                .await
                .map_err(|e| err(format!("cannot read credentials.file: {e}")))?;
        }
        if let Some(token) = &self.token {
            options = options.token(token.clone());
        }
        if let Some((u, p)) = &self.user {
            options = options.user_and_password(u.clone(), p.clone());
        }
        let urls = self.urls.join(",");
        tokio::time::timeout(self.connection_timeout, options.connect(urls.clone()))
            .await
            .map_err(|_| err(format!("cannot connect to {urls}: timeout")))?
            .map_err(|e| err(format!("cannot connect to {urls}: {e}")))
    }

    /// The stream of a topic.
    pub fn stream_name(&self, topic: &str) -> String {
        format!("{}{}", self.stream_prefix, topic.replace('.', "_"))
    }

    /// The subject of a partition.
    pub fn subject(&self, topic: &str, partition: i32) -> String {
        format!("{}{topic}.{partition}", self.subject_prefix)
    }
}

/// A topic as found in JetStream.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct TopicInfo {
    pub stream: String,
    pub partitions: i32,
}

pub(crate) struct Shared {
    pub settings: NatsSettings,
    pub client: async_nats::Client,
    pub js: jetstream::Context,
    pub members: kv::Store,
    pub offsets: kv::Store,
    pub groups: kv::Store,
    topics: Mutex<HashMap<String, TopicInfo>>,
}

impl Shared {
    /// The topic, if its stream exists.
    pub async fn topic(&self, topic: &str) -> BackboneResult<Option<TopicInfo>> {
        if let Some(t) = self.topics.lock().unwrap().get(topic) {
            return Ok(Some(t.clone()));
        }
        let name = self.settings.stream_name(topic);
        match self.js.get_stream(&name).await {
            Ok(s) => {
                let info = topic_info(&name, &s.cached_info().config, Some(topic))?;
                self.topics
                    .lock()
                    .unwrap()
                    .insert(topic.to_owned(), info.clone());
                Ok(Some(info))
            }
            Err(e) if not_found(&e) => Ok(None),
            Err(e) => Err(BackboneError::topic(NAME, topic, e)),
        }
    }

    /// The topic, its stream created if needed.
    pub async fn ensure_topic(&self, topic: &str) -> BackboneResult<TopicInfo> {
        if let Some(t) = self.topic(topic).await? {
            return Ok(t);
        }
        if !self.settings.auto_create {
            return Err(BackboneError::topic(
                NAME,
                topic,
                "no such stream, and topic.auto.create is false",
            ));
        }
        let s = &self.settings;
        let name = s.stream_name(topic);
        let config = stream::Config {
            name: name.clone(),
            subjects: vec![format!("{}{topic}.*", s.subject_prefix)],
            num_replicas: s.replicas,
            storage: s.storage,
            max_age: s.max_age,
            metadata: HashMap::from([
                (META_TOPIC.to_owned(), topic.to_owned()),
                (META_PARTITIONS.to_owned(), s.partitions.to_string()),
            ]),
            ..Default::default()
        };
        if let Err(e) = self.js.create_stream(config).await {
            // Created meanwhile by another worker?
            tracing::debug!(%topic, "stream not created: {e}");
        }
        self.topic(topic)
            .await?
            .ok_or_else(|| BackboneError::topic(NAME, topic, "cannot create the stream"))
    }

    /// The topics of every Franzoxide stream.
    pub async fn all_topics(&self) -> BackboneResult<Vec<String>> {
        use futures::TryStreamExt;
        let infos: Vec<stream::Info> = self.js.streams().try_collect().await.map_err(err)?;
        let mut topics = Vec::new();
        for info in infos {
            if let Some(topic) = info.config.metadata.get(META_TOPIC) {
                topics.push(topic.clone());
            }
        }
        Ok(topics)
    }
}

pub(crate) fn not_found(e: &async_nats::jetstream::context::GetStreamError) -> bool {
    use async_nats::jetstream::context::GetStreamErrorKind;
    matches!(e.kind(), GetStreamErrorKind::JetStream(j)
        if j.error_code() == async_nats::jetstream::ErrorCode::STREAM_NOT_FOUND)
}

/// The layout of a stream: its partitions from the metadata (one for a
/// stream without it).
fn topic_info(
    name: &str,
    config: &stream::Config,
    topic: Option<&str>,
) -> BackboneResult<TopicInfo> {
    if let (Some(expected), Some(found)) = (topic, config.metadata.get(META_TOPIC))
        && expected != found
    {
        return Err(BackboneError::topic(
            NAME,
            expected,
            format!("stream {name} belongs to topic {found}"),
        ));
    }
    let partitions = config
        .metadata
        .get(META_PARTITIONS)
        .and_then(|p| p.parse().ok())
        .unwrap_or(1);
    Ok(TopicInfo {
        stream: name.to_owned(),
        partitions,
    })
}

/// Records carried by NATS JetStream.
#[derive(Clone)]
pub struct NatsBackbone {
    shared: Arc<Shared>,
}

impl NatsBackbone {
    /// Connects, and creates the key-value buckets of the consumer groups
    /// if needed.
    pub async fn connect(settings: NatsSettings) -> BackboneResult<Self> {
        let client = settings.connect().await?;
        let js = jetstream::new(client.clone());
        let bucket = |suffix: &str| kv::Config {
            bucket: format!("{}{suffix}", settings.kv_prefix),
            history: 1,
            num_replicas: settings.replicas,
            storage: settings.storage,
            ..Default::default()
        };
        let members = js
            .create_or_update_key_value(bucket("members"))
            .await
            .map_err(err)?;
        let offsets = js
            .create_or_update_key_value(bucket("offsets"))
            .await
            .map_err(err)?;
        let groups = js
            .create_or_update_key_value(bucket("groups"))
            .await
            .map_err(err)?;
        Ok(NatsBackbone {
            shared: Arc::new(Shared {
                settings,
                client,
                js,
                members,
                offsets,
                groups,
                topics: Mutex::new(HashMap::new()),
            }),
        })
    }

    pub async fn from_config(settings: &ConfigMap) -> BackboneResult<Self> {
        Self::connect(NatsSettings::from_config(settings)?).await
    }

    pub fn settings(&self) -> &NatsSettings {
        &self.shared.settings
    }

    /// The JetStream context, for tests and tools.
    pub fn jetstream(&self) -> &jetstream::Context {
        &self.shared.js
    }
}

#[async_trait]
impl Backbone for NatsBackbone {
    fn name(&self) -> &'static str {
        NAME
    }

    async fn cluster_id(&self) -> BackboneResult<String> {
        let info = self.shared.client.server_info();
        Ok(info
            .cluster
            .filter(|c| !c.is_empty())
            .unwrap_or(info.server_name))
    }

    fn supports_transactions(&self) -> bool {
        false
    }

    async fn consumer(&self, spec: &ConsumerSpec) -> BackboneResult<Box<dyn StreamConsumer>> {
        Ok(Box::new(NatsConsumer::new(self.shared.clone(), spec)?))
    }

    async fn producer(&self, spec: &ProducerSpec) -> BackboneResult<Arc<dyn StreamProducer>> {
        Ok(Arc::new(NatsProducer::new(self.shared.clone(), spec)))
    }
}

#[async_trait]
impl StateStore for NatsBackbone {
    fn name(&self) -> &'static str {
        NAME
    }

    async fn create_log(&self, spec: &LogSpec) -> BackboneResult<()> {
        state::create_log(&self.shared, &spec.topic)
            .await
            .map(|_| ())
    }

    async fn open_log(&self, spec: &LogSpec) -> BackboneResult<Arc<dyn TopicLog>> {
        Ok(Arc::new(
            NatsLog::open(self.shared.clone(), &spec.topic).await?,
        ))
    }

    fn group_member(&self, spec: &GroupSpec) -> BackboneResult<Box<dyn GroupClient>> {
        let s = &self.shared.settings;
        Ok(Box::new(CoordinatedGroupClient::new(
            NatsGroupStorage::new(&self.shared, &spec.group_id),
            &spec.group_id,
            spec.session_timeout,
            spec.rebalance_timeout,
            s.initial_rebalance_delay,
            s.workers_poll_interval,
        )))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn settings() {
        let mut m = ConfigMap::new();
        m.insert("url", "nats://a:4222, nats://b:4222");
        m.insert("topic.partitions", "3");
        m.insert("subject.prefix", "fx.");
        let s = NatsSettings::from_config(&m).unwrap();
        assert_eq!(s.urls, ["nats://a:4222", "nats://b:4222"]);
        assert_eq!(s.partitions, 3);
        assert_eq!(s.stream_name("orders.eu"), "orders_eu");
        assert_eq!(s.subject("orders.eu", 2), "fx.orders.eu.2");
        m.insert("username", "u");
        assert!(NatsSettings::from_config(&m).is_err());
    }
}
