//! Apache Pulsar as a Franzoxide backbone.
//!
//! A topic is a partitioned Pulsar topic (`persistent://<tenant>/<namespace>/<topic.prefix><topic>`)
//! created on first write with `topic.partitions` partitions; partition `n`
//! is the topic `<name>-partition-<n>`. Existing non-partitioned topics read
//! as topics of one partition. The offset of a message packs its message id
//! (see [`codec::offset`]).
//!
//! A consumer group is a set of exclusive subscriptions named after the
//! group, one per partition: the subscription cursor holds the committed
//! offset, and the broker lets one member at a time read a partition. The
//! members of a group are the consumers of a shared subscription on a
//! members topic, as the admin API lists them; each member computes the
//! same assignment from them (see [`consumer`](crate::consumer)).
//!
//! Pulsar keeps no worker state here (`franzoxide.state` is required) and
//! there are no transactions: sources run at least once.

pub mod codec;
mod consumer;
mod producer;

use std::collections::{BTreeSet, HashMap};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use franzoxide_backbone::{
    Backbone, BackboneError, BackboneResult, ConsumerSpec, ProducerSpec, StreamConsumer,
    StreamProducer,
};
use franzoxide_config::ConfigMap;
use pulsar::message::proto::command_get_topics_of_namespace::Mode;
use pulsar::{Pulsar, TokioExecutor};

pub use consumer::PulsarConsumer;
pub use producer::PulsarProducer;

pub(crate) const NAME: &str = "pulsar";

/// The local name of the members topic, after `topic.prefix`.
const MEMBERS_TOPIC: &str = "__franzoxide-members";

fn err(e: impl std::fmt::Display) -> BackboneError {
    BackboneError::Other(format!("{NAME}: {e}"))
}

#[derive(Debug, Clone)]
pub struct PulsarSettings {
    /// `url`: the binary protocol (`pulsar://` or `pulsar+ssl://`).
    pub url: String,
    /// `admin.url`: the admin REST API.
    pub admin_url: String,
    /// `token`: a JWT, for the broker and the admin API.
    pub token: Option<String>,
    /// `tenant`
    pub tenant: String,
    /// `namespace`
    pub namespace: String,
    /// `topic.prefix`: prepended to the topic names.
    pub topic_prefix: String,
    /// `topic.partitions`: partitions of the topics created on write.
    pub partitions: i32,
    /// `topic.auto.create`
    pub auto_create: bool,
    /// `group.heartbeat.interval.ms`: how often a consumer looks at the
    /// members and partitions of its group.
    pub heartbeat_interval: Duration,
    /// `connection.timeout.ms`
    pub connection_timeout: Duration,
}

impl PulsarSettings {
    pub fn from_config(m: &ConfigMap) -> BackboneResult<Self> {
        let number = |key: &str, default: i64| -> BackboneResult<i64> {
            m.get_i64(key, default).map_err(err)
        };
        let ms = |key: &str, default: i64| -> BackboneResult<Duration> {
            Ok(Duration::from_millis(number(key, default)?.max(0) as u64))
        };
        let text =
            |key: &str, default: &str| m.get_non_blank(key).unwrap_or(default).trim().to_owned();
        let settings = PulsarSettings {
            url: text("url", "pulsar://localhost:6650"),
            admin_url: text("admin.url", "http://localhost:8080")
                .trim_end_matches('/')
                .to_owned(),
            token: m.get_non_blank("token").map(str::to_owned),
            tenant: text("tenant", "public"),
            namespace: text("namespace", "default"),
            topic_prefix: m.get("topic.prefix").unwrap_or_default().to_owned(),
            partitions: number("topic.partitions", 1)?.clamp(1, 10_000) as i32,
            auto_create: m.get("topic.auto.create").unwrap_or("true") != "false",
            heartbeat_interval: ms("group.heartbeat.interval.ms", 1_000)?
                .max(Duration::from_millis(10)),
            connection_timeout: ms("connection.timeout.ms", 10_000)?.max(Duration::from_millis(1)),
        };
        for (key, value) in [
            ("tenant", &settings.tenant),
            ("namespace", &settings.namespace),
        ] {
            if value.contains('/') {
                return Err(err(format!("{key} {value}: no '/' allowed")));
            }
        }
        Ok(settings)
    }

    /// The local name of a topic in its namespace.
    pub fn local_name(&self, topic: &str) -> String {
        format!("{}{topic}", self.topic_prefix)
    }

    /// The full name of a topic.
    pub fn topic_name(&self, topic: &str) -> String {
        format!(
            "persistent://{}/{}/{}",
            self.tenant,
            self.namespace,
            self.local_name(topic)
        )
    }

    /// The Kafka-like topic of a Pulsar topic of the namespace, if it is
    /// one (prefix and partition suffix removed).
    pub fn topic_of(&self, full: &str) -> Option<String> {
        let base = format!("persistent://{}/{}/", self.tenant, self.namespace);
        let local = full.strip_prefix(&base)?;
        let local = match local.rsplit_once("-partition-") {
            Some((name, n)) if n.parse::<u32>().is_ok() => name,
            _ => local,
        };
        let topic = local.strip_prefix(&self.topic_prefix)?;
        (!topic.is_empty() && !topic.starts_with("__")).then(|| topic.to_owned())
    }

    fn admin_topic_url(&self, local: &str) -> String {
        format!(
            "{}/admin/v2/persistent/{}/{}/{}",
            self.admin_url,
            self.tenant,
            self.namespace,
            encode(local)
        )
    }
}

/// Percent-encodes a path segment.
fn encode(name: &str) -> String {
    let mut out = String::with_capacity(name.len());
    for b in name.bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'.' | b'_' | b'~') {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

/// A topic as found in Pulsar.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct TopicInfo {
    /// The full name of the topic.
    pub name: String,
    /// Partitions; a non-partitioned topic has one.
    pub partitions: i32,
    pub partitioned: bool,
}

impl TopicInfo {
    /// The Pulsar topic of a partition.
    pub fn partition(&self, partition: i32) -> String {
        if self.partitioned {
            format!("{}-partition-{partition}", self.name)
        } else {
            self.name.clone()
        }
    }
}

pub(crate) struct Shared {
    pub settings: PulsarSettings,
    pub client: Pulsar<TokioExecutor>,
    http: reqwest::Client,
    topics: Mutex<HashMap<String, TopicInfo>>,
}

impl Shared {
    fn admin(&self, method: reqwest::Method, url: &str) -> reqwest::RequestBuilder {
        let request = self
            .http
            .request(method, url)
            .timeout(self.settings.connection_timeout);
        match &self.settings.token {
            Some(token) => request.bearer_auth(token),
            None => request,
        }
    }

    /// Full names of the persistent topics of the namespace (partitions
    /// included).
    async fn namespace_topics(&self) -> BackboneResult<BTreeSet<String>> {
        let s = &self.settings;
        Ok(self
            .client
            .get_topics_of_namespace(format!("{}/{}", s.tenant, s.namespace), Mode::Persistent)
            .await
            .map_err(err)?
            .into_iter()
            .collect())
    }

    /// The topic, if it exists.
    pub async fn topic(&self, topic: &str) -> BackboneResult<Option<TopicInfo>> {
        if let Some(t) = self.topics.lock().unwrap().get(topic) {
            return Ok(Some(t.clone()));
        }
        let name = self.settings.topic_name(topic);
        let partitions = self
            .client
            .lookup_partitioned_topic_number(name.clone())
            .await
            .map_err(|e| BackboneError::topic(NAME, topic, e))?;
        let info = if partitions > 0 {
            TopicInfo {
                name,
                partitions: partitions as i32,
                partitioned: true,
            }
        } else if self.namespace_topics().await?.contains(&name) {
            TopicInfo {
                name,
                partitions: 1,
                partitioned: false,
            }
        } else {
            return Ok(None);
        };
        self.topics
            .lock()
            .unwrap()
            .insert(topic.to_owned(), info.clone());
        Ok(Some(info))
    }

    /// The topic, created (partitioned) if needed.
    pub async fn ensure_topic(&self, topic: &str) -> BackboneResult<TopicInfo> {
        if let Some(t) = self.topic(topic).await? {
            return Ok(t);
        }
        let s = &self.settings;
        if !s.auto_create {
            return Err(BackboneError::topic(
                NAME,
                topic,
                "no such topic, and topic.auto.create is false",
            ));
        }
        let url = format!("{}/partitions", s.admin_topic_url(&s.local_name(topic)));
        let response = self
            .admin(reqwest::Method::PUT, &url)
            .header("Content-Type", "application/json")
            .body(s.partitions.to_string())
            .send()
            .await
            .map_err(|e| BackboneError::topic(NAME, topic, e))?;
        let status = response.status();
        // 409: created meanwhile by another worker.
        if !status.is_success() && status != reqwest::StatusCode::CONFLICT {
            let body = response.text().await.unwrap_or_default();
            return Err(BackboneError::topic(
                NAME,
                topic,
                format!("cannot create the topic: {status} {body}"),
            ));
        }
        self.topic(topic)
            .await?
            .ok_or_else(|| BackboneError::topic(NAME, topic, "cannot create the topic"))
    }

    /// The topics of the namespace with the topic prefix.
    pub async fn all_topics(&self) -> BackboneResult<Vec<String>> {
        let topics: BTreeSet<String> = self
            .namespace_topics()
            .await?
            .iter()
            .filter_map(|t| self.settings.topic_of(t))
            .collect();
        Ok(topics.into_iter().collect())
    }

    /// The full name of the members topic, created if needed.
    pub async fn members_topic(&self) -> BackboneResult<String> {
        let s = &self.settings;
        let local = s.local_name(MEMBERS_TOPIC);
        let response = self
            .admin(reqwest::Method::PUT, &s.admin_topic_url(&local))
            .send()
            .await
            .map_err(err)?;
        let status = response.status();
        if !status.is_success() && status != reqwest::StatusCode::CONFLICT {
            let body = response.text().await.unwrap_or_default();
            return Err(err(format!(
                "cannot create the members topic: {status} {body}"
            )));
        }
        Ok(format!("persistent://{}/{}/{local}", s.tenant, s.namespace))
    }

    /// Moves the cursor of `subscription` on a (partition) topic to an
    /// offset: the next message read is the one at the offset.
    pub async fn reset_cursor(
        &self,
        topic: &str,
        subscription: &str,
        offset: i64,
    ) -> BackboneResult<()> {
        let s = &self.settings;
        let base = format!("persistent://{}/{}/", s.tenant, s.namespace);
        let local = topic.strip_prefix(&base).unwrap_or(topic);
        let id = codec::message_id(offset);
        let url = format!(
            "{}/subscription/{}/resetcursor",
            s.admin_topic_url(local),
            encode(subscription)
        );
        let response = self
            .admin(reqwest::Method::POST, &url)
            .json(&serde_json::json!({
                "ledgerId": id.ledger_id,
                "entryId": id.entry_id,
                "partitionIndex": -1,
                "batchIndex": id.batch_index.unwrap_or(-1),
            }))
            .send()
            .await
            .map_err(err)?;
        let status = response.status();
        if !status.is_success() {
            let body = response.text().await.unwrap_or_default();
            return Err(err(format!("cannot seek {topic}: {status} {body}")));
        }
        Ok(())
    }

    /// Names of the consumers of `subscription` on the members topic.
    pub async fn members(&self, subscription: &str) -> BackboneResult<BTreeSet<String>> {
        let s = &self.settings;
        let url = format!("{}/stats", s.admin_topic_url(&s.local_name(MEMBERS_TOPIC)));
        let response = self
            .admin(reqwest::Method::GET, &url)
            .send()
            .await
            .map_err(err)?;
        let status = response.status();
        if !status.is_success() {
            let body = response.text().await.unwrap_or_default();
            return Err(err(format!("cannot list the members: {status} {body}")));
        }
        let stats: serde_json::Value = response.json().await.map_err(err)?;
        Ok(consumer_names(&stats, subscription))
    }
}

/// The consumer names of a subscription in topic stats.
fn consumer_names(stats: &serde_json::Value, subscription: &str) -> BTreeSet<String> {
    stats["subscriptions"][subscription]["consumers"]
        .as_array()
        .map(|consumers| {
            consumers
                .iter()
                .filter_map(|c| c["consumerName"].as_str().map(str::to_owned))
                .collect()
        })
        .unwrap_or_default()
}

/// Records carried by Apache Pulsar.
#[derive(Clone)]
pub struct PulsarBackbone {
    shared: Arc<Shared>,
}

impl PulsarBackbone {
    pub async fn connect(settings: PulsarSettings) -> BackboneResult<Self> {
        // Few retries in the client: the consumers retry themselves, and
        // keep listening to their commands meanwhile.
        let mut builder = Pulsar::builder(settings.url.clone(), TokioExecutor)
            .with_operation_retry_options(pulsar::OperationRetryOptions {
                operation_timeout: settings.connection_timeout,
                retry_delay: Duration::from_millis(500),
                max_retries: Some(3),
            });
        if let Some(token) = &settings.token {
            builder = builder.with_auth(pulsar::Authentication {
                name: "token".into(),
                data: token.clone().into_bytes(),
            });
        }
        let client = tokio::time::timeout(settings.connection_timeout, builder.build())
            .await
            .map_err(|_| err(format!("cannot connect to {}: timeout", settings.url)))?
            .map_err(|e| err(format!("cannot connect to {}: {e}", settings.url)))?;
        Ok(PulsarBackbone {
            shared: Arc::new(Shared {
                settings,
                client,
                http: reqwest::Client::new(),
                topics: Mutex::new(HashMap::new()),
            }),
        })
    }

    pub async fn from_config(settings: &ConfigMap) -> BackboneResult<Self> {
        Self::connect(PulsarSettings::from_config(settings)?).await
    }

    pub fn settings(&self) -> &PulsarSettings {
        &self.shared.settings
    }

    /// The Pulsar client, for tests and tools.
    pub fn client(&self) -> &Pulsar<TokioExecutor> {
        &self.shared.client
    }
}

#[async_trait]
impl Backbone for PulsarBackbone {
    fn name(&self) -> &'static str {
        NAME
    }

    async fn cluster_id(&self) -> BackboneResult<String> {
        let url = format!("{}/admin/v2/clusters", self.shared.settings.admin_url);
        let response = self
            .shared
            .admin(reqwest::Method::GET, &url)
            .send()
            .await
            .map_err(err)?;
        let clusters: Vec<String> = response.json().await.map_err(err)?;
        Ok(clusters
            .into_iter()
            .next()
            .unwrap_or_else(|| "pulsar".into()))
    }

    fn supports_transactions(&self) -> bool {
        false
    }

    async fn consumer(&self, spec: &ConsumerSpec) -> BackboneResult<Box<dyn StreamConsumer>> {
        Ok(Box::new(
            PulsarConsumer::new(self.shared.clone(), spec).await?,
        ))
    }

    async fn producer(&self, spec: &ProducerSpec) -> BackboneResult<Arc<dyn StreamProducer>> {
        Ok(Arc::new(PulsarProducer::new(self.shared.clone(), spec)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn settings_and_names() {
        let mut m = ConfigMap::new();
        m.insert("topic.prefix", "fx-");
        m.insert("topic.partitions", "3");
        m.insert("namespace", "connect");
        let s = PulsarSettings::from_config(&m).unwrap();
        assert_eq!(s.partitions, 3);
        assert_eq!(
            s.topic_name("orders.eu"),
            "persistent://public/connect/fx-orders.eu"
        );
        assert_eq!(
            s.topic_of("persistent://public/connect/fx-orders.eu-partition-2")
                .as_deref(),
            Some("orders.eu")
        );
        assert_eq!(
            s.topic_of("persistent://public/connect/fx-plain")
                .as_deref(),
            Some("plain")
        );
        assert_eq!(s.topic_of("persistent://public/connect/other"), None);
        assert_eq!(
            s.topic_of("persistent://public/connect/fx-__franzoxide-members"),
            None
        );
        assert_eq!(s.topic_of("persistent://public/default/fx-orders"), None);
        m.insert("tenant", "a/b");
        assert!(PulsarSettings::from_config(&m).is_err());
    }

    #[test]
    fn partition_topics() {
        let t = TopicInfo {
            name: "persistent://public/default/t".into(),
            partitions: 2,
            partitioned: true,
        };
        assert_eq!(t.partition(1), "persistent://public/default/t-partition-1");
        let plain = TopicInfo {
            partitioned: false,
            partitions: 1,
            ..t
        };
        assert_eq!(plain.partition(0), "persistent://public/default/t");
    }

    #[test]
    fn members_from_stats() {
        let stats = serde_json::json!({
            "subscriptions": {
                "connect-s": {"consumers": [{"consumerName": "b"}, {"consumerName": "a"}]},
                "other": {"consumers": [{"consumerName": "c"}]}
            }
        });
        assert_eq!(
            consumer_names(&stats, "connect-s"),
            BTreeSet::from(["a".to_owned(), "b".to_owned()])
        );
        assert!(consumer_names(&stats, "none").is_empty());
    }

    #[test]
    fn path_segments() {
        assert_eq!(encode("a b/c.d"), "a%20b%2Fc.d");
    }
}
