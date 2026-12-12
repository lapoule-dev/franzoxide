# Changelog

## 0.12.0

### Backbones
- `franzoxide-pulsar-backbone`: Apache Pulsar as a backbone (`franzoxide.backbone=pulsar`, settings `url`, `admin.url`, `token`, `tenant`, `namespace`, `topic.prefix`...). A topic is a partitioned topic created on first write through the admin API (`topic.partitions`), an existing non-partitioned topic reads as one partition; the offset packs the message id (`ledger << 32 | entry << 12 | batch index`); keys go to the partition of their murmur2 hash and travel as partition keys.
- Consumer groups on Pulsar: one exclusive subscription per partition, named after the group, holds the committed offset (cumulative acknowledgement) and lets one member read a partition at a time; the members are the consumers of a shared subscription on `__franzoxide-members`, listed through the admin API. Seeks reset the subscription cursor. Delivery is at least once.
- Pulsar keeps no worker state (`franzoxide.state`: NATS, PostgreSQL, MySQL, SQLite) and has no transactions (no exactly-once sources).
- Building needs `protoc` (Pulsar client protocol): installed in the Docker image and in CI.

### Docker
- `docker-compose.pulsar-backbone.yml` runs the workers on Pulsar, with a state store overlay.

## 0.11.0

### State stores
- NATS is a state store (`franzoxide.state=nats`, and by default on the NATS backbone): internal logs are key-value buckets with history 1 (`<kv.prefix>log-<name>`, compacted by key, offsets from the bucket stream), the group of workers a JSON entry of `<kv.prefix>groups` updated by compare-and-set. A worker runs on NATS alone.
- `franzoxide_backbone::coordination`: the group state machine (generations, leader, rebalances, session timeout) behind a `GroupStorage` trait, shared by the SQL and NATS state stores. Conflicting writes retry with a random backoff.
- `Backbone::supports_transactions`: `exactly.once.source.support=enabled` is refused on a backbone without transactions (NATS), wherever the state lives.

### Docker
- `docker-compose.nats-backbone.yml` no longer needs `docker-compose.state.yml`.

## 0.10.0

### Backbones
- `franzoxide-nats-backbone`: NATS JetStream as a backbone (`franzoxide.backbone=nats`, settings in `[backbone.settings]` or `franzoxide.backbone.*`). A topic is a stream created on first write (`topic.partitions`), a partition the subject `<topic>.<n>`, an offset the stream sequence; keys go to the partition of their murmur2 hash.
- Consumer groups on NATS: members announce themselves in the `franzoxide-members` bucket and share the partitions of their topics; committed offsets live in the `franzoxide-offsets` bucket; each partition is read through an ordered consumer. Delivery is at least once.
- Keys, timestamps, tombstones and binary or null headers travel in `Franzoxide-*` headers; messages of other publishers read as values without key.
- NATS keeps no worker state: the NATS backbone needs `franzoxide.state` (PostgreSQL, MySQL, SQLite), and has no transactions (no exactly-once sources).
- Kafka Connect files take the settings of other backbones as `franzoxide.backbone.*`.

### Docker
- `docker-compose.nats-backbone.yml` runs the workers on NATS, with `docker-compose.nats.yml` and `docker-compose.state.yml`.

## 0.9.0

### State stores
- The backbone traits come in two roles: a `StateStore` keeps the worker's state (internal logs through `TopicLog`, the group of workers through `GroupClient`); a `Backbone` carries the records (`StreamConsumer`, `StreamProducer`). Kafka and the in-memory backbone implement both.
- `franzoxide.state` (`[state]` in TOML) keeps the state apart from the backbone; by default it stays on the backbone, as before.
- `franzoxide-sql-state`: a state store in PostgreSQL, MySQL / MariaDB or SQLite (sqlx). Logs are tables numbered by a per-log counter, compacted by key; the group of workers is coordinated in transactions on the group row, with Kafka's semantics (rebalances, generations, session timeout).
- `exactly.once.source.support=enabled` requires the state on the backbone, where source offsets are written in the producer transactions.

### Docker
- `docker-compose.state.yml` keeps the workers' state in PostgreSQL; `STATE=1 scripts/e2e.sh` runs the end to end tests that way.

## 0.8.0

Franzoxide resembles Kafka Connect, but the resemblance is incidental: Kafka
is one backbone, and NATS JetStream, Redis Streams, Pulsar and RabbitMQ
Streams are meant to be handled exactly the same way.

### Backbones
- `franzoxide-backbone`: the traits the runtime runs on (`TopicLog` for the internal logs, `GroupClient` for the group of workers, `StreamConsumer` and `StreamProducer` for sink and source tasks, `Backbone` to create them), and an in-memory backbone (topics, consumer groups, worker groups, transactions).
- `franzoxide-kafka`: the Kafka backbone (compacted topics, Kafka group protocol, librdkafka consumers and producers, transactions), moved out of the runtime, which no longer depends on rdkafka.
- `franzoxide.backbone` (`backbone.kind` in TOML) selects `kafka` (default) or `memory`.
- `ConnectRecord` and the plugin protocol name the record position `partition` and `offset` (formerly `kafka_partition` and `kafka_offset`; same protobuf field numbers).

### Configuration
- A configuration model of its own (`franzoxide_config::model`): worker (backbone and clients, group, internal logs, REST, default converters, plugins) and connectors (class, tasks, input, converters, transforms, error policy, client overrides, properties).
- Kafka Connect is one source of it (`franzoxide_config::connect`: worker properties, `CONNECT_*` variables, REST JSON and `.properties` connectors); the Franzoxide TOML file is another (`franzoxide_config::native`), with a worker and its connectors.
- `franzoxide distributed|standalone|plugins` take a `.toml` file or Kafka Connect properties; connectors declared in the worker file are created at start.

## 0.7.0

### Connectors
- Kafka Connect connector JARs: `franzoxide-jvm` is a gRPC plugin server written in Rust that embeds a JVM through JNI. It finds the connectors of `plugin.path` (one class loader per plugin, child first, `ServiceLoader` manifests and class scanning) and drives them through one bridge class; Connect data crosses JNI in `JsonConverter` envelopes. Sink and source tasks, contexts (offsets, pause, resume, commit requests), `commitRecord`, committed source offsets and task reconfiguration are supported.
- The worker starts `franzoxide-jvm` when `plugin.path` is set (`franzoxide.jvm.enabled`, `franzoxide.jvm.command`, `franzoxide.jvm.home`, `franzoxide.jvm.options`); the unused `franzoxide.jvm.mode` and `franzoxide.jvm.host.jar` keys are gone.

### Docker
- `ghcr.io/lapoule-dev/franzoxide-jvm` (Dockerfile target `jvm`): the worker on a JRE 21 with `franzoxide-jvm` and `plugin.path=/usr/share/java,/usr/share/confluent-hub-components`.
- `docker-compose.jvm.yml` runs the workers on that image with the connectors of `FRANZOXIDE_PLUGINS`; the end to end tests run the Kafka FileStream connectors from their JAR.

## 0.6.0

### Connectors
- GCS and Azure Blob Storage sinks, configured like the Confluent GCS and Azure Blob Storage sinks (`io.confluent.connect.gcs.GcsSinkConnector`, `io.confluent.connect.azure.blob.AzureBlobStorageSinkConnector`): the formats, partitioners and rotation of the S3 sink.
- `franzoxide-s3-sink` is renamed `franzoxide-storage-sink`; `franzoxide.s3.store` is still accepted next to `franzoxide.storage.store`.
- JDBC sink and source compatible with the Confluent JDBC connector, for PostgreSQL, MySQL / MariaDB and SQLite through sqlx: insert, upsert, update and delete modes, `pk.mode`, table creation and evolution; bulk, incrementing, timestamp and timestamp+incrementing source modes with the Confluent offsets.
- ClickHouse sink compatible with the ClickHouse Kafka Connect sink (`com.clickhouse.kafka.connect.ClickHouseSinkConnector`): `JSONEachRow` inserts over HTTP with an `insert_deduplication_token` built from the offsets, `topic2TableMap`, `clickhouseSettings`, retries by error code.

### Docker
- `docker-compose.cloud.yml` adds a GCS emulator and Azurite; `docker-compose.databases.yml` adds PostgreSQL 17, MySQL 8.4 and ClickHouse 25.8. The end to end tests cover the new connectors.

## 0.5.0

### Connectors
- NATS JetStream sink: subjects built from the topic, partition and key, headers copied, `Nats-Msg-Id` set to `<topic>-<partition>-<offset>` so replays are deduplicated, publications acknowledged before offsets are committed; core NATS mode.
- NATS JetStream source: ordered consumer from the sequence kept in the Connect offsets, subject filters, subject as key, headers, publication timestamp; exactly once with `exactly.once.source.support=enabled`.
- Both ship as `franzoxide-nats`, an out of process gRPC plugin, and are tested on the native and gRPC transports.

### Docker
- The image ships `/usr/local/bin/franzoxide-nats`; `docker-compose.nats.yml` adds NATS 2.12 with JetStream to the compose stack and makes the workers load the plugin. The end to end tests cover a Kafka → JetStream → Kafka round trip.

### Build
- Minimum Rust version 1.95.
- The repository moved to `lapoule-dev/franzoxide`; images are published as `ghcr.io/lapoule-dev/franzoxide`.

## 0.4.0

### Connectors
- Iceberg sink compatible with the Apache Iceberg sink configuration (`org.apache.iceberg.connect.IcebergSinkConnector`): REST, AWS Glue and BigLake catalogs, static, regex and dynamic routing, auto-creation with partition specs, schema evolution. Each task commits its data files with the Kafka offsets in the snapshot summary: exactly once without a coordinator.
- BigQuery over Iceberg: `iceberg.catalog.type=biglake` writes Iceberg tables to GCS through the BigLake REST catalog with Google credentials (`rest.auth.type=google` for other REST catalogs).
- BigQuery sink compatible with the WePay / Confluent configuration (`com.wepay.kafka.connect.bigquery.BigQuerySinkConnector`): streaming inserts with insert ids, table creation, partitioning, clustering, schema updates, Kafka key and metadata columns.

### Data
- `franzoxide-arrow`: Connect data to Arrow, shared by the S3 Parquet format and the Iceberg sink; Arrow and Parquet 58.

### Docker
- The compose stack adds an Iceberg REST catalog and a BigQuery emulator; end to end tests cover the S3, Iceberg and BigQuery sinks.

## 0.3.0

First release of the Rust rewrite: a Kafka Connect compatible worker.

### Runtime
- Distributed and standalone modes; workers form a group through the Kafka group protocol (eager assignment), followers forward REST writes to the leader.
- Internal topics (configs, offsets, status) use the Kafka Connect record formats: in place migration with connectors and source offsets.
- Sink tasks: consumer group `connect-<name>`, converters, SMTs, retries, dead letter queue, commits driven by `preCommit`.
- Source tasks: idempotent producer, exactly once with transactions (`exactly.once.source.support=enabled`).
- REST API subset compatible with Kafka Connect, gRPC admin API.
- Plugins: built-in native connectors and out of process gRPC plugins (`franzoxide.plugins.grpc`).

### Data
- Converters: JSON, String, ByteArray, numeric, Confluent Avro, JSON Schema and Protobuf with Schema Registry.
- SMTs and predicates of `org.apache.kafka.connect.transforms`.

### Connectors
- FileStream source and sink.
- S3 sink compatible with the Confluent S3 sink configuration: JSON, Avro, Parquet, ByteArray; Default, Field, TimeBased, Hourly and Daily partitioners; exactly once object naming.

### Distribution
- Docker image `ghcr.io/valdo404/franzoxide` (linux/amd64, linux/arm64).
- Compose stack with Kafka, Confluent Schema Registry, SeaweedFS and two workers; end to end test of Avro, JSON Schema and Protobuf payloads to JSON, Avro and Parquet objects.

See GAP.md for the differences with Kafka Connect and the roadmap (0.4.0: BigQuery and Iceberg/Glue sinks; 0.5.0: NATS JetStream).
