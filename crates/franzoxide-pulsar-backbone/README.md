# franzoxide-pulsar-backbone

Apache Pulsar as a Franzoxide backbone: the records of the connectors
travel through Pulsar topics, with the same connectors, converters,
transforms and REST API as on Kafka.

```toml
[backbone]
kind = "pulsar"
settings = { url = "pulsar://pulsar:6650", "admin.url" = "http://pulsar:8080", "topic.partitions" = 3 }

# Pulsar keeps no worker state: configs, source offsets, statuses and the
# group of workers go to a state store.
[state]
kind = "nats"   # or postgres, mysql, sqlite
settings = { url = "nats://nats:4222" }
```

or, in Kafka Connect properties: `franzoxide.backbone=pulsar`,
`franzoxide.backbone.url=pulsar://pulsar:6650`,
`franzoxide.backbone.admin.url=http://pulsar:8080`, `franzoxide.state=...`.

## Layout

| Kafka | Pulsar |
|---|---|
| topic `orders.eu` | partitioned topic `persistent://<tenant>/<namespace>/<topic.prefix>orders.eu`, created on first write through the admin API |
| partition `n` | topic `<name>-partition-<n>` (an existing non-partitioned topic reads as one partition) |
| offset | message id packed as `ledger << 32 \| entry << 12 \| batch index` |
| key | partition key (Base64-encoded when binary); partition of its murmur2 hash, as the Java Kafka producer |
| timestamp | event time, else the publish time |
| null value | property `franzoxide.tombstone=true` (or the `null_value` flag of other producers) |
| headers | properties (`franzoxide.b64-headers`, `franzoxide.null-headers` list the binary and null ones) |
| consumer group | exclusive subscriptions named after the group, one per partition |
| committed offset | the subscription cursor (cumulative acknowledgement) |

The producers send one message per entry (no batching). Offsets increase
within a partition as long as ledger ids stay below 2^31, ledgers below
2^20 entries (Pulsar rolls them over at 50 000 by default) and batches of
other producers below 4096 messages.

## Consumer groups

The members of a group (the tasks of a sink connector, `connect-<name>`)
are the consumers of a shared subscription, named after the group, on the
topic `<topic.prefix>__franzoxide-members`; the broker forgets a member
whose connection dies. Every `group.heartbeat.interval.ms`, each member
lists them through the admin API (topic stats) and computes the same
assignment from them and the sorted partitions of the subscribed topics.

A member reads each of its partitions through an exclusive subscription
named after the group: the broker lets one consumer in at a time, so a
partition never has two readers; one changing hands waits until its
former owner lets it go. Committing offset `n` acknowledges, cumulatively,
the last record read below `n`; a new owner resumes after it. Records read
and not committed are read again: delivery is at least once.

The subscriptions are ordinary Pulsar subscriptions: `pulsar-admin topics
subscriptions` and the backlog metrics show the lag of sink connectors.

## Settings

| Setting | Default | |
|---|---|---|
| `url` | `pulsar://localhost:6650` | the broker (binary protocol, `pulsar+ssl://` for TLS) |
| `admin.url` | `http://localhost:8080` | the admin REST API |
| `token` | | JWT for the broker and the admin API |
| `tenant` | `public` | |
| `namespace` | `default` | |
| `topic.prefix` | (none) | prefix of the topic names |
| `topic.partitions` | `1` | partitions of the topics created on write |
| `topic.auto.create` | `true` | create a missing topic on first write |
| `group.heartbeat.interval.ms` | `1000` | |
| `connection.timeout.ms` | `10000` | |

## Limits

- No transactions (the Rust client has none): source tasks run at least
  once (`exactly.once.source.support=enabled` is refused).
- No worker state: `franzoxide.state` is required.
- Compressed messages of other producers are not read (the client is
  built without its compression codecs).
- Building needs `protoc` (`apt-get install protobuf-compiler`, or
  `PROTOC=<path>`), for the protocol of the Pulsar client.

## Tests

```bash
docker run -d -p 6650:6650 -p 8080:8080 apachepulsar/pulsar:4.0.4 bin/pulsar standalone
PULSAR_URL=pulsar://localhost:6650 PULSAR_ADMIN_URL=http://localhost:8080 \
  cargo test -p franzoxide-pulsar-backbone
```
