# franzoxide-nats-backbone

NATS JetStream as a Franzoxide backbone: the records of the connectors
travel through JetStream, laid out like Kafka topics, with the same
connectors, converters, transforms and REST API as on Kafka.

```toml
[backbone]
kind = "nats"
settings = { url = "nats://nats:4222", "topic.partitions" = 3 }

# NATS keeps no worker state: configs, source offsets, statuses and the
# group of workers go to a state store.
[state]
kind = "postgres"
settings = { url = "postgres://franzoxide:secret@db/franzoxide" }
```

or, in Kafka Connect properties: `franzoxide.backbone=nats`,
`franzoxide.backbone.url=nats://nats:4222`, `franzoxide.state=postgres`...

## Layout

| Kafka | NATS JetStream |
|---|---|
| topic `orders.eu` | stream `<stream.prefix>orders_eu` (metadata `franzoxide.topic`, `franzoxide.partitions`), created on first write |
| partition `n` | subject `<subject.prefix>orders.eu.<n>` |
| offset | stream sequence (increasing within a partition, with gaps) |
| key | `Franzoxide-Key` header (`Franzoxide-Key-B64` when binary); partition of its murmur2 hash, as the Java producer |
| timestamp | `Franzoxide-Timestamp` header, else the publication time |
| null value | `Franzoxide-Tombstone: true` |
| headers | NATS headers (`Franzoxide-B64-Headers`, `Franzoxide-Null-Headers` list the binary and null ones) |
| consumer group | members in the `<kv.prefix>members` bucket, offsets in `<kv.prefix>offsets` |

Messages published by other NATS clients on a partition subject read as
values without key.

## Consumer groups

The members of a group (the tasks of a sink connector, `connect-<name>`)
announce themselves every `group.heartbeat.interval.ms`; each computes the
same assignment from the live members and the sorted partitions of the
subscribed topics, and reads its partitions through ordered consumers
starting after the committed offsets. A member silent for
`group.session.timeout.ms` loses its partitions. While members disagree on
the membership, for about a heartbeat, a partition may be read twice:
delivery is at least once.

## Settings

| Setting | Default | |
|---|---|---|
| `url` | `nats://localhost:4222` | servers, comma-separated |
| `credentials.file`, `token`, `username` / `password` | | authentication |
| `connection.timeout.ms` | `10000` | |
| `subject.prefix` | (none) | prefix of the subjects |
| `stream.prefix` | (none) | prefix of the stream names |
| `topic.partitions` | `1` | partitions of the topics created on write |
| `topic.auto.create` | `true` | create the stream of a topic on first write |
| `stream.replicas` | `1` | replicas of the streams and buckets |
| `stream.storage` | `file` | `file` or `memory` |
| `stream.max.age.ms` | `0` (forever) | retention of the records |
| `kv.prefix` | `franzoxide-` | prefix of the `members` and `offsets` buckets |
| `group.heartbeat.interval.ms` | `1000` | |
| `group.session.timeout.ms` | `10000` | |

## Limits

- No transactions: source tasks run at least once
  (`exactly.once.source.support=enabled` is refused).
- No worker state: `franzoxide.state` is required.

## Tests

```bash
docker run -d -p 4222:4222 nats:2.12 -js
NATS_URL=nats://localhost:4222 cargo test -p franzoxide-nats-backbone
```
