//! The Pulsar backbone on a Pulsar broker (`PULSAR_URL` and
//! `PULSAR_ADMIN_URL`, skipped when unset):
//! `docker run -p 6650:6650 -p 8080:8080 apachepulsar/pulsar:4.0.4 bin/pulsar standalone`.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use franzoxide_backbone::{
    Backbone, ConsumerSpec, OutgoingRecord, ProducerSpec, Rebalance, Record, StreamConsumer,
    Subscription,
};
use franzoxide_config::ConfigMap;
use franzoxide_connect_data::TopicPartition;
use franzoxide_pulsar_backbone::PulsarBackbone;

async fn backbone() -> Option<(PulsarBackbone, String)> {
    let (Ok(url), Ok(admin)) = (
        std::env::var("PULSAR_URL"),
        std::env::var("PULSAR_ADMIN_URL"),
    ) else {
        eprintln!("PULSAR_URL or PULSAR_ADMIN_URL not set, skipping");
        return None;
    };
    let run = uuid::Uuid::new_v4().simple().to_string();
    let mut m = ConfigMap::new();
    m.insert("url", url.as_str());
    m.insert("admin.url", admin.as_str());
    m.insert("topic.partitions", "3");
    m.insert("topic.prefix", format!("t{run}-").as_str());
    m.insert("group.heartbeat.interval.ms", "100");
    Some((PulsarBackbone::from_config(&m).await.unwrap(), run))
}

fn spec(group: &str, topic: &str) -> ConsumerSpec {
    ConsumerSpec {
        group: group.into(),
        client_id: "test".into(),
        settings: ConfigMap::new(),
        subscription: Subscription::Topics(vec![topic.into()]),
    }
}

/// Polls until `want` records arrived, tracking the assignment.
async fn consume(
    c: &mut dyn StreamConsumer,
    assigned: &mut BTreeSet<TopicPartition>,
    want: usize,
) -> Vec<Record> {
    let mut out = Vec::new();
    for _ in 0..100 {
        let polled = c.poll(500, Duration::from_millis(50)).await.unwrap();
        for r in polled.rebalances {
            match r {
                Rebalance::Assigned(l) => assigned.extend(l),
                Rebalance::Revoked(l) => l.iter().for_each(|tp| {
                    assigned.remove(tp);
                }),
            }
        }
        out.extend(polled.records);
        if out.len() >= want {
            break;
        }
    }
    out
}

fn next_offsets(records: &[Record]) -> BTreeMap<TopicPartition, i64> {
    let mut m = BTreeMap::new();
    for r in records {
        m.insert(r.topic_partition(), r.offset + 1);
    }
    m
}

#[tokio::test]
async fn produce_consume_commit_resume() {
    let Some((b, _)) = backbone().await else {
        return;
    };
    let producer = b
        .producer(&ProducerSpec {
            client_id: "p".into(),
            settings: ConfigMap::new(),
            transactional_id: None,
        })
        .await
        .unwrap();
    let records: Vec<_> = (0..30)
        .map(|i| OutgoingRecord {
            topic: "orders.eu".into(),
            key: Some(format!("k{}", i % 7).into_bytes()),
            value: (i != 29).then(|| format!("v{i}").into_bytes()),
            timestamp: Some(1_700_000_000_000 + i),
            headers: vec![("h".into(), Some(vec![0, 255])), ("n".into(), None)],
            ..Default::default()
        })
        .collect();
    let delivered = producer.send(&records).await.unwrap();
    assert_eq!(delivered.len(), 30);
    // Same key, same partition.
    let by_key: BTreeMap<_, BTreeSet<i32>> =
        records
            .iter()
            .zip(&delivered)
            .fold(BTreeMap::new(), |mut m, (r, d)| {
                m.entry(r.key.clone()).or_default().insert(d.partition);
                m
            });
    assert!(by_key.values().all(|p| p.len() == 1));
    // Offsets increase within a partition (each has its own ledgers).
    for p in 0..3 {
        let offsets: Vec<i64> = delivered
            .iter()
            .filter(|d| d.partition == p)
            .map(|d| d.offset)
            .collect();
        assert!(offsets.windows(2).all(|w| w[0] < w[1]));
    }

    let mut c = b
        .consumer(&spec("connect-sink", "orders.eu"))
        .await
        .unwrap();
    let mut assigned = BTreeSet::new();
    let got = consume(c.as_mut(), &mut assigned, 30).await;
    assert_eq!(assigned.len(), 3);
    assert_eq!(got.len(), 30);
    let first = got
        .iter()
        .find(|r| r.offset == delivered[0].offset)
        .unwrap();
    assert_eq!(first.key.as_deref(), Some(&b"k0"[..]));
    assert_eq!(first.value.as_deref(), Some(&b"v0"[..]));
    assert_eq!(first.timestamp, Some(1_700_000_000_000));
    let mut headers = first.headers.clone();
    headers.sort();
    assert_eq!(
        headers,
        vec![("h".to_owned(), Some(vec![0, 255])), ("n".to_owned(), None)]
    );
    let last = got
        .iter()
        .find(|r| r.offset == delivered[29].offset)
        .unwrap();
    assert_eq!(last.value, None);

    // Commit the first 20, then a new member resumes after them.
    let mut first20: Vec<Record> = got.clone();
    first20.sort_by_key(|r| r.offset);
    first20.truncate(20);
    c.commit(&next_offsets(&first20), true).await.unwrap();
    c.close().await;
    let mut c2 = b
        .consumer(&spec("connect-sink", "orders.eu"))
        .await
        .unwrap();
    let mut assigned = BTreeSet::new();
    let rest = consume(c2.as_mut(), &mut assigned, 10).await;
    let committed = next_offsets(&first20);
    assert!(
        rest.iter()
            .all(|r| r.offset >= committed[&r.topic_partition()])
    );
    assert!(rest.len() >= 10);

    // Seek replays a partition.
    let tp = first.topic_partition();
    c2.seek(&tp, first.offset).unwrap();
    let replay = consume(c2.as_mut(), &mut assigned, 1).await;
    assert!(replay.iter().any(|r| r.offset == first.offset));
    c2.close().await;
}

#[tokio::test]
async fn members_share_partitions() {
    let Some((b, _)) = backbone().await else {
        return;
    };
    let producer = b
        .producer(&ProducerSpec {
            client_id: "p".into(),
            settings: ConfigMap::new(),
            transactional_id: None,
        })
        .await
        .unwrap();
    let records: Vec<_> = (0..60)
        .map(|i| OutgoingRecord {
            topic: "shared".into(),
            partition: Some(i % 3),
            value: Some(format!("{i}").into_bytes()),
            ..Default::default()
        })
        .collect();
    producer.send(&records).await.unwrap();

    let mut a = b.consumer(&spec("g", "shared")).await.unwrap();
    let mut assigned_a = BTreeSet::new();
    consume(a.as_mut(), &mut assigned_a, 0).await;
    assert_eq!(assigned_a.len(), 3);
    let mut c = b.consumer(&spec("g", "shared")).await.unwrap();
    let mut assigned_c = BTreeSet::new();
    // Both members converge on a split of the three partitions.
    for _ in 0..50 {
        a.poll(500, Duration::from_millis(20))
            .await
            .unwrap()
            .rebalances
            .into_iter()
            .for_each(|r| match r {
                Rebalance::Assigned(l) => assigned_a.extend(l),
                Rebalance::Revoked(l) => l.iter().for_each(|tp| {
                    assigned_a.remove(tp);
                }),
            });
        consume(c.as_mut(), &mut assigned_c, 0).await;
        if assigned_a.len() + assigned_c.len() == 3 && !assigned_c.is_empty() {
            break;
        }
    }
    assert!(assigned_a.is_disjoint(&assigned_c));
    assert_eq!(assigned_a.len() + assigned_c.len(), 3);
    assert!(!assigned_c.is_empty());

    // c leaves: a takes everything back.
    c.close().await;
    for _ in 0..30 {
        let polled = a.poll(500, Duration::from_millis(100)).await.unwrap();
        for r in polled.rebalances {
            if let Rebalance::Assigned(l) = r {
                assigned_a.extend(l);
            }
        }
        if assigned_a.len() == 3 {
            break;
        }
    }
    assert_eq!(assigned_a.len(), 3);
    a.close().await;
}
