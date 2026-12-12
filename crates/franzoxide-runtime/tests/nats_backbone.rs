//! The task runners on the NATS backbone (`NATS_URL`, skipped when unset),
//! the state of the worker in SQLite or in NATS itself: a file to a topic and
//! back to a file.

use std::sync::Arc;
use std::time::Duration;

use franzoxide_backbone::{Backbone, GroupSpec, LogPosition, LogSpec, StateStore};
use franzoxide_config::{ConfigMap, WorkerMode};
use franzoxide_nats_backbone::NatsBackbone;
use franzoxide_runtime::group::protocol::{EAGER_PROTOCOL, PROTOCOL_TYPE};
use franzoxide_runtime::herder::{HerderConfig, HerderParts};
use franzoxide_runtime::plugins::PluginRegistry;
use franzoxide_runtime::store::{ConfigStore, StatusStore};
use franzoxide_runtime::tasks::BackboneTaskSpawner;
use franzoxide_sql_state::SqlStateStore;

fn map(pairs: &[(&str, &str)]) -> ConfigMap {
    pairs.iter().map(|(k, v)| (*k, *v)).collect()
}

async fn log(state: &dyn StateStore, topic: &str) -> Arc<dyn franzoxide_backbone::TopicLog> {
    state
        .open_log(&LogSpec {
            topic: topic.into(),
            partitions: 1,
            replication: 1,
        })
        .await
        .unwrap()
}

async fn eventually(what: &str, mut check: impl FnMut() -> bool) {
    for _ in 0..200 {
        if check() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("timed out waiting for {what}");
}

#[tokio::test]
async fn file_to_nats_to_file() {
    let dir = tempfile::tempdir().unwrap();
    let state = format!(
        r#"
        [state]
        kind = "sqlite"
        settings = {{ url = "sqlite://{db}?mode=rwc", "initial.rebalance.delay.ms" = 10, "poll.interval.ms" = 10 }}
        "#,
        db = dir.path().join("state.db").display()
    );
    scenario(&state).await;
}

/// A worker on NATS alone: the state in key-value buckets.
#[tokio::test]
async fn file_to_nats_to_file_state_on_nats() {
    scenario("").await;
}

async fn scenario(state_settings: &str) {
    let Ok(url) = std::env::var("NATS_URL") else {
        eprintln!("NATS_URL not set, skipping");
        return;
    };
    let run = uuid::Uuid::new_v4().simple().to_string();
    let (worker, _) = franzoxide_config::native::from_str(
        &format!(
            r#"
            offset_flush_interval = "100ms"

            [backbone]
            kind = "nats"
            settings = {{ url = "{url}", "subject.prefix" = "r{run}.", "stream.prefix" = "R{run}_", "kv.prefix" = "r{run}-", "stream.storage" = "memory", "group.heartbeat.interval.ms" = 100, "workers.initial.rebalance.delay.ms" = 10, "workers.poll.interval.ms" = 10 }}

            {state_settings}

            [converters]
            key = {{ class = "org.apache.kafka.connect.storage.StringConverter" }}
            value = {{ class = "org.apache.kafka.connect.storage.StringConverter" }}
            "#
        ),
        WorkerMode::Distributed,
    )
    .unwrap();
    assert_eq!(worker.state_on_backbone(), state_settings.is_empty());
    let worker = Arc::new(worker);
    let backbone = NatsBackbone::from_config(&worker.backbone.common)
        .await
        .unwrap();
    assert_eq!(Backbone::name(&backbone), "nats");
    let state: Arc<dyn StateStore> = if worker.state_on_backbone() {
        Arc::new(backbone.clone())
    } else {
        Arc::new(
            SqlStateStore::from_config(&worker.state.settings)
                .await
                .unwrap(),
        )
    };
    let configs = worker.storage.configs.name.clone();
    let offsets = worker.storage.offsets.name.clone();
    let status = worker.storage.status.name.clone();
    let group = state
        .group_member(&GroupSpec {
            group_id: "workers".into(),
            client_id: "w1".into(),
            session_timeout: Duration::from_secs(2),
            rebalance_timeout: Duration::from_secs(2),
            protocol_type: PROTOCOL_TYPE.into(),
            protocol: EAGER_PROTOCOL.into(),
        })
        .unwrap();
    let (herder, handle) = HerderParts {
        config: HerderConfig {
            worker_id: "w1:8083".into(),
            url: "http://w1:8083/".into(),
            cluster_id: "nats".into(),
            heartbeat_interval: Duration::from_millis(50),
            refresh_interval: Duration::from_millis(20),
        },
        group,
        configs: ConfigStore::new(log(state.as_ref(), &configs).await),
        statuses: StatusStore::new(log(state.as_ref(), &status).await),
        registry: Arc::new(PluginRegistry::with_builtins()),
        spawner: Arc::new(BackboneTaskSpawner::new(
            worker.clone(),
            Arc::new(backbone.clone()),
            state.clone(),
        )),
    }
    .build();
    let (_shutdown, rx) = tokio::sync::watch::channel(false);
    tokio::spawn(herder.run(rx));

    let dir = tempfile::tempdir().unwrap();
    let input = dir.path().join("in.txt");
    let output = dir.path().join("out.txt");
    std::fs::write(&input, "alpha\nbeta\ngamma\n").unwrap();

    let put = |name: &str, config: ConfigMap| {
        let handle = handle.clone();
        let name = name.to_owned();
        async move {
            for _ in 0..100 {
                match handle
                    .put_connector_config(&name, config.clone(), true, None)
                    .await
                {
                    Ok(_) => return,
                    Err(e) => eprintln!("{name}: {e:?}"),
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            panic!("cannot create {name}");
        }
    };
    put(
        "source",
        map(&[
            ("connector.class", franzoxide_file_connectors::SOURCE_CLASS),
            ("topic", "lines"),
            ("file", &input.display().to_string()),
        ]),
    )
    .await;
    put(
        "sink",
        map(&[
            ("connector.class", franzoxide_file_connectors::SINK_CLASS),
            ("topics", "lines"),
            ("file", &output.display().to_string()),
        ]),
    )
    .await;

    eventually("the sink file", || {
        std::fs::read_to_string(&output).unwrap_or_default() == "alpha\nbeta\ngamma\n"
    })
    .await;
    let offsets = log(state.as_ref(), &offsets).await;
    for attempt in 0.. {
        let records = offsets.read_to_end(&mut LogPosition::new()).await.unwrap();
        if !records.is_empty() {
            break;
        }
        assert!(attempt < 200, "timed out waiting for the source offsets");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}
