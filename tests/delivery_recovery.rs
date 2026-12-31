mod proof_support;
use async_nats::{
    ConnectOptions,
    header::NATS_MESSAGE_ID,
    jetstream::{self, consumer, stream},
};
use async_trait::async_trait;
use deadpool_postgres::{Manager, Pool, Runtime};
use futures_util::StreamExt;
use std::{
    net::{TcpListener, TcpStream},
    path::Path,
    process::{Child, Command, Stdio},
    str::FromStr,
    time::Duration,
};
use time::OffsetDateTime;
use tokio_postgres::{Config, NoTls};
use whales::delivery::{
    Audience, Channel, DataQuality, Event, Explanation, HistoricalSource, JetStreamPublisher,
    Market, Mode, OPERATIONAL_STREAM, Payload, PostgresRepository, PreparedEvent, PublishCommand,
    PublishHandler, Repository, RepositoryError, SHADOW_STREAM, SaveCommand, SaveHandler, Signal,
};

fn at(seconds: i64) -> OffsetDateTime {
    OffsetDateTime::from_unix_timestamp(1_700_000_000 + seconds).unwrap()
}

fn signal_for_revision(revision: u64) -> Signal {
    let payload: Payload = serde_json::from_value(serde_json::json!({
        "type":"observation.flow_burst.v1",
        "data": {
            "subscription_id":"recovery-watch", "applied_revision":revision, "profile":"flow-1s-v1",
            "baseline_id":"baseline-1", "episode_id":"recovery-episode", "venue":"bybit",
            "market":"linear", "symbol":"BTCUSDT", "window_ms":1000, "taker_side":"Buy",
            "buy_usdt":"20","sell_usdt":"2","net_usdt":"18",
            "threshold_usdt":"10","trade_count":2,"quality":"complete",
            "evidence_ref":"segment/1-2","expires_at":at(2).format(&time::format_description::well_known::Rfc3339).unwrap()
        }
    }))
    .unwrap();
    proof_support::bound(
        Signal::new(
            Mode::Live,
            Audience::Operational,
            "recovery-trace".into(),
            at(0),
            at(1),
            payload,
        )
        .unwrap()
        .with_explanation(Explanation {
            calculation_parameters: std::collections::BTreeMap::from([(
                "window_ms".into(),
                "1000".into(),
            )]),
            source_states: vec![HistoricalSource {
                venue: whales::MarketVenue::Bybit,
                market: Market::Linear,
                symbol: "BTCUSDT".into(),
                channel: Channel::Trades,
                quality: DataQuality::Complete,
                last_successful_frame: Some(at(1)),
                reason: None,
            }],
        })
        .unwrap(),
    )
}

fn pools() -> Result<(Pool, Pool), Box<dyn std::error::Error + Send + Sync>> {
    let owner = Config::from_str(&std::env::var("WHALES_TEST_PG_DSN")?)?;
    let app = Config::from_str(&std::env::var("WHALES_TEST_PG_APP_DSN")?)?;
    for cfg in [&owner, &app] {
        assert!(
            cfg.get_dbname()
                .is_some_and(|db| db.starts_with("whales_test_"))
        );
        assert!(
            matches!(cfg.get_hosts(), [tokio_postgres::config::Host::Tcp(s)] if s == "127.0.0.1")
        );
        assert!(cfg.get_hostaddrs().is_empty());
        assert_eq!(cfg.get_ports().len(), 1);
    }
    assert!(matches!(
        owner.get_user(),
        Some("whales_owner" | "test_owner")
    ));
    assert_eq!(app.get_user(), Some("whales_app"));
    assert_eq!(app.get_dbname(), owner.get_dbname());
    assert_eq!(app.get_ports(), owner.get_ports());
    Ok((
        Pool::builder(Manager::new(owner, NoTls))
            .max_size(4)
            .runtime(Runtime::Tokio1)
            .build()?,
        Pool::builder(Manager::new(app, NoTls))
            .max_size(4)
            .runtime(Runtime::Tokio1)
            .build()?,
    ))
}

struct Broker(Child);

impl Drop for Broker {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

async fn start_broker(
    binary: &Path,
    config: &Path,
    port: u16,
) -> Result<Broker, Box<dyn std::error::Error + Send + Sync>> {
    let mut broker = Broker(
        Command::new(binary)
            .arg("-c")
            .arg(config)
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()?,
    );
    for _ in 0..100 {
        if broker.0.try_wait()?.is_some() {
            return Err("disposable NATS exited during startup".into());
        }
        if TcpStream::connect(("127.0.0.1", port)).is_ok() {
            return Ok(broker);
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    Err("disposable NATS did not start".into())
}

async fn context(
    url: &str,
    user: &str,
) -> Result<jetstream::Context, Box<dyn std::error::Error + Send + Sync>> {
    assert!(
        url.strip_prefix("nats://127.0.0.1:")
            .is_some_and(|port| port.parse::<u16>().is_ok())
    );
    let client = ConnectOptions::new()
        .user_and_password(user.into(), format!("{user}-local-only"))
        .connect(url)
        .await?;
    Ok(jetstream::new(client))
}

async fn publisher(
    url: &str,
) -> Result<JetStreamPublisher, Box<dyn std::error::Error + Send + Sync>> {
    Ok(JetStreamPublisher::new(
        context(url, "op_pub").await?,
        context(url, "shadow_pub").await?,
    ))
}

struct CrashAfterAck(PostgresRepository);

#[async_trait]
impl Repository for CrashAfterAck {
    async fn save_with_outbox(&self, signal: &Signal) -> Result<(), RepositoryError> {
        self.0.save_with_outbox(signal).await
    }
    async fn pending_ids(&self, limit: usize) -> Result<Vec<String>, RepositoryError> {
        self.0.pending_ids(limit).await
    }
    async fn prepare(
        &self,
        id: &str,
        now: OffsetDateTime,
    ) -> Result<Option<PreparedEvent>, RepositoryError> {
        self.0.prepare(id, now).await
    }
    async fn mark_sent(&self, _: &str) -> Result<(), RepositoryError> {
        std::process::exit(86)
    }
}

#[tokio::test]
#[ignore = "only invoked by recovery test child after real broker recovery"]
async fn publisher_crash_after_ack() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let Ok(url) = std::env::var("WHALES_TEST_RECOVERY_CHILD_URL") else {
        return Ok(());
    };
    let (_, app) = pools()?;
    let repo = CrashAfterAck(PostgresRepository::new(app));
    PublishHandler::new(&repo, &publisher(&url).await?)
        .handle(PublishCommand {
            mode: Mode::Live,
            limit: 1,
            now: at(1),
        })
        .await?;
    Err("publisher never reached injected process exit".into())
}

// Test-only subscriber, no trading decision or production consumer implementation.
async fn consume_one(
    url: &str,
    pool: &Pool,
    expected: &Event,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let client = context(url, "op_admin").await?;
    let stream = client.get_stream(OPERATIONAL_STREAM).await?;
    let consumer = stream
        .get_or_create_consumer(
            "control-recovery",
            consumer::pull::Config {
                durable_name: Some("control-recovery".into()),
                ack_policy: consumer::AckPolicy::Explicit,
                ..Default::default()
            },
        )
        .await?;
    let mut messages = consumer
        .fetch()
        .max_messages(1)
        .expires(Duration::from_secs(5))
        .messages()
        .await?;
    let message = messages.next().await.ok_or("no control message")??;
    let event = Event::decode(&message.payload)?;
    assert_eq!(&event, expected);
    assert_eq!(
        message
            .headers
            .as_ref()
            .and_then(|h| h.get(NATS_MESSAGE_ID))
            .unwrap()
            .as_str(),
        event.id()
    );
    let mut db = pool.get().await?;
    let tx = db.transaction().await?;
    let inserted = tx.execute(
        "INSERT INTO control_recovery.receipts(consumer, source, event_id, payload) VALUES ('control-recovery','whales',$1,$2) ON CONFLICT DO NOTHING",
        &[&event.id(), &&message.payload[..]],
    ).await?;
    if inserted == 1 {
        tx.execute(
            "INSERT INTO control_recovery.effects(consumer, source, event_id, expired) VALUES ('control-recovery','whales',$1,$2)",
            &[&event.id(), &event.expired_at(at(3600))],
        ).await?;
    } else {
        let saved: Vec<u8> = tx.query_one(
            "SELECT payload FROM control_recovery.receipts WHERE consumer='control-recovery' AND source='whales' AND event_id=$1",
            &[&event.id()],
        ).await?.get(0);
        assert_eq!(saved, message.payload.as_ref());
    }
    tx.commit().await?;
    message.double_ack().await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires fresh disposable local Postgres and explicit NATS server binary"]
async fn outage_crash_and_durable_control_effect()
-> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let binary = std::env::var("WHALES_TEST_NATS_BIN")?;
    let dir = tempfile::tempdir()?;
    let port = TcpListener::bind(("127.0.0.1", 0))?.local_addr()?.port();
    let config = dir.path().join("nats.conf");
    std::fs::write(
        &config,
        format!(
            r#"
host: 127.0.0.1
port: {port}
jetstream {{ store_dir: "{}" }}
accounts {{
  OP {{ jetstream: enabled, users: [
    {{user: op_admin, password: op_admin-local-only}}
    {{user: op_pub, password: op_pub-local-only, permissions: {{publish: {{allow: ["whales.v1.>"]}}, subscribe: {{allow: ["_INBOX.>"]}}}}}}
  ] }}
  SHADOW {{ jetstream: enabled, users: [
    {{user: shadow_admin, password: shadow_admin-local-only}}
    {{user: shadow_pub, password: shadow_pub-local-only, permissions: {{publish: {{allow: ["whales.v1.>"]}}, subscribe: {{allow: ["_INBOX.>"]}}}}}}
  ] }}
}}
"#,
            dir.path().join("data").display()
        ),
    )?;
    let url = format!("nats://127.0.0.1:{port}");
    let (owner, app) = pools()?;
    let db = owner.get().await?;
    assert_eq!(
        db.query_one("SELECT count(*) FROM whales.outbox", &[])
            .await?
            .get::<_, i64>(0),
        0
    );
    db.batch_execute(r#"BEGIN; INSERT INTO whales.subscriptions(id,owner,desired_revision) VALUES ('recovery-watch','alice',1); INSERT INTO whales.subscription_revisions(id,revision,spec) VALUES ('recovery-watch',1,'{"enabled":true,"venue":"bybit","market":"linear","symbols":["BTCUSDT"],"profile":"flow-1s-v1","events":["observation.flow_burst.v1"],"required_quality":"complete","max_age_ms":2000}'); UPDATE whales.subscriptions SET applied_revision=1 WHERE id='recovery-watch'; COMMIT;"#).await?;
    // Separate test consumer ownership and credentials; the producer cannot read receipts.
    let password = uuid::Uuid::new_v4().simple().to_string();
    let grant_connect: String = db.query_one(
        "SELECT format('GRANT CONNECT ON DATABASE %I TO whales_control_test', current_database())", &[],
    ).await?.get(0);
    db.batch_execute(&format!("
        CREATE ROLE whales_control_test LOGIN PASSWORD '{password}' NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION;
        {grant_connect};
        CREATE SCHEMA control_recovery;
        CREATE TABLE control_recovery.receipts(consumer text, source text, event_id text, payload bytea NOT NULL, PRIMARY KEY(consumer,source,event_id));
        CREATE TABLE control_recovery.effects(consumer text, source text, event_id text, expired boolean NOT NULL,
            PRIMARY KEY(consumer,source,event_id), FOREIGN KEY(consumer,source,event_id) REFERENCES control_recovery.receipts(consumer,source,event_id));
        GRANT USAGE ON SCHEMA control_recovery TO whales_control_test;
        GRANT INSERT,SELECT ON control_recovery.receipts,control_recovery.effects TO whales_control_test;
        ALTER ROLE whales_control_test SET statement_timeout = '5s';
    ")).await?;
    let mut control_config = Config::from_str(&std::env::var("WHALES_TEST_PG_DSN")?)?;
    control_config
        .user("whales_control_test")
        .password(password);
    let control = Pool::builder(Manager::new(control_config.clone(), NoTls))
        .max_size(2)
        .runtime(Runtime::Tokio1)
        .build()?;
    assert!(
        control
            .get()
            .await?
            .query("SELECT event_id FROM whales.outbox", &[])
            .await
            .is_err()
    );
    assert!(
        app.get()
            .await?
            .query("SELECT event_id FROM control_recovery.receipts", &[])
            .await
            .is_err()
    );
    let broker = start_broker(Path::new(&binary), &config, port).await?;
    for (user, name) in [
        ("op_admin", OPERATIONAL_STREAM),
        ("shadow_admin", SHADOW_STREAM),
    ] {
        context(&url, user)
            .await?
            .create_stream(stream::Config {
                name: name.into(),
                subjects: vec!["whales.v1.>".into()],
                storage: stream::StorageType::File,
                duplicate_window: Duration::from_secs(1),
                max_bytes: 16 * 1024 * 1024,
                ..Default::default()
            })
            .await?;
    }
    let offline_publisher = publisher(&url).await?;
    drop(broker);
    assert!(TcpStream::connect(("127.0.0.1", port)).is_err());

    let repository = PostgresRepository::new(app);
    let signal = signal_for_revision(1);
    proof_support::refresh(&db).await?;
    SaveHandler::new(&repository)
        .handle(SaveCommand {
            signal: signal.clone(),
        })
        .await?;
    assert!(
        PublishHandler::new(&repository, &offline_publisher)
            .handle(PublishCommand {
                mode: Mode::Live,
                limit: 1,
                now: at(1)
            })
            .await
            .is_err()
    );
    proof_support::refresh(&db).await?;
    let prepared = repository.prepare(signal.id(), at(2)).await?.unwrap();
    assert_eq!(prepared.event.published_at(), at(1));
    assert_eq!(
        repository.pending_ids(10).await?,
        vec![signal.id().to_owned()]
    );
    drop(offline_publisher);
    drop(repository);

    let _broker = start_broker(Path::new(&binary), &config, port).await?;
    proof_support::refresh(&db).await?;
    let status = Command::new(std::env::current_exe()?)
        .args([
            "--ignored",
            "--exact",
            "publisher_crash_after_ack",
            "--nocapture",
        ])
        .env("WHALES_TEST_RECOVERY_CHILD_URL", &url)
        .status()?;
    assert_eq!(status.code(), Some(86));
    let mut stream = context(&url, "op_admin")
        .await?
        .get_stream(OPERATIONAL_STREAM)
        .await?;
    assert_eq!(stream.info().await?.state.messages, 1);
    let first = stream.get_raw_message(1).await?;
    assert_eq!(Event::decode(&first.payload)?, prepared.event);
    let (_, app) = pools()?;
    let restarted = PostgresRepository::new(app);
    assert_eq!(
        restarted.pending_ids(10).await?,
        vec![signal.id().to_owned()]
    );
    consume_one(&url, &control, &prepared.event).await?;
    drop(control);
    tokio::time::sleep(Duration::from_millis(1500)).await;
    proof_support::refresh(&db).await?;
    assert_eq!(
        PublishHandler::new(&restarted, &publisher(&url).await?)
            .handle(PublishCommand {
                mode: Mode::Live,
                limit: 1,
                now: at(3600)
            })
            .await?,
        1
    );
    assert!(restarted.pending_ids(10).await?.is_empty());
    assert_eq!(stream.info().await?.state.messages, 2);
    let second = stream.get_raw_message(2).await?;
    assert_eq!(first.payload, second.payload);
    assert_eq!(
        first.headers.get(NATS_MESSAGE_ID),
        second.headers.get(NATS_MESSAGE_ID)
    );
    let new_control = Pool::builder(Manager::new(control_config, NoTls))
        .max_size(2)
        .runtime(Runtime::Tokio1)
        .build()?;
    consume_one(&url, &new_control, &prepared.event).await?;
    let mut durable = stream
        .get_consumer::<consumer::pull::Config>("control-recovery")
        .await?;
    assert_eq!(durable.info().await?.ack_floor.stream_sequence, 2);
    assert_eq!(durable.info().await?.num_ack_pending, 0);
    assert_eq!(
        db.query_one("SELECT count(*) FROM control_recovery.receipts", &[])
            .await?
            .get::<_, i64>(0),
        1
    );
    assert_eq!(
        db.query_one("SELECT count(*) FROM control_recovery.effects", &[])
            .await?
            .get::<_, i64>(0),
        1
    );
    assert!(
        db.query_one("SELECT expired FROM control_recovery.effects", &[])
            .await?
            .get::<_, bool>(0)
    );
    db.batch_execute("BEGIN; UPDATE whales.subscriptions SET desired_revision=2 WHERE id='recovery-watch'; INSERT INTO whales.subscription_revisions(id,revision,spec) SELECT id,2,spec FROM whales.subscription_revisions WHERE id='recovery-watch' AND revision=1; UPDATE whales.subscriptions SET applied_revision=2 WHERE id='recovery-watch'; COMMIT;").await?;
    let pending = signal_for_revision(2);
    proof_support::refresh(&db).await?;
    restarted.save_with_outbox(&pending).await?;
    db.batch_execute("BEGIN; UPDATE whales.subscriptions SET desired_revision=3 WHERE id='recovery-watch'; INSERT INTO whales.subscription_revisions(id,revision,spec) SELECT id,3,jsonb_set(spec,'{enabled}','false') FROM whales.subscription_revisions WHERE id='recovery-watch' AND revision=2; COMMIT;").await?;
    assert_eq!(
        PublishHandler::new(&restarted, &publisher(&url).await?)
            .handle(PublishCommand {
                mode: Mode::Live,
                limit: 10,
                now: at(1)
            })
            .await?,
        0
    );
    assert_eq!(stream.info().await?.state.messages, 2);
    assert!(restarted.pending_ids(10).await?.is_empty());
    assert_eq!(
        db.query_one(
            "SELECT suppression_reason FROM whales.outbox WHERE event_id=$1",
            &[&pending.id()]
        )
        .await?
        .get::<_, String>(0),
        "subscription_not_current"
    );
    Ok(())
}
