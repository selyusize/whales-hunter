use deadpool_postgres::{Manager, Pool, Runtime};
use std::str::FromStr;
use time::{Duration, OffsetDateTime};
use tokio_postgres::{Config, NoTls};
use whales::delivery::{
    Audience, Mode, Payload, PostgresRepository, Repository, RepositoryError, SaveCommand,
    SaveHandler, Signal,
};

fn at(seconds: i64) -> OffsetDateTime {
    OffsetDateTime::from_unix_timestamp(1_800_000_000 + seconds).unwrap()
}

fn signal(revision: u64, evidence: &str) -> Signal {
    let payload: Payload = serde_json::from_value(serde_json::json!({
        "type":"observation.flow_burst.v1",
        "data": {
            "subscription_id":"risk-watch", "applied_revision":revision, "profile":"flow-1s-v1",
            "baseline_id":"baseline-1", "episode_id":"episode-1", "venue":"bybit",
            "market":"linear", "symbol":"BTCUSDT", "window_ms":1000, "taker_side":"Buy",
            "buy_usdt":"2600000","sell_usdt":"200000","net_usdt":"2400000",
            "threshold_usdt":"2235934.2233","trade_count":184,"quality":"complete",
            "evidence_ref":evidence,"expires_at":(at(0)+Duration::seconds(2)).format(&time::format_description::well_known::Rfc3339).unwrap()
        }
    })).unwrap();
    Signal::new(
        Mode::Live,
        Audience::Operational,
        "trace-42".into(),
        at(0),
        at(1),
        payload,
    )
    .unwrap()
}

#[tokio::test]
#[ignore = "requires an explicitly configured disposable local Postgres database"]
async fn postgres_atomic_save_and_frozen_outbox() -> Result<(), Box<dyn std::error::Error>> {
    let config = Config::from_str(&std::env::var("WHALES_TEST_PG_DSN")?)?;
    let app_config = Config::from_str(&std::env::var("WHALES_TEST_PG_APP_DSN")?)?;
    for cfg in [&config, &app_config] {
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
        config.get_user(),
        Some("whales_owner" | "test_owner")
    ));
    assert_eq!(app_config.get_user(), Some("whales_app"));
    assert_eq!(app_config.get_dbname(), config.get_dbname());
    assert_eq!(app_config.get_ports(), config.get_ports());
    let pool = Pool::builder(Manager::new(config, NoTls))
        .max_size(4)
        .runtime(Runtime::Tokio1)
        .build()?;
    let client = pool.get().await?;
    client
        .batch_execute(include_str!("../migrations/001_observations.sql"))
        .await?;
    client.batch_execute("CREATE FUNCTION whales.test_reject_outbox() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'injected rollback'; END; $$; CREATE TRIGGER test_rollback BEFORE INSERT ON whales.outbox FOR EACH ROW EXECUTE FUNCTION whales.test_reject_outbox()").await?;
    let app_pool = Pool::builder(Manager::new(app_config, NoTls))
        .max_size(4)
        .runtime(Runtime::Tokio1)
        .build()?;
    let app = app_pool.get().await?;
    assert!(
        app.execute("DELETE FROM whales.observations WHERE false", &[])
            .await
            .is_err()
    );
    assert!(
        app.execute("UPDATE whales.outbox SET snapshot='{}' WHERE false", &[])
            .await
            .is_err()
    );
    drop(app);
    let repository = PostgresRepository::new(app_pool.clone());
    let first = signal(1, "segment/830-1060");
    assert!(
        SaveHandler::new(&repository)
            .handle(SaveCommand {
                signal: first.clone()
            })
            .await
            .is_err()
    );
    let count: i64 = client
        .query_one("SELECT count(*) FROM whales.observations", &[])
        .await?
        .get(0);
    assert_eq!(count, 0);
    client.batch_execute("DROP TRIGGER test_rollback ON whales.outbox; DROP FUNCTION whales.test_reject_outbox()").await?;
    let save = SaveHandler::new(&repository);
    let (a, b) = tokio::join!(
        save.handle(SaveCommand {
            signal: first.clone()
        }),
        save.handle(SaveCommand {
            signal: first.clone()
        })
    );
    a?;
    b?;
    save.handle(SaveCommand {
        signal: signal(2, "segment/830-1060"),
    })
    .await?;
    assert_eq!(
        client
            .query_one("SELECT count(*) FROM whales.observations", &[])
            .await?
            .get::<_, i64>(0),
        1
    );
    assert_eq!(repository.pending_ids(10).await?.len(), 2);
    assert!(matches!(
        repository.save_with_outbox(&signal(3, "conflicting")).await,
        Err(RepositoryError::Conflict)
    ));
    assert!(repository.mark_sent(first.id()).await.is_err());
    let first_attempt = at(1) + Duration::nanoseconds(123);
    let a = repository
        .prepare(first.id(), first_attempt)
        .await?
        .unwrap();
    let app = app_pool.get().await?;
    assert!(
        app.execute(
            "UPDATE whales.outbox SET prepared_payload='\\x00'::bytea WHERE event_id=$1",
            &[&first.id()]
        )
        .await
        .is_err()
    );
    drop(app);
    let restarted = PostgresRepository::new(app_pool.clone());
    let b = restarted.prepare(first.id(), at(3600)).await?.unwrap();
    assert_eq!(a, b);
    assert_eq!(b.event.published_at(), first_attempt);
    assert!(b.event.expired_at(at(3600)));
    restarted.mark_sent(first.id()).await?;
    restarted.mark_sent(first.id()).await?;
    assert!(restarted.prepare(first.id(), at(3601)).await?.is_none());
    assert_eq!(restarted.pending_ids(10).await?.len(), 1);
    Ok(())
}
