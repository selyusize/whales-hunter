use deadpool_postgres::{Manager, Pool, Runtime};
use serde_json::json;
use std::str::FromStr;
use tokio_postgres::{Config, NoTls};
use whales::subscriptions::{
    Command, Declaration, DemandFetcher, Error, GetFetcher, GetQuery,
    PostgresSubscriptionRepository, Principal, PutRequest, Repository, SetHandler, SnapshotFetcher,
    SubscriptionDto,
};

fn pool(config: Config) -> Pool {
    Pool::builder(Manager::new(config, NoTls))
        .max_size(8)
        .runtime(Runtime::Tokio1)
        .build()
        .unwrap()
}

fn command(owner: &str, id: &str, revision: u64, symbols: &[&str], enabled: bool) -> Command {
    let request: PutRequest = serde_json::from_value(json!({
        "expected_revision": revision,
        "spec": {
            "enabled": enabled, "venue": "bybit", "market": "linear",
            "symbols": symbols, "profile": "flow-1s-v1",
            "events": ["observation.flow_burst.v1", "observation.stream_status.v1"],
            "required_quality": "complete", "max_age_ms": 2000
        }
    }))
    .unwrap();
    Command {
        principal: Principal::new(owner.into(), false).unwrap(),
        id: id.into(),
        expected_revision: request.expected_revision,
        spec: request.spec,
    }
}

fn query(owner: &str, id: &str, revision: Option<u64>) -> GetQuery {
    GetQuery {
        principal: Principal::new(owner.into(), false).unwrap(),
        id: id.into(),
        revision,
    }
}

#[tokio::test]
#[ignore = "requires fresh explicitly configured disposable local Postgres database"]
async fn postgres_subscription_history_cas_and_permissions()
-> Result<(), Box<dyn std::error::Error>> {
    let owner_config = Config::from_str(&std::env::var("WHALES_TEST_PG_DSN")?)?;
    let app_config = Config::from_str(&std::env::var("WHALES_TEST_PG_APP_DSN")?)?;
    for cfg in [&owner_config, &app_config] {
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
        owner_config.get_user(),
        Some("whales_owner" | "test_owner")
    ));
    assert_eq!(app_config.get_user(), Some("whales_app"));
    assert_eq!(app_config.get_dbname(), owner_config.get_dbname());
    assert_eq!(app_config.get_ports(), owner_config.get_ports());
    let owner = pool(owner_config);
    let db = owner.get().await?;
    // Applies to a new volume or an old 001 volume with an existing application role.
    db.batch_execute(include_str!("../migrations/002_subscriptions.sql"))
        .await?;
    db.batch_execute(include_str!("../migrations/002_subscriptions.sql"))
        .await?;
    assert_eq!(
        db.query_one("SELECT count(*) FROM whales.subscriptions", &[])
            .await?
            .get::<_, i64>(0),
        0
    );
    let app = pool(app_config.clone());
    let repository = PostgresSubscriptionRepository::new(app.clone());
    let h = SetHandler::new(&repository);
    db.batch_execute("CREATE FUNCTION whales.test_reject_revision() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'injected revision failure'; END; $$; CREATE TRIGGER test_revision_rollback BEFORE INSERT ON whales.subscription_revisions FOR EACH ROW EXECUTE FUNCTION whales.test_reject_revision()").await?;
    assert!(
        h.handle(command("alice", "pg-risk", 0, &["BTCUSDT"], true))
            .await
            .is_err()
    );
    assert!(repository.current("pg-risk").await?.is_none());
    db.batch_execute("DROP TRIGGER test_revision_rollback ON whales.subscription_revisions")
        .await?;

    let (a, b) = tokio::join!(
        h.handle(command(
            "alice",
            "pg-risk",
            0,
            &["ETHUSDT", "BTCUSDT"],
            true
        )),
        h.handle(command(
            "alice",
            "pg-risk",
            0,
            &["btcusdt", "ETHUSDT", "BTCUSDT"],
            true
        ))
    );
    let first = a?;
    assert_eq!(first, b?);
    assert_eq!(first.desired_revision, 1);
    assert_eq!(first.applied_revision, None);
    assert!(matches!(
        h.handle(command("bob", "pg-risk", 0, &["BTCUSDT", "ETHUSDT"], true))
            .await,
        Err(Error::Forbidden)
    ));
    assert!(matches!(
        GetFetcher::new(&repository)
            .fetch(query("bob", "pg-risk", Some(1)))
            .await,
        Err(Error::Forbidden)
    ));

    db.batch_execute("CREATE TRIGGER test_revision_rollback BEFORE INSERT ON whales.subscription_revisions FOR EACH ROW EXECUTE FUNCTION whales.test_reject_revision()").await?;
    assert!(
        h.handle(command("alice", "pg-risk", 1, &["BTCUSDT"], true))
            .await
            .is_err()
    );
    assert_eq!(
        GetFetcher::new(&repository)
            .fetch(query("alice", "pg-risk", None))
            .await?,
        first
    );
    assert!(repository.revision("pg-risk", 2).await?.is_none());
    db.batch_execute("DROP TRIGGER test_revision_rollback ON whales.subscription_revisions; DROP FUNCTION whales.test_reject_revision()").await?;

    let (a, b) = tokio::join!(
        h.handle(command("alice", "pg-risk", 1, &["BTCUSDT"], true)),
        h.handle(command("alice", "pg-risk", 1, &["ETHUSDT"], true))
    );
    assert!(matches!(
        (&a, &b),
        (Ok(_), Err(Error::Conflict)) | (Err(Error::Conflict), Ok(_))
    ));
    assert_eq!(
        db.query_one(
            "SELECT count(*) FROM whales.subscription_revisions WHERE id='pg-risk'",
            &[]
        )
        .await?
        .get::<_, i64>(0),
        2
    );
    drop(repository);
    let restarted = PostgresSubscriptionRepository::new(pool(app_config));
    assert_eq!(
        GetFetcher::new(&restarted)
            .fetch(query("alice", "pg-risk", Some(1)))
            .await?,
        first
    );
    let current = GetFetcher::new(&restarted)
        .fetch(query("alice", "pg-risk", None))
        .await?;
    assert_eq!(current.desired_revision, 2);
    let symbol = current.spec.symbols[0].as_str();
    SetHandler::new(&restarted)
        .handle(command("bob", "pg-second", 0, &[symbol], true))
        .await?;
    assert_eq!(DemandFetcher::new(&restarted).fetch().await?.len(), 1);
    SetHandler::new(&restarted)
        .handle(command("alice", "pg-risk", 2, &[symbol], false))
        .await?;
    assert_eq!(DemandFetcher::new(&restarted).fetch().await?.len(), 1);
    SetHandler::new(&restarted)
        .handle(command("bob", "pg-second", 1, &[symbol], false))
        .await?;
    assert!(DemandFetcher::new(&restarted).fetch().await?.is_empty());
    let snapshot: Vec<SubscriptionDto> = SnapshotFetcher::new(&restarted)
        .fetch()
        .await?
        .into_iter()
        .map(Into::into)
        .collect();
    assert_eq!(snapshot.len(), 2);
    assert_eq!(snapshot[0].id, "pg-risk");
    assert_eq!(snapshot[0].desired_revision, 3);
    assert_eq!(snapshot[1].id, "pg-second");
    assert_eq!(snapshot[1].desired_revision, 2);
    assert!(
        snapshot
            .iter()
            .all(|d| !d.spec.enabled && d.applied_revision.is_none())
    );

    let mut app_db = app.get().await?;
    let tx = app_db.transaction().await?;
    assert_eq!(
        tx.execute(
            "UPDATE whales.subscriptions SET desired_revision=4 WHERE id='pg-risk'",
            &[]
        )
        .await?,
        1
    );
    assert!(
        tx.execute(
            "UPDATE whales.subscriptions SET desired_revision=5 WHERE id='pg-risk'",
            &[]
        )
        .await
        .is_err()
    );
    tx.rollback().await?;
    assert_eq!(
        GetFetcher::new(&restarted)
            .fetch(query("alice", "pg-risk", None))
            .await?
            .desired_revision,
        3
    );
    for sql in [
        "UPDATE whales.subscriptions SET owner='bob' WHERE id='pg-risk'",
        "INSERT INTO whales.subscriptions(id,owner,desired_revision,applied_revision) VALUES ('fake-applied','alice',1,1)",
        "UPDATE whales.subscriptions SET applied_revision=1 WHERE id='pg-risk'",
        "UPDATE whales.subscriptions SET desired_revision=10 WHERE id='pg-risk'",
        "UPDATE whales.subscriptions SET desired_revision=4 WHERE id='pg-risk'",
        "DELETE FROM whales.subscriptions WHERE id='pg-risk'",
        "UPDATE whales.subscription_revisions SET spec='{}' WHERE id='pg-risk'",
        "DELETE FROM whales.subscription_revisions WHERE id='pg-risk'",
        "INSERT INTO whales.subscription_revisions(id,revision,spec) VALUES ('pg-risk',50,'{}')",
    ] {
        assert!(app_db.execute(sql, &[]).await.is_err(), "{sql}");
    }
    assert_eq!(
        GetFetcher::new(&restarted)
            .fetch(query("alice", "pg-risk", Some(1)))
            .await?,
        first
    );
    for sql in [
        "UPDATE whales.subscriptions SET owner='bob' WHERE id='pg-risk'",
        "UPDATE whales.subscription_revisions SET spec='{}' WHERE id='pg-risk'",
        "DELETE FROM whales.subscription_revisions WHERE id='pg-risk'",
        "UPDATE whales.subscriptions SET applied_revision=50 WHERE id='pg-risk'",
    ] {
        assert!(db.execute(sql, &[]).await.is_err(), "{sql}");
    }
    // Administrative fixture of an actually recorded applied revision; not a runtime application.
    db.execute(
        "UPDATE whales.subscriptions SET applied_revision=2 WHERE id='pg-risk'",
        &[],
    )
    .await?;
    let state = GetFetcher::new(&restarted)
        .fetch(query("alice", "pg-risk", None))
        .await?;
    assert_eq!(
        (state.desired_revision, state.applied_revision),
        (3, Some(2))
    );
    assert_eq!(
        GetFetcher::new(&restarted)
            .fetch(query("alice", "pg-risk", Some(1)))
            .await?,
        first
    );
    let updated = SetHandler::new(&restarted)
        .handle(command("alice", "pg-risk", 3, &[symbol], true))
        .await?;
    assert_eq!(
        (updated.desired_revision, updated.applied_revision),
        (4, Some(2))
    );
    let old = restarted.current("pg-risk").await?.unwrap();
    let stale = Declaration::next(
        Some(&old),
        &Principal::new("alice".into(), false)?,
        "pg-risk",
        4,
        command("alice", "pg-risk", 4, &[symbol], false).spec,
    )?;
    db.execute(
        "UPDATE whales.subscriptions SET applied_revision=4 WHERE id='pg-risk'",
        &[],
    )
    .await?;
    assert!(!restarted.compare_and_set(4, &stale).await?);
    let known = GetFetcher::new(&restarted)
        .fetch(query("alice", "pg-risk", None))
        .await?;
    assert_eq!(known.applied_revision, Some(4));
    assert_eq!(known.instruments[0].state, "unknown");
    assert_eq!(known.instruments[0].last_successful_frame, None);
    assert_eq!(
        known.instruments[0].reason,
        Some("instrument_state_unavailable")
    );
    assert!(
        db.execute(
            "UPDATE whales.subscriptions SET applied_revision=2 WHERE id='pg-risk'",
            &[]
        )
        .await
        .is_err()
    );
    let handler = SetHandler::new(&restarted);
    let (a, b) = tokio::join!(
        handler.handle(command("alice", "pg-owner-race", 0, &["BTCUSDT"], false)),
        handler.handle(command("bob", "pg-owner-race", 0, &["BTCUSDT"], false))
    );
    assert!(matches!(
        (&a, &b),
        (Ok(_), Err(Error::Forbidden)) | (Err(Error::Forbidden), Ok(_))
    ));
    assert!(restarted.current("pg-missing").await?.is_none());
    let mut missing_db = Config::from_str(&std::env::var("WHALES_TEST_PG_APP_DSN")?)?;
    missing_db.dbname("whales_test_absent_dependency");
    assert!(matches!(
        PostgresSubscriptionRepository::new(pool(missing_db))
            .current("pg-risk")
            .await,
        Err(Error::Unavailable(_))
    ));

    // The internal controller role alone can confirm a current revision, after
    // receiving both transport and calculation acknowledgements.
    use std::collections::{BTreeSet, HashMap};
    use whales::{
        InstrumentKey, MarketKind, MarketVenue,
        subscriptions::{
            Application, ConfirmRepository, EventType, Operation, PostgresApplicationRepository,
        },
    };
    db.batch_execute("CREATE ROLE whales_apply LOGIN PASSWORD 'local-apply' NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION").await?;
    db.batch_execute(include_str!(
        "../migrations/004_subscription_application.sql"
    ))
    .await?;
    db.batch_execute(include_str!(
        "../migrations/004_subscription_application.sql"
    ))
    .await?;
    let mut apply_config = Config::from_str(&std::env::var("WHALES_TEST_PG_APP_DSN")?)?;
    apply_config.user("whales_apply").password("local-apply");
    let apply_pool = pool(apply_config);
    let apply_db = apply_pool.get().await?;
    let application_repo = PostgresApplicationRepository::new(apply_pool.clone());
    let mut create = command("alice", "pg-live", 0, &["BTCUSDT"], true);
    create.spec = serde_json::from_value(json!({
        "enabled": true, "venue":"coinbase","market":"spot","symbols":["BTC-USD"],
        "profile":"flow-1s-v1","events":["observation.flow_burst.v1","observation.stream_status.v1"],
        "required_quality":"complete","max_age_ms":2000
    }))?;
    let created = SetHandler::new(&restarted).handle(create).await?;
    let mut runtime = Application::new(HashMap::from([(
        (
            InstrumentKey {
                venue: MarketVenue::Coinbase,
                market: MarketKind::Spot,
                symbol: "BTC-USD".into(),
            },
            "flow-1s-v1".into(),
        ),
        BTreeSet::from([EventType::FlowBurst, EventType::StreamStatus]),
    )]));
    runtime.begin_session(MarketVenue::Coinbase, uuid::Uuid::new_v4());
    let fetcher = SnapshotFetcher::new(&application_repo);
    let snapshot = fetcher.fetch().await?;
    let request = runtime.reconcile(&snapshot)?.remove(0);
    assert_eq!(request.operation, Operation::Subscribe);
    assert!(runtime.confirmation("pg-live").is_none());
    assert!(runtime.acknowledge(&request, true));
    let profile = runtime.reconcile(&snapshot)?.remove(0);
    assert_eq!(
        profile.operation,
        Operation::StartProfile("flow-1s-v1".into())
    );
    assert!(runtime.confirmation("pg-live").is_none());
    assert!(runtime.acknowledge(&profile, true));
    assert_eq!(
        GetFetcher::new(&restarted)
            .fetch(query("alice", "pg-live", None))
            .await?
            .applied_revision,
        None
    );
    assert!(
        application_repo
            .confirm(runtime.confirmation("pg-live").unwrap())
            .await?
    );
    assert!(
        application_repo
            .confirm(runtime.confirmation("pg-live").unwrap())
            .await?
    );
    assert_eq!(
        GetFetcher::new(&restarted)
            .fetch(query("alice", "pg-live", None))
            .await?
            .applied_revision,
        Some(1)
    );
    for sql in [
        "UPDATE whales.subscriptions SET desired_revision=2 WHERE id='pg-live'",
        "UPDATE whales.subscriptions SET applied_revision=1 WHERE id='pg-live'",
        "DELETE FROM whales.subscription_revisions WHERE id='pg-live'",
        "SELECT * FROM whales.observations",
    ] {
        assert!(apply_db.simple_query(sql).await.is_err(), "{sql}");
    }
    assert!(
        app_db
            .simple_query("SELECT whales.confirm_current_subscription_revision('pg-live',1)")
            .await
            .is_err()
    );
    let mut disabled = created.spec.clone();
    disabled.enabled = false;
    let off = SetHandler::new(&restarted)
        .handle(Command {
            principal: Principal::new("alice".into(), false)?,
            id: "pg-live".into(),
            expected_revision: 1,
            spec: disabled,
        })
        .await?;
    assert_eq!(off.applied_revision, Some(1));
    assert!(
        !application_repo
            .confirm(runtime.confirmation("pg-live").unwrap())
            .await?
    );
    let snapshot = fetcher.fetch().await?;
    let stop = runtime.reconcile(&snapshot)?.remove(0);
    assert_eq!(stop.operation, Operation::StopProfile("flow-1s-v1".into()));
    assert!(runtime.confirmation("pg-live").is_none());
    assert!(runtime.acknowledge(&stop, true));
    let unsub = runtime.reconcile(&snapshot)?.remove(0);
    assert_eq!(unsub.operation, Operation::Unsubscribe);
    assert!(runtime.confirmation("pg-live").is_none());
    assert!(runtime.acknowledge(&unsub, true));
    assert!(
        application_repo
            .confirm(runtime.confirmation("pg-live").unwrap())
            .await?
    );
    let applied = GetFetcher::new(&restarted)
        .fetch(query("alice", "pg-live", None))
        .await?;
    assert_eq!(
        (applied.desired_revision, applied.applied_revision),
        (2, Some(2))
    );
    assert_eq!(applied.instruments[0].state, "disabled");
    assert_eq!(
        GetFetcher::new(&restarted)
            .fetch(query("alice", "pg-live", Some(1)))
            .await?,
        created
    );

    // Corrupt committed JSON is distinguished from absence and a dependency connection error.
    db.batch_execute("BEGIN; INSERT INTO whales.subscriptions(id,owner,desired_revision) VALUES ('pg-corrupt','alice',1); INSERT INTO whales.subscription_revisions(id,revision,spec) VALUES ('pg-corrupt',1,'{}'); COMMIT;").await?;
    assert!(matches!(
        restarted.current("pg-corrupt").await,
        Err(Error::Corrupt(_))
    ));
    assert!(matches!(restarted.active().await, Err(Error::Corrupt(_))));
    assert!(matches!(
        SnapshotFetcher::new(&restarted).fetch().await,
        Err(Error::Corrupt(_))
    ));
    let privileges: bool = app_db.query_one(
        "SELECT has_table_privilege(current_user,'whales.observations','INSERT') AND has_column_privilege(current_user,'whales.outbox','sent_at','UPDATE') AND NOT has_table_privilege(current_user,'whales.outbox','DELETE')", &[]
    ).await?.get(0);
    assert!(privileges);

    Ok(())
}
