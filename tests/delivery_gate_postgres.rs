mod proof_support;
use deadpool_postgres::{Manager, Pool, Runtime};
use serde_json::json;
use std::{collections::BTreeMap, str::FromStr};
use time::{Duration, OffsetDateTime};
use tokio_postgres::{Config, NoTls, config::Host};
use whales::delivery::{
    Audience, Channel, DataQuality, Explanation, HistoricalSource, Market, Mode, Payload,
    PostgresRepository, Repository, RepositoryError, Signal,
};

fn at(ms: i64) -> OffsetDateTime {
    OffsetDateTime::from_unix_timestamp_nanos(
        1_700_000_000_000_000_000 + i128::from(ms) * 1_000_000,
    )
    .unwrap()
}

fn signal(revision: u64, ms: i64, quality: &str, with_context: bool) -> Signal {
    signal_with_source(
        revision,
        ms,
        quality,
        with_context,
        DataQuality::Complete,
        Some(at(ms + 100)),
    )
}

fn signal_with_source(
    revision: u64,
    ms: i64,
    quality: &str,
    with_context: bool,
    source_quality: DataQuality,
    frame: Option<OffsetDateTime>,
) -> Signal {
    let payload: Payload = serde_json::from_value(json!({"type":"observation.flow_burst.v1","data":{
        "subscription_id":"gate","applied_revision":revision,"profile":"flow","baseline_id":"b","episode_id":"e","venue":"bybit","market":"linear","symbol":"BTCUSDT","window_ms":1000,"taker_side":"Buy","buy_usdt":"20","sell_usdt":"2","net_usdt":"18","threshold_usdt":"10","trade_count":2,"quality":quality,"evidence_ref":"segment/1-2","expires_at":(at(ms)+Duration::seconds(1)).format(&time::format_description::well_known::Rfc3339).unwrap()
    }})).unwrap();
    let s = Signal::new(
        Mode::Live,
        Audience::Operational,
        "trace".into(),
        at(ms),
        at(ms + 100),
        payload,
    )
    .unwrap();
    if !with_context {
        return s;
    }
    s.with_explanation(Explanation {
        calculation_parameters: BTreeMap::from([("window_ms".into(), "1000".into())]),
        source_states: vec![HistoricalSource {
            venue: whales::MarketVenue::Bybit,
            market: Market::Linear,
            symbol: "BTCUSDT".into(),
            channel: Channel::Trades,
            quality: source_quality,
            last_successful_frame: frame,
            reason: None,
        }],
    })
    .unwrap()
}

#[tokio::test]
#[ignore = "requires fresh migrated disposable loopback Postgres"]
async fn current_revision_quality_and_expiry_gate() -> Result<(), Box<dyn std::error::Error>> {
    let owner = Config::from_str(&std::env::var("WHALES_TEST_PG_DSN")?)?;
    let app = Config::from_str(&std::env::var("WHALES_TEST_PG_APP_DSN")?)?;
    for cfg in [&owner, &app] {
        assert!(
            cfg.get_dbname()
                .is_some_and(|db| db.starts_with("whales_test_"))
        );
        assert!(matches!(cfg.get_hosts(),[Host::Tcp(s)] if s=="127.0.0.1"));
        assert!(cfg.get_hostaddrs().is_empty());
        assert_eq!(cfg.get_ports().len(), 1);
    }
    assert!(matches!(
        owner.get_user(),
        Some("test_owner" | "whales_owner")
    ));
    assert_eq!(app.get_user(), Some("whales_app"));
    assert_eq!(owner.get_dbname(), app.get_dbname());
    assert_eq!(owner.get_ports(), app.get_ports());
    let pool = |cfg| {
        Pool::builder(Manager::new(cfg, NoTls))
            .max_size(4)
            .runtime(Runtime::Tokio1)
            .build()
            .unwrap()
    };
    let owner_pool = pool(owner);
    let mut db = owner_pool.get().await?;
    let app_pool = pool(app);
    let repository = PostgresRepository::new(app_pool.clone());
    let spec = json!({"enabled":true,"venue":"bybit","market":"linear","symbols":["BTCUSDT"],"profile":"flow","events":["observation.flow_burst.v1","observation.stream_status.v1"],"required_quality":"complete","max_age_ms":1000});
    let tx = db.transaction().await?;
    tx.execute(
        "INSERT INTO whales.subscriptions(id,owner,desired_revision) VALUES ('gate','alice',1)",
        &[],
    )
    .await?;
    tx.execute(
        "INSERT INTO whales.subscription_revisions(id,revision,spec) VALUES ('gate',1,$1)",
        &[&spec],
    )
    .await?;
    tx.commit().await?;
    db.batch_execute(include_str!("../migrations/005_delivery_gate.sql"))
        .await?;
    db.batch_execute(include_str!("../migrations/005_delivery_gate.sql"))
        .await?;
    let first = signal(1, 0, "complete", true);
    assert!(
        matches!(
            repository.save_with_outbox(&first).await,
            Err(RepositoryError::Rejected(_))
        ),
        "unapplied declaration accepted"
    );
    db.execute(
        "UPDATE whales.subscriptions SET applied_revision=1 WHERE id='gate'",
        &[],
    )
    .await?;
    assert!(matches!(
        repository
            .save_with_outbox(&signal(1, 10, "degraded", true))
            .await,
        Err(RepositoryError::Rejected("quality"))
    ));
    assert!(matches!(
        repository
            .save_with_outbox(&signal(1, 20, "complete", false))
            .await,
        Err(RepositoryError::Rejected("context_missing"))
    ));
    assert!(matches!(
        repository
            .save_with_outbox(&signal(2, 30, "complete", true))
            .await,
        Err(RepositoryError::Rejected("subscription_not_current"))
    ));
    assert_eq!(
        db.query_one("SELECT count(*) FROM whales.outbox", &[])
            .await?
            .get::<_, i64>(0),
        0
    );
    for s in [
        signal_with_source(1, 45, "complete", true, DataQuality::Gap, None),
        signal_with_source(
            1,
            50,
            "complete",
            true,
            DataQuality::Complete,
            Some(at(-2000)),
        ),
    ] {
        assert!(matches!(
            repository.save_with_outbox(&s).await,
            Err(RepositoryError::Rejected("source_quality"))
        ));
    }
    let status_payload: Payload = serde_json::from_value(
        json!({"type":"observation.stream_status.v1","data":{
            "subscription_id":"gate","applied_revision":1,"profile":"flow","venue":"bybit","market":"linear","symbol":"BTCUSDT","expires_at":at(1100).format(&time::format_description::well_known::Rfc3339)?,"quality":"gap","channel":"trades","session_id":proof_support::generation().session.to_string(),"last_received_at":null,"reason":"disconnect"
        }}),
    )?;
    let mut overlong = serde_json::to_value(&status_payload)?;
    overlong["data"]["expires_at"] =
        json!(at(1101).format(&time::format_description::well_known::Rfc3339)?);
    let status = Signal::new(
        Mode::Live,
        Audience::Operational,
        "trace".into(),
        at(100),
        at(110),
        status_payload,
    )?
    .with_explanation(Explanation {
        calculation_parameters: BTreeMap::from([("profile".into(), "flow".into())]),
        source_states: vec![HistoricalSource {
            venue: whales::MarketVenue::Bybit,
            market: Market::Linear,
            symbol: "BTCUSDT".into(),
            channel: Channel::Trades,
            quality: DataQuality::Gap,
            last_successful_frame: None,
            reason: Some("disconnect".into()),
        }],
    })?;
    let too_long = Signal::new(
        Mode::Live,
        Audience::Operational,
        "trace".into(),
        at(100),
        at(110),
        serde_json::from_value(overlong)?,
    )?
    .with_explanation(status.explanation().unwrap().clone())?;
    assert!(matches!(
        repository.save_with_outbox(&too_long).await,
        Err(RepositoryError::Rejected("expiry_exceeds_max_age"))
    ));
    assert!(
        matches!(
            repository.save_with_outbox(&first).await,
            Err(RepositoryError::Rejected("source_generation_missing"))
        ),
        "unbound source generation accepted"
    );
    let first = proof_support::bound(first);
    assert!(matches!(
        repository.save_with_outbox(&first).await,
        Err(RepositoryError::Rejected("source_watermark_missing"))
    ));
    proof_support::refresh(&db).await?;
    let status = proof_support::bound(status);
    db.execute(
        "UPDATE whales.runtime_watermark SET rows=jsonb_set(rows,'{0,state}','\"stale\"')",
        &[],
    )
    .await?;
    repository.save_with_outbox(&status).await?;
    assert!(repository.prepare(status.id(), at(120)).await?.is_some());
    repository.mark_sent(status.id()).await?;
    assert!(matches!(
        repository.save_with_outbox(&first).await,
        Err(RepositoryError::Rejected("source_not_ready"))
    ));
    proof_support::refresh(&db).await?;
    let wrong = signal(1, 60, "complete", true).with_source_generation(
        whales::delivery::SourceGeneration {
            activation: uuid::Uuid::new_v4(),
            ..proof_support::generation()
        },
    )?;
    assert!(matches!(
        repository.save_with_outbox(&wrong).await,
        Err(RepositoryError::Rejected("source_generation_mismatch"))
    ));
    db.execute("UPDATE whales.runtime_watermark SET rows=jsonb_set(rows,'{0,last_successful_frame}','\"2023-01-01T00:00:00Z\"')",&[]).await?;
    assert!(matches!(
        repository.save_with_outbox(&first).await,
        Err(RepositoryError::Rejected("source_watermark_stale"))
    ));
    proof_support::refresh(&db).await?;
    repository.save_with_outbox(&first).await?;
    repository.save_with_outbox(&first).await?;
    let frozen = repository.prepare(first.id(), at(200)).await?.unwrap();
    assert_eq!(
        repository.prepare(first.id(), at(5000)).await?.unwrap(),
        frozen
    );
    assert!(frozen.event.expired_at(at(5000)));
    let payload = serde_json::to_value(signal(1, 500, "complete", false).event_at(at(600))?)?;
    let payload: Payload =
        serde_json::from_value(json!({"type":payload["type"],"data":payload["data"]}))?;
    let received = at(400) + Duration::nanoseconds(123456);
    let decision = at(1250) + Duration::nanoseconds(123456);
    let early = Signal::new(
        Mode::Live,
        Audience::Operational,
        "trace".into(),
        at(500),
        received,
        payload.clone(),
    )?;
    let explanation = Explanation {
        calculation_parameters: BTreeMap::from([("window_ms".into(), "1000".into())]),
        source_states: vec![HistoricalSource {
            venue: whales::MarketVenue::Bybit,
            market: Market::Linear,
            symbol: "BTCUSDT".into(),
            channel: Channel::Trades,
            quality: DataQuality::Complete,
            last_successful_frame: Some(at(700)),
            reason: None,
        }],
    };
    let mut before_boundary = explanation.clone();
    before_boundary.source_states[0].last_successful_frame = Some(received);
    let missing_decision = proof_support::bound(early.clone().with_explanation(before_boundary)?);
    assert!(matches!(
        repository.save_with_outbox(&missing_decision).await,
        Err(RepositoryError::Rejected("clock"))
    ));
    let timed = proof_support::bound(
        early
            .clone()
            .with_decision_available_at(decision)?
            .with_explanation(explanation.clone())?,
    );
    repository.save_with_outbox(&timed).await?;
    repository.save_with_outbox(&timed).await?;
    assert!(matches!(
        repository
            .prepare(timed.id(), decision - Duration::nanoseconds(1))
            .await,
        Err(RepositoryError::Rejected("published_at"))
    ));
    let prepared = repository.prepare(timed.id(), at(1300)).await?.unwrap();
    let wire = serde_json::to_value(&prepared.event)?;
    assert_eq!(
        wire["received_at"],
        received.format(&time::format_description::well_known::Rfc3339)?
    );
    assert_eq!(
        wire["occurred_at"],
        at(500).format(&time::format_description::well_known::Rfc3339)?
    );
    assert_eq!(
        wire["published_at"],
        at(1300).format(&time::format_description::well_known::Rfc3339)?
    );
    assert_eq!(
        repository.prepare(timed.id(), at(5000)).await?.unwrap(),
        prepared
    );
    let body: serde_json::Value = db
        .query_one(
            "SELECT body FROM whales.observations WHERE id=$1",
            &[&timed.observation_id()],
        )
        .await?
        .get(0);
    assert_eq!(
        body["decision_available_at"],
        decision.format(&time::format_description::well_known::Rfc3339)?
    );
    let altered = proof_support::bound(
        early
            .clone()
            .with_decision_available_at(decision + Duration::nanoseconds(1))?
            .with_explanation(explanation.clone())?,
    );
    assert_eq!(altered.observation_id(), timed.observation_id());
    assert!(matches!(
        repository.save_with_outbox(&altered).await,
        Err(RepositoryError::Conflict)
    ));
    let expired = proof_support::bound(
        early
            .with_decision_available_at(at(1500))?
            .with_explanation(explanation)?,
    );
    assert!(matches!(
        repository.save_with_outbox(&expired).await,
        Err(RepositoryError::Rejected("stale"))
    ));
    repository.mark_sent(timed.id()).await?;

    let old = proof_support::bound(signal(1, 1000, "complete", true));
    repository.save_with_outbox(&old).await?;
    assert!(repository.prepare(old.id(), at(2001)).await?.is_none());
    let row = db
        .query_one(
            "SELECT suppression_reason,prepared_payload FROM whales.outbox WHERE event_id=$1",
            &[&old.id()],
        )
        .await?;
    assert_eq!(row.get::<_, Option<String>>(0).as_deref(), Some("stale"));
    assert!(row.get::<_, Option<Vec<u8>>>(1).is_none());
    let pending = proof_support::bound(signal(1, 2000, "complete", true));
    repository.save_with_outbox(&pending).await?;

    for proof in [
        whales::delivery::SourceGeneration {
            session: uuid::Uuid::new_v4(),
            ..proof_support::generation()
        },
        whales::delivery::SourceGeneration {
            generation: uuid::Uuid::new_v4(),
            ..proof_support::generation()
        },
    ] {
        let wrong = signal(1, 2400, "complete", true).with_source_generation(proof)?;
        assert!(matches!(
            repository.save_with_outbox(&wrong).await,
            Err(RepositoryError::Rejected("source_generation_mismatch"))
        ));
    }
    let frozen_old = proof_support::bound(signal(1, 2450, "complete", true));
    repository.save_with_outbox(&frozen_old).await?;
    let frozen_payload = repository
        .prepare(frozen_old.id(), at(2550))
        .await?
        .unwrap();
    let replaced = proof_support::bound(signal(1, 2500, "complete", true));
    repository.save_with_outbox(&replaced).await?;
    db.execute("UPDATE whales.runtime_watermark SET rows=jsonb_set(rows,'{0,generation}',to_jsonb($1::text))",&[&uuid::Uuid::new_v4().to_string()]).await?;
    assert!(repository.prepare(replaced.id(), at(2600)).await?.is_none());
    assert!(
        repository
            .prepare(frozen_old.id(), at(2600))
            .await?
            .is_none()
    );
    let suppressed = db
        .query_one(
            "SELECT suppression_reason,prepared_payload FROM whales.outbox WHERE event_id=$1",
            &[&frozen_old.id()],
        )
        .await?;
    assert_eq!(suppressed.get::<_, String>(0), "source_generation_mismatch");
    assert_eq!(
        suppressed.get::<_, Vec<u8>>(1),
        serde_json::to_vec(&frozen_payload.event)?
    );

    assert_eq!(
        db.query_one(
            "SELECT suppression_reason FROM whales.outbox WHERE event_id=$1",
            &[&replaced.id()]
        )
        .await?
        .get::<_, String>(0),
        "source_generation_mismatch"
    );
    proof_support::refresh(&db).await?;
    assert!(repository.prepare(replaced.id(), at(2600)).await?.is_none());
    let expired = proof_support::bound(signal(1, 2700, "complete", true));
    repository.save_with_outbox(&expired).await?;
    db.execute(
        "UPDATE whales.runtime_watermark SET lease_until=clock_timestamp()-interval '1 second'",
        &[],
    )
    .await?;
    assert!(repository.prepare(expired.id(), at(2800)).await?.is_none());
    assert_eq!(
        db.query_one(
            "SELECT suppression_reason FROM whales.outbox WHERE event_id=$1",
            &[&expired.id()]
        )
        .await?
        .get::<_, String>(0),
        "source_watermark_missing"
    );
    proof_support::refresh(&db).await?;
    let mut disabled = spec.clone();
    disabled["enabled"] = json!(false);
    let tx = db.transaction().await?;
    tx.execute(
        "UPDATE whales.subscriptions SET desired_revision=2 WHERE id='gate'",
        &[],
    )
    .await?;
    tx.execute(
        "INSERT INTO whales.subscription_revisions(id,revision,spec) VALUES ('gate',2,$1)",
        &[&disabled],
    )
    .await?;
    tx.commit().await?;
    assert!(repository.prepare(first.id(), at(8000)).await?.is_none());
    assert!(repository.prepare(pending.id(), at(2200)).await?.is_none());
    assert!(repository.pending_ids(100).await?.is_empty());
    assert!(matches!(
        repository.save_with_outbox(&first).await,
        Err(RepositoryError::Rejected("subscription_not_current"))
    ));
    let row=db.query_one("SELECT suppression_reason,prepared_payload,sent_at FROM whales.outbox WHERE event_id=$1",&[&first.id()]).await?;
    assert_eq!(
        row.get::<_, Option<String>>(0).as_deref(),
        Some("subscription_not_current")
    );
    assert_eq!(row.get::<_, Vec<u8>>(1), serde_json::to_vec(&frozen.event)?);
    assert!(row.get::<_, Option<OffsetDateTime>>(2).is_none());
    let app = app_pool.get().await?;
    assert!(
        app.execute(
            "UPDATE whales.outbox SET suppressed_at=NULL,suppression_reason=NULL WHERE event_id=$1",
            &[&first.id()]
        )
        .await
        .is_err()
    );
    repository.mark_sent(first.id()).await?;
    assert!(repository.prepare(first.id(), at(8000)).await?.is_none());
    assert!(matches!(
        repository
            .save_with_outbox(&signal(2, 3000, "complete", true))
            .await,
        Err(RepositoryError::Rejected("subscription_not_current"))
    ));
    db.execute(
        "UPDATE whales.subscriptions SET applied_revision=2 WHERE id='gate'",
        &[],
    )
    .await?;
    assert!(matches!(
        repository
            .save_with_outbox(&signal(2, 4000, "complete", true))
            .await,
        Err(RepositoryError::Rejected("declaration_mismatch"))
    ));
    let mut enabled = spec.clone();
    enabled["required_quality"] = json!("degraded");
    let tx = db.transaction().await?;
    tx.execute(
        "UPDATE whales.subscriptions SET desired_revision=3 WHERE id='gate'",
        &[],
    )
    .await?;
    tx.execute(
        "INSERT INTO whales.subscription_revisions(id,revision,spec) VALUES ('gate',3,$1)",
        &[&enabled],
    )
    .await?;
    tx.execute(
        "UPDATE whales.subscriptions SET applied_revision=3 WHERE id='gate'",
        &[],
    )
    .await?;
    tx.commit().await?;
    proof_support::refresh(&db).await?;
    let degraded = proof_support::bound(signal_with_source(
        3,
        5000,
        "degraded",
        true,
        DataQuality::Degraded,
        Some(at(5100)),
    ));
    repository.save_with_outbox(&degraded).await?;
    assert!(repository.prepare(degraded.id(), at(5200)).await?.is_some());
    let mut contradictory = signal_with_source(3, 6000, "complete", true, DataQuality::Gap, None)
        .explanation()
        .unwrap()
        .clone();
    contradictory.source_states.push(HistoricalSource {
        venue: whales::MarketVenue::Bybit,
        market: Market::Linear,
        symbol: "BTCUSDT".into(),
        channel: Channel::All,
        quality: DataQuality::Complete,
        last_successful_frame: Some(at(6100)),
        reason: None,
    });
    let contradictory = signal(3, 6000, "complete", false).with_explanation(contradictory)?;
    assert!(matches!(
        repository.save_with_outbox(&contradictory).await,
        Err(RepositoryError::Rejected("source_quality"))
    ));
    Ok(())
}
