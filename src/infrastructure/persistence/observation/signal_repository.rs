use crate::observation::{
    entity::delivery_signal::{
        delivery_signal::{Event, Mode, Signal, SignalSnapshot},
        repository::{PreparedEvent, Repository},
    },
    entity::subscription::{subscription::Spec, watermark::Instrument},
    error::RepositoryError,
};
use async_trait::async_trait;
use deadpool_postgres::Pool;
use serde_json::Value;
use std::{future::Future, time::Duration};
use time::OffsetDateTime;

const IO_TIMEOUT: Duration = Duration::from_secs(10);

pub struct PostgresRepository {
    pool: Pool,
}

impl PostgresRepository {
    pub fn new(pool: Pool) -> Self {
        Self { pool }
    }
}

fn db_error(error: tokio_postgres::Error) -> RepositoryError {
    let details = error
        .as_db_error()
        .map(|e| format!("{}: {}", e.code().code(), e.message()));
    RepositoryError::Unavailable(details.unwrap_or_else(|| error.to_string()))
}

async fn bounded<T>(
    future: impl Future<Output = Result<T, RepositoryError>>,
) -> Result<T, RepositoryError> {
    tokio::time::timeout(IO_TIMEOUT, future)
        .await
        .map_err(|_| RepositoryError::Unavailable("таймаут PostgreSQL".into()))?
}

async fn current_spec(
    tx: &tokio_postgres::Transaction<'_>,
    signal: &Signal,
) -> Result<Option<Spec>, RepositoryError> {
    let (id, revision) = signal.subscription_revision();
    let revision =
        i64::try_from(revision).map_err(|_| RepositoryError::Rejected("subscription revision"))?;
    let Some(row) = tx.query_opt(
        "SELECT r.spec FROM whales.subscriptions s JOIN whales.subscription_revisions r ON r.id=s.id AND r.revision=s.desired_revision WHERE s.id=$1 AND s.desired_revision=$2 AND s.applied_revision=$2 FOR SHARE OF s",
        &[&id,&revision],
    ).await.map_err(db_error)? else {
        return Ok(None);
    };
    let json: Value = row.try_get(0).map_err(db_error)?;
    let spec: Spec =
        serde_json::from_value(json).map_err(|e| RepositoryError::Corrupt(e.to_string()))?;
    if spec
        .clone()
        .normalized()
        .map_err(|e| RepositoryError::Corrupt(e.to_string()))?
        != spec
    {
        return Err(RepositoryError::Corrupt(
            "current declaration not normalized".into(),
        ));
    }
    Ok(Some(spec))
}

async fn current_watermark_rejection(
    tx: &tokio_postgres::Transaction<'_>,
    signal: &Signal,
    spec: &Spec,
) -> Result<Option<&'static str>, RepositoryError> {
    if signal.source_generation().is_none() {
        return Ok(Some("source_generation_missing"));
    }
    if spec.venue != crate::MarketVenue::Bybit {
        return Ok(Some("source_watermark_unsupported"));
    }
    let Some(row)=tx.query_opt(
        "SELECT session_id::text,captured_at,clock_timestamp(),rows FROM whales.runtime_watermark WHERE venue='bybit' AND sequence>0 AND lease_until>clock_timestamp()",
        &[],
    ).await.map_err(db_error)? else {return Ok(Some("source_watermark_missing"));};
    let session = uuid::Uuid::parse_str(&row.try_get::<_, String>(0).map_err(db_error)?)
        .map_err(|e| RepositoryError::Corrupt(e.to_string()))?;
    let captured: OffsetDateTime = row.try_get(1).map_err(db_error)?;
    let now: OffsetDateTime = row.try_get(2).map_err(db_error)?;
    let rows: Vec<Instrument> = serde_json::from_value(row.try_get(3).map_err(db_error)?)
        .map_err(|e| RepositoryError::Corrupt(e.to_string()))?;
    let (id, revision) = signal.subscription_revision();
    let (_, _, symbol, _) = signal.target();
    let mut matching = rows
        .iter()
        .filter(|r| r.id == id && r.revision == revision && r.symbol == symbol);
    let Some(row) = matching.next() else {
        return Ok(Some("source_watermark_missing"));
    };
    if matching.next().is_some() || rows.len() > 4096 || !row.valid(captured) {
        return Err(RepositoryError::Corrupt("source watermark".into()));
    }
    Ok(row.delivery_rejection(spec, signal, session, now))
}

pub(crate) fn canonical_body(snapshot_json: &Value) -> Result<Value, RepositoryError> {
    let mut observation = serde_json::json!({
        "occurred_at": snapshot_json["occurred_at"],
        "received_at": snapshot_json["received_at"],
        "payload": snapshot_json["payload"]
    });
    if let Some(available) = snapshot_json.get("decision_available_at") {
        observation["decision_available_at"] = available.clone();
    }
    if let Some(explanation) = snapshot_json.get("explanation") {
        observation["explanation"] = explanation.clone();
    }
    if let Some(receipt) = snapshot_json.get("observation_receipt") {
        observation["observation_receipt"] = receipt.clone();
    }
    if let Some(generation) = snapshot_json.get("source_generation") {
        observation["source_generation"] = generation.clone();
    }
    let data = observation
        .pointer_mut("/payload/data")
        .and_then(Value::as_object_mut)
        .ok_or_else(|| RepositoryError::Corrupt("payload.data".into()))?;
    for key in ["subscription_id", "applied_revision", "expires_at"] {
        if data.remove(key).is_none() {
            return Err(RepositoryError::Corrupt(key.into()));
        }
    }
    Ok(observation)
}

#[async_trait]
impl Repository for PostgresRepository {
    async fn save_with_outbox(&self, signal: &Signal) -> Result<(), RepositoryError> {
        if signal.mode() != Mode::Live {
            return Err(RepositoryError::Rejected("replay"));
        }
        let snapshot = signal.snapshot();
        let snapshot_json =
            serde_json::to_value(&snapshot).map_err(|e| RepositoryError::Corrupt(e.to_string()))?;
        let observation = canonical_body(&snapshot_json)?;

        bounded(async {
            let mut client = self.pool.get().await.map_err(|e| RepositoryError::Unavailable(e.to_string()))?;
            let tx = client.transaction().await.map_err(db_error)?;
            let spec = current_spec(&tx, signal).await?.ok_or(RepositoryError::Rejected("subscription_not_current"))?;
            if let Some(reason) = spec.delivery_rejection(signal, signal.delivery_available_at()) {
                return Err(RepositoryError::Rejected(reason));
            }
            if let Some(reason)=current_watermark_rejection(&tx,signal,&spec).await? {
                return Err(RepositoryError::Rejected(reason));
            }
            tx.execute(
                "INSERT INTO whales.observations (id, occurred_at, received_at, body) VALUES ($1,$2,$3,$4) ON CONFLICT (id) DO NOTHING",
                &[&signal.observation_id(), &snapshot.occurred_at, &snapshot.received_at, &observation],
            ).await.map_err(db_error)?;
            let previous: Value = tx.query_one(
                "SELECT body FROM whales.observations WHERE id=$1",
                &[&signal.observation_id()],
            ).await.map_err(db_error)?.try_get(0).map_err(db_error)?;
            if previous != observation {
                return Err(RepositoryError::Conflict);
            }
            tx.execute(
                "INSERT INTO whales.outbox (event_id, observation_id, snapshot) VALUES ($1,$2,$3) ON CONFLICT (event_id) DO NOTHING",
                &[&signal.id(), &signal.observation_id(), &snapshot_json],
            ).await.map_err(db_error)?;
            let row = tx.query_one(
                "SELECT observation_id, snapshot FROM whales.outbox WHERE event_id=$1",
                &[&signal.id()],
            ).await.map_err(db_error)?;
            let existing_observation: String = row.try_get(0).map_err(db_error)?;
            let existing_snapshot: Value = row.try_get(1).map_err(db_error)?;
            if existing_observation != signal.observation_id() || existing_snapshot != snapshot_json {
                return Err(RepositoryError::Conflict);
            }
            tx.commit().await.map_err(db_error)
        }).await
    }

    async fn pending_ids(&self, limit: usize) -> Result<Vec<String>, RepositoryError> {
        if !(1..=1000).contains(&limit) {
            return Err(RepositoryError::Rejected("limit"));
        }
        let limit = i64::try_from(limit).map_err(|_| RepositoryError::Rejected("limit"))?;
        bounded(async {
            let client = self.pool.get().await.map_err(|e| RepositoryError::Unavailable(e.to_string()))?;
            client.query(
                "SELECT event_id FROM whales.outbox WHERE sent_at IS NULL AND suppressed_at IS NULL ORDER BY created_at, event_id LIMIT $1",
                &[&limit],
            ).await.map_err(db_error)?.into_iter().map(|row| row.try_get(0).map_err(db_error)).collect()
        }).await
    }

    async fn prepare(
        &self,
        id: &str,
        now: OffsetDateTime,
    ) -> Result<Option<PreparedEvent>, RepositoryError> {
        bounded(async {
            let mut client = self.pool.get().await.map_err(|e| RepositoryError::Unavailable(e.to_string()))?;
            let tx = client.transaction().await.map_err(db_error)?;
            let row = tx.query_opt(
                "SELECT observation_id, snapshot, prepared_payload, sent_at IS NOT NULL OR suppressed_at IS NOT NULL FROM whales.outbox WHERE event_id=$1 FOR UPDATE",
                &[&id],
            ).await.map_err(db_error)?.ok_or(RepositoryError::NotFound)?;
            let sent: bool = row.try_get(3).map_err(db_error)?;
            if sent {
                tx.commit().await.map_err(db_error)?;
                return Ok(None);
            }
            let observation_id: String = row.try_get(0).map_err(db_error)?;
            let snapshot: Value = row.try_get(1).map_err(db_error)?;
            let snapshot: SignalSnapshot = serde_json::from_value(snapshot).map_err(|e| RepositoryError::Corrupt(e.to_string()))?;
            let signal = Signal::try_from(snapshot).map_err(|e| RepositoryError::Corrupt(e.to_string()))?;
            if signal.id() != id || signal.observation_id() != observation_id {
                return Err(RepositoryError::Corrupt("ID outbox".into()));
            }
            let frozen: Option<Vec<u8>> = row.try_get(2).map_err(db_error)?;
            let event = if let Some(bytes) = &frozen {
                let event = Event::decode(bytes).map_err(|e| RepositoryError::Corrupt(e.to_string()))?;
                let expected = signal.event_at(event.published_at()).map_err(|e| RepositoryError::Corrupt(e.to_string()))?;
                if now < event.published_at() { return Err(RepositoryError::Rejected("published_at")); }
                if event != expected {
                    return Err(RepositoryError::Corrupt("неизменяемый payload outbox".into()));
                }
                event
            } else {
                signal.event_at(now).map_err(|_| RepositoryError::Rejected("published_at"))?
            };
            let rejection = match current_spec(&tx, &signal).await? {
                Some(spec) => match spec.delivery_rejection(&signal,event.published_at()) {
                    Some(reason)=>Some(reason),
                    None=>current_watermark_rejection(&tx,&signal,&spec).await?,
                },
                None => Some("subscription_not_current"),
            };
            if let Some(reason) = rejection {
                tx.execute(
                    "UPDATE whales.outbox SET suppressed_at=clock_timestamp(), suppression_reason=$2 WHERE event_id=$1",
                    &[&id,&reason],
                ).await.map_err(db_error)?;
                tx.commit().await.map_err(db_error)?;
                return Ok(None);
            }
            if frozen.is_none() {
                let bytes = serde_json::to_vec(&event).map_err(|e| RepositoryError::Corrupt(e.to_string()))?;
                tx.execute(
                    "UPDATE whales.outbox SET first_attempt_at=$2, prepared_payload=$3 WHERE event_id=$1",
                    &[&id, &event.published_at(), &bytes],
                ).await.map_err(db_error)?;
            }
            tx.commit().await.map_err(db_error)?;
            Ok(Some(PreparedEvent { audience: signal.audience(), event }))
        }).await
    }

    async fn mark_sent(&self, id: &str) -> Result<(), RepositoryError> {
        bounded(async {
            let client = self.pool.get().await.map_err(|e| RepositoryError::Unavailable(e.to_string()))?;
            let rows = client.execute(
                "UPDATE whales.outbox SET sent_at=COALESCE(sent_at,clock_timestamp()) WHERE event_id=$1 AND prepared_payload IS NOT NULL",
                &[&id],
            ).await.map_err(db_error)?;
            if rows == 0 {
                return Err(RepositoryError::NotFound);
            }
            Ok(())
        }).await
    }
}
