use super::signal_repository::canonical_body;
use crate::observation::{
    entity::{
        delivery_signal::delivery_signal::{Audience, Event, Signal, SignalSnapshot},
        subscription::subscription::{Declaration, Principal, Spec, StoredDeclaration},
    },
    error::HistoryError,
    port::history::{HistoricalDeclaration, ObservationDto, Position, Record, Repository},
};
use async_trait::async_trait;
use deadpool_postgres::Pool;
use serde_json::Value;
use std::{future::Future, time::Duration};
use time::OffsetDateTime;
use tokio_postgres::Row;

pub struct PostgresHistoryRepository {
    pool: Pool,
}
impl PostgresHistoryRepository {
    pub fn new(pool: Pool) -> Self {
        Self { pool }
    }
}

const SELECT: &str = "
SELECT o.id, o.occurred_at, o.received_at, o.body,
       delivery.event_id, delivery.snapshot, delivery.prepared_payload, delivery.first_attempt_at,
       delivery.owner, delivery.subscription_id, delivery.revision, delivery.spec
FROM whales.observations o
CROSS JOIN LATERAL (
    SELECT b.event_id, b.snapshot, b.prepared_payload, b.first_attempt_at,
           s.owner, s.id AS subscription_id, r.revision, r.spec
    FROM whales.outbox b
    JOIN whales.subscriptions s ON s.id=b.snapshot #>> '{payload,data,subscription_id}'
    JOIN whales.subscription_revisions r ON r.id=s.id AND r.revision::text=b.snapshot #>> '{payload,data,applied_revision}'
    WHERE b.observation_id=o.id AND s.owner=$1
      AND ($2 OR (
          b.snapshot->>'audience'='operational'
          AND NOT COALESCE(r.spec->'events' ?| ARRAY['observation.cross_market.v1','observation.position_change.v1'],false)
      ))
      AND b.prepared_payload IS NOT NULL AND b.snapshot ? 'explanation'
      AND ($3::text IS NULL OR b.event_id=$3)
    ORDER BY b.event_id
    LIMIT 1
) delivery
WHERE o.body ? 'explanation'
";

fn db_error(e: tokio_postgres::Error) -> HistoryError {
    HistoryError::Unavailable(e.to_string())
}
fn row_error(e: tokio_postgres::Error) -> HistoryError {
    HistoryError::Corrupt(e.to_string())
}
fn corrupt(e: impl std::fmt::Display) -> HistoryError {
    HistoryError::Corrupt(e.to_string())
}

async fn bounded<T>(
    future: impl Future<Output = Result<T, HistoryError>>,
) -> Result<T, HistoryError> {
    tokio::time::timeout(Duration::from_secs(10), future)
        .await
        .map_err(|_| HistoryError::Unavailable("PostgreSQL timeout".into()))?
}

fn decode(row: Row, principal: &Principal) -> Result<Record, HistoryError> {
    let id: String = row.try_get(0).map_err(row_error)?;
    let occurred: OffsetDateTime = row.try_get(1).map_err(row_error)?;
    let received: OffsetDateTime = row.try_get(2).map_err(row_error)?;
    let body: Value = row.try_get(3).map_err(row_error)?;
    let event_id: String = row.try_get(4).map_err(row_error)?;
    let snapshot_json: Value = row.try_get(5).map_err(row_error)?;
    let frozen: Vec<u8> = row.try_get(6).map_err(row_error)?;
    let first_attempt: OffsetDateTime = row.try_get(7).map_err(row_error)?;
    let owner: String = row.try_get(8).map_err(row_error)?;
    let subscription_id: String = row.try_get(9).map_err(row_error)?;
    let revision: i64 = row.try_get(10).map_err(row_error)?;
    let revision = u64::try_from(revision).map_err(corrupt)?;
    let spec: Spec =
        serde_json::from_value(row.try_get::<_, Value>(11).map_err(row_error)?).map_err(corrupt)?;
    let snapshot: SignalSnapshot =
        serde_json::from_value(snapshot_json.clone()).map_err(corrupt)?;
    if (occurred - snapshot.occurred_at).whole_nanoseconds().abs() >= 1000
        || (received - snapshot.received_at).whole_nanoseconds().abs() >= 1000
        || canonical_body(&snapshot_json).map_err(corrupt)? != body
    {
        return Err(corrupt("canonical observation mismatch"));
    }
    let signal = Signal::try_from(snapshot).map_err(corrupt)?;
    let declaration: Declaration = StoredDeclaration {
        id: subscription_id.clone(),
        owner,
        revision,
        applied_revision: None,
        spec: spec.clone(),
    }
    .try_into()
    .map_err(corrupt)?;
    if declaration.authorize(principal).is_err()
        || !spec.matches_signal(&signal)
        || (signal.audience() == Audience::Shadow && !principal.shadow_allowed())
        || signal.id() != event_id
        || signal.observation_id() != id
        || signal.subscription_revision() != (subscription_id.as_str(), revision)
    {
        return Err(corrupt("historical authorization or identity mismatch"));
    }
    let event = Event::decode(&frozen).map_err(corrupt)?;
    if (first_attempt - event.published_at())
        .whole_nanoseconds()
        .abs()
        >= 1000
        || event != signal.event_at(event.published_at()).map_err(corrupt)?
    {
        return Err(corrupt("frozen event mismatch"));
    }
    let explanation = signal
        .explanation()
        .cloned()
        .ok_or_else(|| corrupt("missing explanation"))?;
    let evidence_refs = signal
        .evidence_refs()
        .into_iter()
        .map(str::to_owned)
        .collect();
    Ok(Record {
        observation: ObservationDto {
            observation_id: id,
            event,
        },
        declaration: HistoricalDeclaration {
            id: subscription_id,
            revision,
            spec,
        },
        explanation,
        evidence_refs,
        occurred_micros: i64::try_from(occurred.unix_timestamp_nanos() / 1000).map_err(corrupt)?,
    })
}

#[async_trait]
impl Repository for PostgresHistoryRepository {
    async fn list(
        &self,
        principal: &Principal,
        symbol: &str,
        limit: u32,
        after: Option<&Position>,
    ) -> Result<Vec<Record>, HistoryError> {
        if !(1..=101).contains(&limit) {
            return Err(HistoryError::Invalid);
        }
        let cutoff = after
            .map(|p| {
                OffsetDateTime::from_unix_timestamp_nanos(i128::from(p.occurred_micros) * 1000)
            })
            .transpose()
            .map_err(|_| HistoryError::Invalid)?;
        let after_id = after.map(|p| p.id.as_str());
        bounded(async {
            let client=self.pool.get().await.map_err(|e|HistoryError::Unavailable(e.to_string()))?;
            let sql=format!("{SELECT} AND o.body -> 'payload' -> 'data' ->> 'symbol'=$4 AND ($5::timestamptz IS NULL OR (o.occurred_at,o.id)<($5,$6::text)) ORDER BY o.occurred_at DESC,o.id DESC LIMIT $7");
            let rows=client.query(&sql,&[&principal.owner(),&principal.shadow_allowed(),&None::<&str>,&symbol,&cutoff,&after_id,&i64::from(limit)]).await.map_err(db_error)?;
            rows.into_iter().map(|row|decode(row,principal)).collect()
        }).await
    }

    async fn get(
        &self,
        principal: &Principal,
        id: &str,
        delivery_id: Option<&str>,
    ) -> Result<Option<Record>, HistoryError> {
        bounded(async {
            let client = self
                .pool
                .get()
                .await
                .map_err(|e| HistoryError::Unavailable(e.to_string()))?;
            let sql = format!("{SELECT} AND o.id=$4");
            client
                .query_opt(
                    &sql,
                    &[
                        &principal.owner(),
                        &principal.shadow_allowed(),
                        &delivery_id,
                        &id,
                    ],
                )
                .await
                .map_err(db_error)?
                .map(|row| decode(row, principal))
                .transpose()
        })
        .await
    }
}
