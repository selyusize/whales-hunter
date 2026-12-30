use crate::observation::{
    entity::subscription::{
        application::Confirmation,
        repository::{ConfirmRepository, Repository, SnapshotRepository, StatusRepository},
        subscription::Declaration,
        watermark::{Instrument, StatusInput},
    },
    error::SubscriptionError,
};
use async_trait::async_trait;
use std::{collections::HashMap, sync::Mutex};

#[derive(Default)]
pub struct MemoryRepository {
    declarations: Mutex<HashMap<String, Vec<Declaration>>>,
}

#[async_trait]
impl Repository for MemoryRepository {
    async fn current(&self, id: &str) -> Result<Option<Declaration>, SubscriptionError> {
        let entries = self
            .declarations
            .lock()
            .map_err(|e| SubscriptionError::Unavailable(e.to_string()))?;
        Ok(entries
            .get(id)
            .and_then(|versions| versions.last())
            .cloned())
    }

    async fn revision(
        &self,
        id: &str,
        revision: u64,
    ) -> Result<Option<Declaration>, SubscriptionError> {
        let entries = self
            .declarations
            .lock()
            .map_err(|e| SubscriptionError::Unavailable(e.to_string()))?;
        Ok(entries
            .get(id)
            .and_then(|versions| versions.iter().find(|d| d.revision == revision))
            .cloned()
            .map(|mut declaration| {
                declaration.applied_revision = None;
                declaration
            }))
    }

    async fn compare_and_set(
        &self,
        expected: u64,
        declaration: &Declaration,
    ) -> Result<bool, SubscriptionError> {
        let mut entries = self
            .declarations
            .lock()
            .map_err(|e| SubscriptionError::Unavailable(e.to_string()))?;
        let versions = entries.entry(declaration.id.clone()).or_default();
        let actual = versions.last().map_or(0, |d| d.revision);
        if actual != expected
            || versions.last().and_then(|d| d.applied_revision) != declaration.applied_revision
        {
            return Ok(false);
        }
        if actual.checked_add(1) != Some(declaration.revision)
            || versions
                .last()
                .is_some_and(|d| d.owner != declaration.owner)
        {
            return Err(SubscriptionError::Conflict);
        }
        versions.push(declaration.clone());
        Ok(true)
    }

    async fn active(&self) -> Result<Vec<Declaration>, SubscriptionError> {
        Ok(self
            .snapshot()
            .await?
            .into_iter()
            .filter(|d| d.spec.enabled)
            .collect())
    }
}

#[async_trait]
impl SnapshotRepository for MemoryRepository {
    async fn snapshot(&self) -> Result<Vec<Declaration>, SubscriptionError> {
        let entries = self
            .declarations
            .lock()
            .map_err(|e| SubscriptionError::Unavailable(e.to_string()))?;
        Ok(entries
            .values()
            .filter_map(|versions| versions.last())
            .cloned()
            .collect())
    }
}

use crate::observation::entity::subscription::subscription::{Spec, StoredDeclaration};
use deadpool_postgres::Pool;
use serde_json::Value;
use std::{future::Future, time::Duration};
use tokio_postgres::Row;

const IO_TIMEOUT: Duration = Duration::from_secs(10);

pub struct PostgresSubscriptionRepository {
    pool: Pool,
}

impl PostgresSubscriptionRepository {
    pub fn new(pool: Pool) -> Self {
        Self { pool }
    }

    pub(crate) fn history_pool(&self) -> Pool {
        self.pool.clone()
    }

    pub async fn connect_local(dsn: &str) -> Result<Self, SubscriptionError> {
        use deadpool_postgres::{Manager, Runtime};
        use tokio_postgres::{Config, NoTls, config::Host};
        let config: Config = dsn
            .parse()
            .map_err(|_| SubscriptionError::Invalid("database config"))?;
        if !matches!(config.get_hosts(), [Host::Tcp(host)] if host == "127.0.0.1" || host == "::1")
            || !config.get_hostaddrs().is_empty()
            || config.get_ports().len() != 1
            || config.get_user() != Some("whales_app")
            || config.get_dbname().is_none_or(str::is_empty)
        {
            return Err(SubscriptionError::Invalid("local database config"));
        }
        let pool = Pool::builder(Manager::new(config, NoTls))
            .max_size(8)
            .runtime(Runtime::Tokio1)
            .build()
            .map_err(|e| SubscriptionError::Unavailable(e.to_string()))?;
        bounded(async {
            let client=pool.get().await.map_err(|e| SubscriptionError::Unavailable(e.to_string()))?;
            client.query("SELECT s.id,s.owner,s.desired_revision,s.applied_revision,r.spec FROM whales.subscriptions s LEFT JOIN whales.subscription_revisions r ON r.id=s.id AND r.revision=s.desired_revision WHERE false", &[])
                .await.map_err(db_error)?;
            client.query("SELECT o.id,o.occurred_at,o.received_at,o.body,b.event_id,b.snapshot,b.prepared_payload,b.first_attempt_at FROM whales.observations o JOIN whales.outbox b ON b.observation_id=o.id WHERE false", &[])
                .await.map_err(db_error)?;
            client.query("SELECT venue,session_id,sequence,captured_at,lease_until,rows FROM whales.runtime_watermark WHERE false",&[]).await.map_err(db_error)?;
            Ok(())
        }).await?;
        Ok(Self::new(pool))
    }
}

fn db_error(error: tokio_postgres::Error) -> SubscriptionError {
    let details = error
        .as_db_error()
        .map(|e| format!("{}: {}", e.code().code(), e.message()));
    SubscriptionError::Unavailable(details.unwrap_or_else(|| error.to_string()))
}

fn row_error(error: tokio_postgres::Error) -> SubscriptionError {
    SubscriptionError::Corrupt(error.to_string())
}

fn row_declaration(row: Row) -> Result<Declaration, SubscriptionError> {
    let id: String = row.try_get(0).map_err(row_error)?;
    let owner: String = row.try_get(1).map_err(row_error)?;
    let revision: i64 = row.try_get(2).map_err(row_error)?;
    let applied: Option<i64> = row.try_get(3).map_err(row_error)?;
    let spec: Value = row.try_get(4).map_err(row_error)?;
    let spec: Spec =
        serde_json::from_value(spec).map_err(|e| SubscriptionError::Corrupt(e.to_string()))?;
    StoredDeclaration {
        id,
        owner,
        revision: u64::try_from(revision)
            .map_err(|_| SubscriptionError::Corrupt("revision".into()))?,
        applied_revision: applied
            .map(u64::try_from)
            .transpose()
            .map_err(|_| SubscriptionError::Corrupt("applied revision".into()))?,
        spec,
    }
    .try_into()
}

async fn bounded<T>(
    future: impl Future<Output = Result<T, SubscriptionError>>,
) -> Result<T, SubscriptionError> {
    tokio::time::timeout(IO_TIMEOUT, future)
        .await
        .map_err(|_| SubscriptionError::Unavailable("таймаут PostgreSQL".into()))?
}

#[async_trait]
impl Repository for PostgresSubscriptionRepository {
    async fn current(&self, id: &str) -> Result<Option<Declaration>, SubscriptionError> {
        bounded(async {
            let client = self.pool.get().await.map_err(|e| SubscriptionError::Unavailable(e.to_string()))?;
            client.query_opt(
                "SELECT s.id,s.owner,s.desired_revision,s.applied_revision,r.spec FROM whales.subscriptions s LEFT JOIN whales.subscription_revisions r ON r.id=s.id AND r.revision=s.desired_revision WHERE s.id=$1",
                &[&id],
            ).await.map_err(db_error)?.map(row_declaration).transpose()
        }).await
    }

    async fn instrument_status(
        &self,
        declaration: &Declaration,
    ) -> Result<Vec<Instrument>, SubscriptionError> {
        if declaration.spec.venue != crate::MarketVenue::Bybit
            || declaration.applied_revision != Some(declaration.revision)
            || !declaration.spec.enabled
        {
            return Ok(Vec::new());
        }
        let revision = i64::try_from(declaration.revision)
            .map_err(|_| SubscriptionError::Invalid("revision"))?;
        bounded(async {
            let client=self.pool.get().await.map_err(|e|SubscriptionError::Unavailable(e.to_string()))?;
            let rows=client.query(
                "SELECT item,w.captured_at FROM whales.runtime_watermark w CROSS JOIN LATERAL jsonb_array_elements(w.rows) item JOIN whales.subscriptions s ON s.id=item->>'id' WHERE w.venue='bybit' AND w.lease_until>clock_timestamp() AND s.id=$1 AND s.desired_revision=$2 AND s.applied_revision=$2 AND item->>'revision'=$2::bigint::text",
                &[&declaration.id,&revision],
            ).await.map_err(db_error)?;
            let mut seen=std::collections::HashSet::new();
            let mut result=Vec::new();
            for row in rows {
                let value:Value=row.try_get(0).map_err(row_error)?;
                let captured:time::OffsetDateTime=row.try_get(1).map_err(row_error)?;
                let row:Instrument=serde_json::from_value(value).map_err(|e|SubscriptionError::Corrupt(e.to_string()))?;
                if !row.valid(captured)||row.id!=declaration.id||row.revision!=declaration.revision
                    || !declaration.spec.symbols.contains(&row.symbol)||!seen.insert(row.symbol.clone()) {
                    return Err(SubscriptionError::Corrupt("watermark".into()));
                }
                result.push(row);
            }
            Ok(result)
        }).await
    }

    async fn revision(
        &self,
        id: &str,
        revision: u64,
    ) -> Result<Option<Declaration>, SubscriptionError> {
        let revision =
            i64::try_from(revision).map_err(|_| SubscriptionError::Invalid("revision"))?;
        bounded(async {
            let client = self.pool.get().await.map_err(|e| SubscriptionError::Unavailable(e.to_string()))?;
            client.query_opt(
                "SELECT s.id,s.owner,r.revision,NULL::bigint,r.spec FROM whales.subscriptions s JOIN whales.subscription_revisions r ON r.id=s.id WHERE s.id=$1 AND r.revision=$2",
                &[&id,&revision],
            ).await.map_err(db_error)?.map(row_declaration).transpose()
        }).await
    }

    async fn compare_and_set(
        &self,
        expected: u64,
        declaration: &Declaration,
    ) -> Result<bool, SubscriptionError> {
        if expected.checked_add(1) != Some(declaration.revision) {
            return Err(SubscriptionError::Conflict);
        }
        let expected =
            i64::try_from(expected).map_err(|_| SubscriptionError::Invalid("revision"))?;
        let revision = i64::try_from(declaration.revision)
            .map_err(|_| SubscriptionError::Invalid("revision"))?;
        let applied = declaration
            .applied_revision
            .map(i64::try_from)
            .transpose()
            .map_err(|_| SubscriptionError::Invalid("applied revision"))?;
        if expected == 0 && applied.is_some() {
            return Err(SubscriptionError::Conflict);
        }
        let spec = serde_json::to_value(&declaration.spec)
            .map_err(|e| SubscriptionError::Corrupt(e.to_string()))?;
        bounded(async {
            let mut client = self.pool.get().await.map_err(|e| SubscriptionError::Unavailable(e.to_string()))?;
            let tx = client.transaction().await.map_err(db_error)?;
            let changed = if expected == 0 {
                tx.execute(
                    "INSERT INTO whales.subscriptions(id,owner,desired_revision) VALUES ($1,$2,$3) ON CONFLICT (id) DO NOTHING",
                    &[&declaration.id,&declaration.owner,&revision],
                ).await.map_err(db_error)?
            } else {
                tx.execute(
                    "UPDATE whales.subscriptions SET desired_revision=$4 WHERE id=$1 AND owner=$2 AND desired_revision=$3 AND applied_revision IS NOT DISTINCT FROM $5",
                    &[&declaration.id,&declaration.owner,&expected,&revision,&applied],
                ).await.map_err(db_error)?
            };
            if changed == 0 {
                tx.rollback().await.map_err(db_error)?;
                return Ok(false);
            }
            tx.execute(
                "INSERT INTO whales.subscription_revisions(id,revision,spec) VALUES ($1,$2,$3)",
                &[&declaration.id,&revision,&spec],
            ).await.map_err(db_error)?;
            tx.commit().await.map_err(db_error)?;
            Ok(true)
        }).await
    }

    async fn active(&self) -> Result<Vec<Declaration>, SubscriptionError> {
        Ok(self
            .snapshot()
            .await?
            .into_iter()
            .filter(|d| d.spec.enabled)
            .collect())
    }
}

#[async_trait]
impl SnapshotRepository for PostgresSubscriptionRepository {
    async fn snapshot(&self) -> Result<Vec<Declaration>, SubscriptionError> {
        bounded(async {
            let client = self.pool.get().await.map_err(|e| SubscriptionError::Unavailable(e.to_string()))?;
            let rows = client.query(
                "SELECT s.id,s.owner,s.desired_revision,s.applied_revision,r.spec FROM whales.subscriptions s LEFT JOIN whales.subscription_revisions r ON r.id=s.id AND r.revision=s.desired_revision ORDER BY s.id",
                &[],
            ).await.map_err(db_error)?;
            rows.into_iter().map(row_declaration).collect()
        }).await
    }
}

pub struct PostgresApplicationRepository {
    pool: Pool,
}

impl PostgresApplicationRepository {
    pub fn new(pool: Pool) -> Self {
        Self { pool }
    }
}

#[async_trait]
impl SnapshotRepository for PostgresApplicationRepository {
    async fn snapshot(&self) -> Result<Vec<Declaration>, SubscriptionError> {
        PostgresSubscriptionRepository::new(self.pool.clone())
            .snapshot()
            .await
    }
}

#[async_trait]
impl ConfirmRepository for PostgresApplicationRepository {
    async fn confirm(&self, confirmation: Confirmation<'_>) -> Result<bool, SubscriptionError> {
        let declaration = confirmation.declaration;
        let revision = i64::try_from(declaration.revision)
            .map_err(|_| SubscriptionError::Invalid("revision"))?;
        bounded(async {
            let client = self
                .pool
                .get()
                .await
                .map_err(|e| SubscriptionError::Unavailable(e.to_string()))?;
            client
                .query_one(
                    "SELECT whales.confirm_current_subscription_revision($1,$2)",
                    &[&declaration.id, &revision],
                )
                .await
                .map_err(db_error)?
                .try_get(0)
                .map_err(row_error)
        })
        .await
    }
}

#[async_trait]
impl StatusRepository for PostgresApplicationRepository {
    async fn apply_status(&self, input: StatusInput) -> Result<bool, SubscriptionError> {
        bounded(async {
            let client = self
                .pool
                .get()
                .await
                .map_err(|e| SubscriptionError::Unavailable(e.to_string()))?;
            let row = match input {
                StatusInput::Claim { session } => {
                    client
                        .query_one(
                            "SELECT whales.claim_bybit_watermark($1)",
                            &[&session.to_string()],
                        )
                        .await
                }
                StatusInput::Replace {
                    session,
                    sequence,
                    captured_at,
                    rows,
                } => {
                    let sequence = i64::try_from(sequence)
                        .map_err(|_| SubscriptionError::Invalid("sequence"))?;
                    let rows = serde_json::to_value(rows)
                        .map_err(|e| SubscriptionError::Corrupt(e.to_string()))?;
                    client
                        .query_one(
                            "SELECT whales.replace_bybit_watermark($1,$2,$3,$4)",
                            &[&session.to_string(), &sequence, &captured_at, &rows],
                        )
                        .await
                }
                StatusInput::Release { session } => {
                    client
                        .query_one(
                            "SELECT whales.release_bybit_watermark($1)",
                            &[&session.to_string()],
                        )
                        .await
                }
            }
            .map_err(db_error)?;
            row.try_get(0).map_err(row_error)
        })
        .await
    }
}
