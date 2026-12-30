use super::{
    manifest::{Manifest, manifest_key},
    reader::decode_segment,
};
use crate::observation::port::history_storage::{HistoryStorage, StorageError};
use serde::Serialize;
use sha2::{Digest, Sha256};
use std::time::SystemTime;

#[derive(Default, Debug, Serialize)]
pub struct SyncReport {
    pub uploaded: Vec<String>,
    pub matched: Vec<String>,
    pub pending: Vec<String>,
    pub conflicts: Vec<String>,
    pub verified: usize,
    pub pending_bytes: u64,
    pub oldest_pending_seconds: u64,
}

pub struct HistorySync<'a> {
    local: &'a dyn HistoryStorage,
    remote: &'a dyn HistoryStorage,
    destination: &'a str,
}

enum Outcome {
    Uploaded,
    Matched,
    Verified,
}

impl<'a> HistorySync<'a> {
    pub fn new(
        local: &'a dyn HistoryStorage,
        remote: &'a dyn HistoryStorage,
        destination: &'a str,
    ) -> Self {
        Self {
            local,
            remote,
            destination,
        }
    }

    pub async fn sync_pending(&self) -> Result<SyncReport, StorageError> {
        let mut report = SyncReport::default();
        let now = SystemTime::now();
        for key in segment_keys(self.local.list().await?) {
            let name = manifest_key(&key)?;
            let Some(meta) = self.local.metadata(&key).await? else {
                tracing::error!(%key, "Нет данных для локального манифеста");
                report.conflicts.push(key);
                continue;
            };
            match self.copy(&key, &name, meta.size).await {
                Ok(Outcome::Verified) => report.verified += 1,
                Ok(Outcome::Uploaded) => report.uploaded.push(key),
                Ok(Outcome::Matched) => report.matched.push(key),
                Err(StorageError::Integrity | StorageError::Key) => {
                    tracing::error!(%key,"Неполная или несовпадающая история, выгрузка заблокирована");
                    report.conflicts.push(key);
                }
                Err(error) => {
                    tracing::warn!(%key,%error,"Сегмент ожидает повторной выгрузки");
                    report.pending_bytes = report.pending_bytes.saturating_add(meta.size);
                    report.oldest_pending_seconds = report.oldest_pending_seconds.max(
                        now.duration_since(meta.modified)
                            .unwrap_or_default()
                            .as_secs(),
                    );
                    report.pending.push(key);
                }
            }
        }
        Ok(report)
    }

    async fn copy(&self, key: &str, name: &str, size: u64) -> Result<Outcome, StorageError> {
        let raw = self
            .local
            .read(name)
            .await?
            .ok_or(StorageError::Integrity)?;
        let manifest = Manifest::parse(&raw, key, size)?;
        let canonical = serde_json::to_vec(&manifest).map_err(|_| StorageError::Integrity)?;
        let stamp = hex::encode(
            Sha256::new()
                .chain_update(self.destination)
                .chain_update([0])
                .chain_update(&canonical)
                .finalize(),
        );
        let mark = format!("live/.verified/{stamp}");
        if self.local.metadata(&mark).await?.is_some() {
            return Ok(Outcome::Verified);
        }

        let data = self.local.read(key).await?.ok_or(StorageError::Integrity)?;
        let check = manifest.clone();
        let data = tokio::task::spawn_blocking(move || {
            decode_segment(check, &data).map_err(|_| StorageError::Integrity)?;
            Ok::<_, StorageError>(data)
        })
        .await
        .map_err(std::io::Error::other)??;

        let published = self.remote.read(name).await?;
        if let Some(raw) = &published
            && Manifest::parse(raw, key, size)? != manifest
        {
            return Err(StorageError::Integrity);
        }
        let created = match self.remote.metadata(key).await? {
            Some(m) if m.size != size => return Err(StorageError::Integrity),
            Some(_) => false,
            None => self.remote.create(key, data).await?,
        };
        // ETag не гарантирует SHA-256 всего объекта. Проверяем байты до публикации.
        let copy = self
            .remote
            .read(key)
            .await?
            .ok_or(StorageError::Unavailable)?;
        manifest.verify(&copy)?;
        if published.is_none() {
            self.remote.create(name, canonical).await?;
        }
        let confirmed = self
            .remote
            .read(name)
            .await?
            .ok_or(StorageError::Unavailable)?;
        if Manifest::parse(&confirmed, key, size)? != manifest {
            return Err(StorageError::Integrity);
        }
        self.local.create(&mark, Vec::new()).await?;
        Ok(if created {
            Outcome::Uploaded
        } else {
            Outcome::Matched
        })
    }
}

// Перед переносом игнорируем отметки прошлых проверок и сверяем обе стороны заново.
pub(crate) async fn audit(
    local: &dyn HistoryStorage,
    remote: &dyn HistoryStorage,
) -> Result<SyncReport, StorageError> {
    let mut keys = segment_keys(local.list().await?);
    keys.extend(segment_keys(remote.list().await?));
    let mut report = SyncReport::default();
    for key in keys {
        let name = manifest_key(&key)?;
        let result = async {
            let mut first = None;
            for store in [local, remote] {
                let raw = store.read(&name).await?.ok_or(StorageError::Integrity)?;
                let data = store.read(&key).await?.ok_or(StorageError::Integrity)?;
                let manifest = Manifest::parse(&raw, &key, data.len() as u64)?;
                if first.as_ref().is_some_and(|m| m != &manifest) {
                    return Err(StorageError::Integrity);
                }
                first = Some(manifest.clone());
                tokio::task::spawn_blocking(move || manifest.verify(&data))
                    .await
                    .map_err(std::io::Error::other)??;
            }
            Ok(())
        }
        .await;
        match result {
            Ok(()) => report.matched.push(key),
            Err(StorageError::Integrity | StorageError::Key) => report.conflicts.push(key),
            Err(error) => return Err(error),
        }
    }
    Ok(report)
}

fn segment_keys(names: Vec<String>) -> std::collections::BTreeSet<String> {
    names
        .into_iter()
        .filter_map(|name| {
            if let Some(stem) = name.strip_suffix(".json") {
                Some(format!("{stem}.zst"))
            } else {
                name.ends_with(".zst").then_some(name)
            }
        })
        .collect()
}
