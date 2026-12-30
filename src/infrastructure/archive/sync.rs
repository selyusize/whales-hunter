use super::{
    gap::read_marker,
    journal_catalog,
    journal_catalog::read_data,
    manifest::{MAX_MANIFEST_BYTES, Manifest, SEGMENT_RESERVATION, manifest_key},
    reader::decode_segment,
};
use crate::observation::port::history_storage::{HistoryStorage, StorageError};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::time::SystemTime;
use time::OffsetDateTime;

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CachedVerification {
    pub key: String,
    #[serde(with = "time::serde::rfc3339::option")]
    pub verified_at: Option<OffsetDateTime>,
}

#[derive(Default, Debug, Serialize)]
pub struct SyncReport {
    pub uploaded: Vec<String>,
    pub matched: Vec<String>,
    pub pending: Vec<String>,
    pub conflicts: Vec<String>,
    pub gaps: Vec<String>,
    pub open_journals: Vec<String>,
    pub verified: usize,
    pub cached: Vec<CachedVerification>,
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
    Cached(CachedVerification),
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
        let names = self.local.list().await?;
        for key in names.iter().filter(|name| name.ends_with(".gap")) {
            report.gaps.push(key.clone());
            let result = async {
                let bytes = read_marker(self.local, key)
                    .await?
                    .ok_or(StorageError::Integrity)?;
                if let Some(remote) = read_marker(self.remote, key).await? {
                    if remote != bytes {
                        return Err(StorageError::Integrity);
                    }
                    return Ok(false);
                }
                let created = self.remote.create(key, bytes.clone()).await?;
                let remote = read_marker(self.remote, key)
                    .await?
                    .ok_or(StorageError::Unavailable)?;
                if remote != bytes {
                    return Err(StorageError::Integrity);
                }
                Ok(created)
            }
            .await;
            match result {
                Ok(true) => report.uploaded.push(key.clone()),
                Ok(false) => report.matched.push(key.clone()),
                Err(StorageError::Integrity | StorageError::Key) => {
                    report.conflicts.push(key.clone())
                }
                Err(_) => {
                    if let Some(meta) = self.local.metadata(key).await? {
                        report.pending_bytes = report.pending_bytes.saturating_add(meta.size);
                        report.oldest_pending_seconds = report.oldest_pending_seconds.max(
                            now.duration_since(meta.modified)
                                .unwrap_or_default()
                                .as_secs(),
                        );
                    }
                    report.pending.push(key.clone());
                }
            }
        }
        for key in segment_keys(&names) {
            let name = manifest_key(&key)?;
            let Some(meta) = self.local.metadata(&key).await? else {
                tracing::error!(%key, "Нет данных для локального манифеста");
                report.conflicts.push(key);
                continue;
            };
            match self.copy(&key, &name, meta.size).await {
                Ok(Outcome::Cached(stamp)) => report.cached.push(stamp),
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
        for key in journal_catalog::keys(&names) {
            let Some(meta) = self.local.metadata(&key).await? else {
                report.conflicts.push(key);
                continue;
            };
            let manifest = journal_catalog::manifest_key(&key)?;
            let result = if names.contains(&manifest) {
                self.copy_journal(&key, &names).await
            } else {
                report.open_journals.push(key.clone());
                Err(StorageError::Unavailable)
            };
            match result {
                Ok(Outcome::Cached(stamp)) => report.cached.push(stamp),
                Ok(Outcome::Uploaded) => report.uploaded.push(key),
                Ok(Outcome::Matched) => report.matched.push(key),
                Err(StorageError::Integrity | StorageError::Key) => report.conflicts.push(key),
                Err(error) => {
                    tracing::warn!(%key,%error,"Контрольный журнал ожидает закрытия или повторной выгрузки");
                    for name in names
                        .iter()
                        .filter(|n| journal_catalog::part_base(n) == Some(key.as_str()))
                    {
                        if let Some(part) = self.local.metadata(name).await? {
                            report.pending_bytes = report.pending_bytes.saturating_add(part.size);
                        }
                    }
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

    async fn copy_journal(&self, key: &str, names: &[String]) -> Result<Outcome, StorageError> {
        let manifest = journal_catalog::read_manifest(self.local, key)
            .await?
            .ok_or(StorageError::Unavailable)?;
        if !manifest.layout_matches(names) {
            return Err(StorageError::Integrity);
        }
        let canonical = serde_json::to_vec(&manifest).map_err(|_| StorageError::Integrity)?;
        let stamp = hex::encode(
            Sha256::new()
                .chain_update(self.destination)
                .chain_update([0])
                .chain_update(b"control-journal")
                .chain_update(&canonical)
                .finalize(),
        );
        let mark = format!("live/.verified/{stamp}");
        if let Some(stamp) = cached(self.local, &mark, key).await? {
            return Ok(Outcome::Cached(stamp));
        }
        let remote_manifest = journal_catalog::read_manifest(self.remote, key).await?;
        if remote_manifest
            .as_ref()
            .is_some_and(|remote| remote != &manifest)
        {
            return Err(StorageError::Integrity);
        }
        let created =
            journal_catalog::read_verified(self.local, &manifest, Some(self.remote)).await?;
        journal_catalog::read_verified(self.remote, &manifest, None).await?;
        if !manifest.layout_matches(&self.remote.list().await?) {
            return Err(StorageError::Integrity);
        }
        if remote_manifest.is_none() {
            self.remote
                .create(&journal_catalog::manifest_key(key)?, canonical)
                .await?;
        }
        if journal_catalog::read_manifest(self.remote, key).await? != Some(manifest) {
            return Err(StorageError::Integrity);
        }
        save_stamp(self.local, &mark, key).await?;
        Ok(if created {
            Outcome::Uploaded
        } else {
            Outcome::Matched
        })
    }

    async fn copy(&self, key: &str, name: &str, size: u64) -> Result<Outcome, StorageError> {
        let raw = read_data(self.local, name, MAX_MANIFEST_BYTES)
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
        if let Some(stamp) = cached(self.local, &mark, key).await? {
            return Ok(Outcome::Cached(stamp));
        }

        let data = read_data(self.local, key, size)
            .await?
            .ok_or(StorageError::Integrity)?;
        let check = manifest.clone();
        let data = tokio::task::spawn_blocking(move || {
            decode_segment(check, &data).map_err(|_| StorageError::Integrity)?;
            Ok::<_, StorageError>(data)
        })
        .await
        .map_err(std::io::Error::other)??;

        let published = read_data(self.remote, name, MAX_MANIFEST_BYTES).await?;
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
        let copy = read_data(self.remote, key, size)
            .await?
            .ok_or(StorageError::Unavailable)?;
        manifest.verify(&copy)?;
        if published.is_none() {
            self.remote.create(name, canonical).await?;
        }
        let confirmed = read_data(self.remote, name, MAX_MANIFEST_BYTES)
            .await?
            .ok_or(StorageError::Unavailable)?;
        if Manifest::parse(&confirmed, key, size)? != manifest {
            return Err(StorageError::Integrity);
        }
        save_stamp(self.local, &mark, key).await?;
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
    remote: Option<&dyn HistoryStorage>,
) -> Result<SyncReport, StorageError> {
    let locals = local.list().await?;
    let remotes = match remote {
        Some(store) => store.list().await?,
        None => Vec::new(),
    };
    let mut keys = segment_keys(&locals);
    keys.extend(segment_keys(&remotes));
    let stores: Vec<_> = std::iter::once(local).chain(remote).collect();
    let mut report = SyncReport::default();
    let gaps: std::collections::BTreeSet<_> = locals
        .iter()
        .chain(&remotes)
        .filter(|key| key.ends_with(".gap"))
        .cloned()
        .collect();
    report.gaps.extend(gaps.iter().cloned());
    for key in gaps {
        let result = async {
            let mut first = None;
            for store in &stores {
                let bytes = read_marker(*store, &key)
                    .await?
                    .ok_or(StorageError::Integrity)?;
                if first.as_ref().is_some_and(|previous| previous != &bytes) {
                    return Err(StorageError::Integrity);
                }
                first = Some(bytes);
            }
            Ok(())
        }
        .await;
        match result {
            Ok(()) => {
                if remote.is_some() {
                    report.matched.push(key);
                } else {
                    report.verified += 1;
                }
            }
            Err(StorageError::Integrity | StorageError::Key) => report.conflicts.push(key),
            Err(error) => return Err(error),
        }
    }
    for key in locals
        .iter()
        .chain(&remotes)
        .filter(|key| key.ends_with(".part"))
    {
        let marker = format!("{}.gap", key.trim_end_matches(".part"));
        if !report.gaps.contains(&marker) && !report.conflicts.contains(key) {
            report.conflicts.push(key.clone());
        }
    }
    let mut ranges = journal_catalog::RawRanges::new();
    for key in keys {
        let name = manifest_key(&key)?;
        let result = async {
            let mut first = None;
            let mut raw_range = None;
            for store in &stores {
                let raw = read_data(*store, &name, MAX_MANIFEST_BYTES)
                    .await?
                    .ok_or(StorageError::Integrity)?;
                let data = read_data(*store, &key, SEGMENT_RESERVATION)
                    .await?
                    .ok_or(StorageError::Integrity)?;
                let manifest = Manifest::parse(&raw, &key, data.len() as u64)?;
                if first.as_ref().is_some_and(|m| m != &manifest) {
                    return Err(StorageError::Integrity);
                }
                first = Some(manifest.clone());
                if raw_range.is_none() {
                    let checked = tokio::task::spawn_blocking(move || {
                        let decoded =
                            decode_segment(manifest, &data).map_err(|_| StorageError::Integrity)?;
                        let first = decoded.frames.first().ok_or(StorageError::Integrity)?;
                        let last = decoded.frames.last().ok_or(StorageError::Integrity)?;
                        Ok::<_, StorageError>((
                            (first.venue.into(), first.session_id),
                            (first.sequence, last.sequence),
                        ))
                    })
                    .await
                    .map_err(std::io::Error::other)??;
                    raw_range = Some(checked);
                } else {
                    tokio::task::spawn_blocking(move || manifest.verify(&data))
                        .await
                        .map_err(std::io::Error::other)??;
                }
            }
            raw_range.ok_or(StorageError::Integrity)
        }
        .await;
        match result {
            Ok((session, range)) => {
                ranges.entry(session).or_default().push(range);
                if remote.is_some() {
                    report.matched.push(key);
                } else {
                    report.verified += 1;
                }
            }
            Err(StorageError::Integrity | StorageError::Key) => report.conflicts.push(key),
            Err(error) => return Err(error),
        }
    }
    for intervals in ranges.values_mut() {
        intervals.sort_unstable();
    }
    let mut journals = journal_catalog::keys(&locals);
    journals.extend(journal_catalog::keys(&remotes));
    for key in journals {
        let result = async {
            let mut first = None;
            for store in &stores {
                let manifest = journal_catalog::read_manifest(*store, &key)
                    .await?
                    .ok_or(StorageError::Integrity)?;
                if first.as_ref().is_some_and(|previous| previous != &manifest) {
                    return Err(StorageError::Integrity);
                }
                if !manifest.layout_matches(&locals)
                    || (remote.is_some() && !manifest.layout_matches(&remotes))
                {
                    return Err(StorageError::Integrity);
                }
                journal_catalog::read_verified(*store, &manifest, None).await?;
                manifest.require_raw_ranges(&ranges)?;
                first = Some(manifest);
            }
            Ok(())
        }
        .await;
        match result {
            Ok(()) => {
                if remote.is_some() {
                    report.matched.push(key);
                } else {
                    report.verified += 1;
                }
            }
            Err(StorageError::Integrity | StorageError::Key) => report.conflicts.push(key),
            Err(error) => return Err(error),
        }
    }
    Ok(report)
}

fn segment_keys(names: &[String]) -> std::collections::BTreeSet<String> {
    let all: std::collections::HashSet<_> = names.iter().map(String::as_str).collect();
    names
        .iter()
        .filter_map(|name| {
            if let Some(stem) = name.strip_suffix(".json") {
                Some(format!("{stem}.zst"))
            } else if let Some(stem) = name.strip_suffix(".zst") {
                if all.contains(format!("{stem}.gap").as_str())
                    && !all.contains(format!("{stem}.json").as_str())
                {
                    // Незавершённый orphan представлен gap, не публикуем его байты как сегмент.
                    None
                } else {
                    Some(name.clone())
                }
            } else {
                None
            }
        })
        .collect()
}

async fn cached(
    local: &dyn HistoryStorage,
    mark: &str,
    key: &str,
) -> Result<Option<CachedVerification>, StorageError> {
    let Some(meta) = local.metadata(mark).await? else {
        return Ok(None);
    };
    // Старые пустые отметки не содержат даты проверки.
    if meta.size == 0 {
        return Ok(Some(CachedVerification {
            key: key.into(),
            verified_at: None,
        }));
    }
    if meta.size > 4096 {
        return Err(StorageError::Integrity);
    }
    let bytes = local.read(mark).await?.ok_or(StorageError::Unavailable)?;
    let stamp: CachedVerification =
        serde_json::from_slice(&bytes).map_err(|_| StorageError::Integrity)?;
    if stamp.key != key || stamp.verified_at.is_none() {
        return Err(StorageError::Integrity);
    }
    Ok(Some(stamp))
}

async fn save_stamp(local: &dyn HistoryStorage, mark: &str, key: &str) -> Result<(), StorageError> {
    let stamp = CachedVerification {
        key: key.into(),
        verified_at: Some(OffsetDateTime::now_utc()),
    };
    local
        .create(
            mark,
            serde_json::to_vec(&stamp).map_err(|_| StorageError::Integrity)?,
        )
        .await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::infrastructure::archive::{gap, local::Local};
    use std::fs;

    #[tokio::test]
    async fn copied_gap_remains_visible_and_conflict_is_never_overwritten()
    -> Result<(), Box<dyn std::error::Error>> {
        let local = tempfile::tempdir()?;
        let remote = tempfile::tempdir()?;
        for dir in [&local, &remote] {
            fs::create_dir(dir.path().join("live"))?;
        }
        let stem = format!("binance-{}-0000000000000007", uuid::Uuid::new_v4());
        let live = local.path().join("live");
        let raw = live.join(format!("{stem}.zst"));
        fs::write(&raw, b"unpublished")?;
        gap::recover(&live)?;
        let marker = raw.with_extension("gap");
        let content = fs::read(&marker)?;
        gap::recover(&live)?;
        assert_eq!(fs::read(&marker)?, content);
        let source = Local::new(local.path().into());
        let target = Local::new(remote.path().into());
        let key = format!("live/{stem}.gap");
        let report = audit(&source, Some(&target)).await?;
        assert_eq!(report.conflicts.as_slice(), std::slice::from_ref(&key));
        let synced = HistorySync::new(&source, &target, "mock")
            .sync_pending()
            .await?;
        assert_eq!(synced.uploaded.as_slice(), std::slice::from_ref(&key));
        assert_eq!(synced.gaps.as_slice(), std::slice::from_ref(&key));
        assert_eq!(target.list().await?.as_slice(), std::slice::from_ref(&key));
        let report = audit(&source, Some(&target)).await?;
        assert_eq!(report.matched.as_slice(), std::slice::from_ref(&key));
        assert_eq!(report.gaps.as_slice(), std::slice::from_ref(&key));
        assert!(report.conflicts.is_empty());
        let other = remote.path().join(&key);
        let mut modified: serde_json::Value = serde_json::from_slice(&content)?;
        modified["observed_bytes"] = serde_json::json!(1000);
        let changed = serde_json::to_vec(&modified)?;
        fs::write(&other, &changed)?;
        let report = audit(&source, Some(&target)).await?;
        assert_eq!(report.conflicts.as_slice(), std::slice::from_ref(&key));
        let report = HistorySync::new(&source, &target, "mock")
            .sync_pending()
            .await?;
        assert_eq!(report.conflicts, [key]);
        assert_eq!(fs::read(other)?, changed);
        assert_eq!(fs::read(marker)?, content);
        assert_eq!(fs::read(raw)?, b"unpublished");
        Ok(())
    }
}
