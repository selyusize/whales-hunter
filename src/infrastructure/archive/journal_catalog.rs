use super::{gap::mark_unfinished_journal, manifest::valid_key};
use crate::{
    Error, HistoryStorage, StorageError,
    infrastructure::journal::{format, reader::JournalReader},
    observation::entity::{
        journal_input::journal_input::CapturedInput, market_event::market_event::MarketVenue,
    },
};
use serde::{Deserialize, Serialize};
use sha2::Digest;
use std::{
    collections::{BTreeMap, BTreeSet, HashSet},
    fs::{self, File},
    io::{BufRead, BufReader, Write},
    path::{Path, PathBuf},
};
use uuid::Uuid;

const MAX_SESSIONS: usize = 32768;
pub(super) type RawRanges = BTreeMap<(MarketVenue, Uuid), Vec<(u64, u64)>>;
// Включает до 8192 ключей частей помимо таблицы сессий.
const MAX_MANIFEST: u64 = 16 * 1024 * 1024;
pub(super) const SUFFIX: &str = ".control.ndjson";
pub(super) const MANIFEST_SUFFIX: &str = ".control.manifest";

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct SessionRef {
    venue: MarketVenue,
    session_id: Uuid,
    first_event_frame: Option<u64>,
    last_event_frame: Option<u64>,
    normalized_events: u64,
    subscribed: bool,
    inputs: u64,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct JournalManifest {
    version: u32,
    key: String,
    stored_bytes: u64,
    sha256: String,
    profile_sha256: String,
    records: u64,
    chain_sha256: String,
    sessions: Vec<SessionRef>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    parts: Vec<Part>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Part {
    key: String,
    stored_bytes: u64,
    sha256: String,
    records_through: u64,
    chain_sha256: String,
}

fn part_key(key: &str, index: usize) -> String {
    if index == 0 {
        key.into()
    } else {
        format!("{key}.{index:06}")
    }
}

pub(super) fn part_base(name: &str) -> Option<&str> {
    let (base, number) = name.rsplit_once('.')?;
    (base.ends_with(SUFFIX) && number.len() == 6 && number.bytes().all(|b| b.is_ascii_digit()))
        .then_some(base)
}

pub(super) fn manifest_key(key: &str) -> Result<String, StorageError> {
    if !valid_key(key) || !key.ends_with(SUFFIX) {
        return Err(StorageError::Key);
    }
    Ok(format!("{}.manifest", key.trim_end_matches(".ndjson")))
}

pub(super) fn keys(names: &[String]) -> BTreeSet<String> {
    let names: HashSet<_> = names.iter().map(String::as_str).collect();
    names
        .iter()
        .filter_map(|name| {
            let name = part_base(name).unwrap_or(name);
            if let Some(stem) = name.strip_suffix(MANIFEST_SUFFIX) {
                Some(format!("{stem}{SUFFIX}"))
            } else if let Some(stem) = name
                .strip_suffix(".ndjson")
                .filter(|_| name.ends_with(SUFFIX))
            {
                if names.contains(format!("{stem}.gap").as_str())
                    && !names.contains(format!("{stem}.manifest").as_str())
                {
                    None
                } else {
                    Some(name.to_owned())
                }
            } else {
                None
            }
        })
        .collect()
}

#[derive(Default)]
struct Scan {
    reader: JournalReader,
    sessions: BTreeMap<(MarketVenue, Uuid), SessionRef>,
    parts: Vec<Part>,
}

impl Scan {
    fn push(
        &mut self,
        key: &str,
        data: impl BufRead,
        mut consume: impl FnMut(format::Entry) -> Result<(), Error>,
    ) -> Result<(), Error> {
        if self.parts.len() >= format::MAX_PARTS {
            return Err(Error::Capacity);
        }
        let start = self.reader.bytes;
        let sessions = &mut self.sessions;
        let sha256 = self.reader.read_part(data, |entry| {
            if let format::Entry::Record(record) = &entry {
                let (venue, session_id) = record.input.session();
                if !sessions.contains_key(&(venue, session_id)) && sessions.len() >= MAX_SESSIONS {
                    return Err(Error::Capacity);
                }
                let row = sessions.entry((venue, session_id)).or_insert(SessionRef {
                    venue,
                    session_id,
                    first_event_frame: None,
                    last_event_frame: None,
                    normalized_events: 0,
                    subscribed: false,
                    inputs: 0,
                });
                row.inputs += 1;
                row.subscribed |= matches!(
                    record.input,
                    CapturedInput::Subscribed { .. } | CapturedInput::SubscribedAt { .. }
                );
                if let Some(event) = record.input.event() {
                    let seq = event.frame_sequence;
                    if seq == 0 {
                        return Err(Error::Integrity);
                    }
                    row.first_event_frame =
                        Some(row.first_event_frame.map_or(seq, |first| first.min(seq)));
                    row.last_event_frame =
                        Some(row.last_event_frame.map_or(seq, |last| last.max(seq)));
                    row.normalized_events += 1;
                }
            }
            consume(entry)
        })?;
        self.parts.push(Part {
            key: part_key(key, self.parts.len()),
            stored_bytes: self.reader.bytes - start,
            sha256,
            records_through: self.reader.count,
            chain_sha256: self.reader.chain.clone(),
        });
        Ok(())
    }

    fn finish(mut self, key: &str) -> Result<JournalManifest, Error> {
        self.reader.verify_footer()?;
        if self.parts.len() == 1 {
            self.parts.clear();
        }
        Ok(JournalManifest {
            version: if self.parts.is_empty() { 1 } else { 2 },
            key: key.into(),
            stored_bytes: self.reader.bytes,
            sha256: hex::encode(self.reader.sha256.finalize()),
            profile_sha256: self.reader.profile_sha256,
            records: self.reader.count,
            chain_sha256: self.reader.chain,
            sessions: self.sessions.into_values().collect(),
            parts: self.parts,
        })
    }
}

impl JournalManifest {
    pub(super) fn parse(bytes: &[u8], key: &str) -> Result<Self, StorageError> {
        manifest_key(key)?;
        if bytes.len() as u64 > MAX_MANIFEST {
            return Err(StorageError::Integrity);
        }
        let manifest: Self = serde_json::from_slice(bytes).map_err(|_| StorageError::Integrity)?;
        if !matches!(
            (manifest.version, manifest.parts.len()),
            (1, 0) | (2, 2..=format::MAX_PARTS)
        ) || manifest.key != key
            || manifest.stored_bytes == 0
            || manifest.stored_bytes > format::MAX_BYTES
            || manifest.records > format::MAX_RECORDS
            || manifest.sessions.len() > MAX_SESSIONS
            || !format::valid_digest(&manifest.sha256)
            || !format::valid_digest(&manifest.profile_sha256)
            || !format::valid_digest(&manifest.chain_sha256)
        {
            return Err(StorageError::Integrity);
        }
        let mut total = 0u64;
        for (index, part) in manifest.parts.iter().enumerate() {
            if part.key != part_key(key, index)
                || part.stored_bytes == 0
                || !format::valid_digest(&part.sha256)
                || !format::valid_digest(&part.chain_sha256)
                || part.records_through > manifest.records
            {
                return Err(StorageError::Integrity);
            }
            total = total
                .checked_add(part.stored_bytes)
                .ok_or(StorageError::Integrity)?;
        }
        if manifest.version == 2 && total != manifest.stored_bytes {
            return Err(StorageError::Integrity);
        }
        Ok(manifest)
    }

    pub(super) fn require_raw_ranges(&self, ranges: &RawRanges) -> Result<(), StorageError> {
        for row in &self.sessions {
            let first = if row.subscribed {
                Some(1)
            } else {
                row.first_event_frame
            };
            let Some(first) = first else {
                continue;
            };
            let last = row.last_event_frame.unwrap_or(first);
            let mut cursor = first;
            let source = ranges
                .get(&(row.venue, row.session_id))
                .ok_or(StorageError::Integrity)?;
            let mut complete = false;
            for &(start, end) in source {
                if end < cursor {
                    continue;
                }
                if start > cursor {
                    break;
                }
                if end >= last {
                    complete = true;
                    break;
                }
                cursor = end.checked_add(1).ok_or(StorageError::Integrity)?;
            }
            if !complete {
                return Err(StorageError::Integrity);
            }
        }
        Ok(())
    }

    pub(super) fn layout_matches(&self, names: &[String]) -> bool {
        let actual: HashSet<_> = names
            .iter()
            .map(String::as_str)
            .filter(|name| part_base(name) == Some(self.key.as_str()))
            .collect();
        actual.len() == self.parts.len().saturating_sub(1)
            && self
                .parts
                .iter()
                .skip(1)
                .all(|p| actual.contains(p.key.as_str()))
    }
}

pub(super) async fn read_data(
    store: &dyn HistoryStorage,
    key: &str,
    limit: u64,
) -> Result<Option<Vec<u8>>, StorageError> {
    let Some(meta) = store.metadata(key).await? else {
        return Ok(None);
    };
    if meta.size == 0 || meta.size > limit {
        return Err(StorageError::Integrity);
    }
    let bytes = store.read(key).await?.ok_or(StorageError::Unavailable)?;
    if bytes.len() as u64 != meta.size {
        return Err(StorageError::Integrity);
    }
    Ok(Some(bytes))
}

pub(super) async fn read_manifest(
    store: &dyn HistoryStorage,
    key: &str,
) -> Result<Option<JournalManifest>, StorageError> {
    let name = manifest_key(key)?;
    read_data(store, &name, MAX_MANIFEST)
        .await?
        .map(|bytes| JournalManifest::parse(&bytes, key))
        .transpose()
}

// Для обеих копий пересчитываем один и тот же индекс. В памяти находится
// только текущая часть. Публикация индекса возможна после проверки обеих копий.
pub(super) async fn read_verified(
    store: &dyn HistoryStorage,
    expected: &JournalManifest,
    copy_to: Option<&dyn HistoryStorage>,
) -> Result<bool, StorageError> {
    let mut scan = Scan::default();
    let mut created = false;
    for index in 0..expected.parts.len().max(1) {
        let part = expected.parts.get(index);
        let key = part_key(&expected.key, index);
        let size = part.map_or(expected.stored_bytes, |p| p.stored_bytes);
        let bytes = read_data(store, &key, size)
            .await?
            .ok_or(StorageError::Integrity)?;
        let base = expected.key.clone();
        let (updated, bytes) = tokio::task::spawn_blocking(move || {
            scan.push(&base, bytes.as_slice(), |_| Ok(()))
                .map_err(|_| StorageError::Integrity)?;
            Ok::<_, StorageError>((scan, bytes))
        })
        .await
        .map_err(std::io::Error::other)??;
        scan = updated;
        if part.is_some() && scan.parts.last() != part {
            return Err(StorageError::Integrity);
        }
        if index + 1 == expected.parts.len().max(1)
            && std::mem::take(&mut scan)
                .finish(&expected.key)
                .map_err(|_| StorageError::Integrity)?
                != *expected
        {
            return Err(StorageError::Integrity);
        }
        if let Some(remote) = copy_to
            && remote.metadata(&key).await?.is_none()
        {
            created |= remote.create(&key, bytes).await?;
        }
    }
    Ok(created)
}

pub(crate) fn managed_path(dir: &Path, path: &Path) -> Result<Option<PathBuf>, Error> {
    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."))
        .canonicalize()?;
    let root = dir.canonicalize()?;
    if parent.starts_with(&root) {
        let name = path
            .file_name()
            .and_then(|n| n.to_str())
            .ok_or(Error::Integrity)?;
        if parent != root || manifest_key(&format!("live/{name}")).is_err() {
            return Err(Error::Config(
                "Журнал в live должен называться *.control.ndjson и лежать в корне live".into(),
            ));
        }
        Ok(Some(parent.join(name)))
    } else {
        Ok(None)
    }
}

fn scan_files(
    path: &Path,
    expected: Option<&JournalManifest>,
    mut consume: impl FnMut(format::Entry) -> Result<(), Error>,
) -> Result<JournalManifest, Error> {
    let name = path
        .file_name()
        .and_then(|n| n.to_str())
        .ok_or(Error::Integrity)?;
    let key = format!("live/{name}");
    let mut count = 1;
    if name.ends_with(SUFFIX) {
        let dir = path
            .parent()
            .filter(|d| !d.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."));
        for item in fs::read_dir(dir)? {
            if part_base(&item?.file_name().to_string_lossy()) == Some(name) {
                count += 1;
            }
        }
    }
    if count > format::MAX_PARTS || expected.is_some_and(|m| count != m.parts.len().max(1)) {
        return Err(Error::Integrity);
    }
    let mut scan = Scan::default();
    for index in 0..count {
        let file_path = path.with_file_name(part_key(name, index));
        let meta = match fs::symlink_metadata(&file_path) {
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Err(Error::Integrity),
            result => result?,
        };
        if !meta.is_file() || meta.len() > format::MAX_BYTES - scan.reader.bytes {
            return Err(Error::Integrity);
        }
        let file = File::open(file_path)?;
        scan.push(&key, BufReader::new(&file), &mut consume)?;
        if let Some(part) = expected.and_then(|m| m.parts.get(index))
            && scan.parts.last() != Some(part)
        {
            return Err(Error::Integrity);
        }
    }
    let manifest = scan.finish(&key)?;
    if expected.is_some_and(|m| m != &manifest) {
        return Err(Error::Integrity);
    }
    Ok(manifest)
}

pub(crate) struct ReplayProof {
    pub records: u64,
    pub final_sha256: String,
    pub profile_sha256: String,
    pub journal_sha256: String,
    pub managed_key: Option<String>,
}

pub(crate) fn replay(
    path: &Path,
    consume: impl FnMut(format::Entry) -> Result<(), Error>,
) -> Result<ReplayProof, Error> {
    let name = path
        .file_name()
        .and_then(|n| n.to_str())
        .ok_or(Error::Integrity)?;
    let index = path.with_extension("manifest");
    let expected = if name.ends_with(SUFFIX) && index.try_exists()? {
        let meta = fs::symlink_metadata(&index)?;
        if !meta.is_file() || meta.len() > MAX_MANIFEST {
            return Err(Error::Integrity);
        }
        Some(JournalManifest::parse(
            &fs::read(index)?,
            &format!("live/{name}"),
        )?)
    } else {
        None
    };
    let manifest = scan_files(path, expected.as_ref(), consume)?;
    if manifest.version == 2 && expected.is_none() {
        return Err(Error::Integrity);
    }
    Ok(ReplayProof {
        records: manifest.records,
        final_sha256: manifest.chain_sha256,
        profile_sha256: manifest.profile_sha256,
        journal_sha256: manifest.sha256,
        managed_key: expected.map(|manifest| manifest.key),
    })
}

fn publish(path: &Path, manifest: &JournalManifest) -> Result<(), Error> {
    let dir = path.parent().ok_or(Error::Integrity)?;
    let target = path.with_extension("manifest");
    for index in 0..manifest.parts.len().max(1) {
        let file = if index == 0 {
            path.to_owned()
        } else {
            path.with_added_extension(format!("{index:06}"))
        };
        File::open(file)?.sync_all()?;
    }
    let bytes = serde_json::to_vec(manifest)?;
    if bytes.len() as u64 > MAX_MANIFEST {
        return Err(Error::Capacity);
    }
    let mut temp = tempfile::NamedTempFile::new_in(dir)?;
    temp.write_all(&bytes)?;
    temp.as_file().sync_all()?;
    temp.persist_noclobber(&target).map_err(|e| e.error)?;
    File::open(dir)?.sync_all()?;
    Ok(())
}

pub(crate) fn close(path: &Path) -> Result<(), Error> {
    publish(path, &scan_files(path, None, |_| Ok(()))?)
}

pub(crate) fn recover(dir: &Path) -> Result<(), Error> {
    let mut journals = BTreeMap::new();
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        if !entry.file_type()?.is_file() {
            continue;
        }
        let name = entry.file_name();
        let Some(name) = name.to_str() else { continue };
        let base = part_base(name).unwrap_or(name);
        if base.ends_with(SUFFIX) {
            let bytes = journals.entry(dir.join(base)).or_insert(0u64);
            *bytes = bytes
                .checked_add(entry.metadata()?.len())
                .ok_or(Error::Capacity)?;
        }
    }
    for (path, observed_bytes) in journals {
        if path.with_extension("manifest").try_exists()?
            || path.with_extension("gap").try_exists()?
        {
            continue;
        }
        match close(&path) {
            Ok(()) => {}
            Err(Error::Integrity | Error::Json(_) | Error::Capacity) => {
                mark_unfinished_journal(&path, observed_bytes)?
            }
            Err(error) => return Err(error),
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn manifest_budget_fits_all_sessions_and_parts() -> Result<(), Error> {
        let session = SessionRef {
            venue: MarketVenue::Hyperliquid,
            session_id: Uuid::nil(),
            first_event_frame: Some(u64::MAX),
            last_event_frame: Some(u64::MAX),
            normalized_events: format::MAX_RECORDS,
            subscribed: false,
            inputs: format::MAX_RECORDS,
        };
        let key = format!("live/{}.control.ndjson", "a".repeat(233));
        let part = Part {
            key: part_key(&key, format::MAX_PARTS - 1),
            stored_bytes: format::MAX_BYTES,
            sha256: "a".repeat(64),
            records_through: format::MAX_RECORDS,
            chain_sha256: "a".repeat(64),
        };
        let manifest = JournalManifest {
            version: 2,
            key,
            stored_bytes: format::MAX_BYTES,
            sha256: "a".repeat(64),
            profile_sha256: "a".repeat(64),
            records: format::MAX_RECORDS,
            chain_sha256: "a".repeat(64),
            sessions: vec![],
            parts: vec![],
        };
        let upper_bound = serde_json::to_vec(&manifest)?.len()
            + (serde_json::to_vec(&session)?.len() + 1) * MAX_SESSIONS
            + (serde_json::to_vec(&part)?.len() + 1) * format::MAX_PARTS;
        assert!(upper_bound as u64 <= MAX_MANIFEST, "{upper_bound}");
        Ok(())
    }
}
