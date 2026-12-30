use super::{gap::mark_unfinished_journal, manifest::valid_key};
use crate::{
    Error, HistoryStorage, StorageError,
    infrastructure::journal::{format, reader::JournalReader},
    observation::entity::{
        journal_input::journal_input::CapturedInput, market_event::market_event::MarketVenue,
    },
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet, HashSet},
    fs::{self, File},
    io::Write,
    path::{Path, PathBuf},
};
use uuid::Uuid;

const MAX_SESSIONS: usize = 32768;
pub(super) type RawRanges = BTreeMap<(MarketVenue, Uuid), Vec<(u64, u64)>>;
const MAX_MANIFEST: u64 = 8 * 1024 * 1024;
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
                    Some((*name).to_owned())
                }
            } else {
                None
            }
        })
        .collect()
}

impl JournalManifest {
    fn scan(key: &str, data: &[u8]) -> Result<Self, Error> {
        manifest_key(key)?;
        let mut reader = JournalReader::from_reader(data, data.len() as u64)?;
        let profile_sha256 = reader.profile_sha256.clone();
        let mut sessions = BTreeMap::new();
        while let Some(record) = reader.read_next()? {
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
                row.last_event_frame = Some(row.last_event_frame.map_or(seq, |last| last.max(seq)));
                row.normalized_events += 1;
            }
        }
        let (records, chain_sha256) = reader.verified_summary()?;
        Ok(Self {
            version: 1,
            key: key.into(),
            stored_bytes: data.len() as u64,
            sha256: hex::encode(Sha256::digest(data)),
            profile_sha256,
            records,
            chain_sha256,
            sessions: sessions.into_values().collect(),
        })
    }

    pub(super) fn parse(bytes: &[u8], key: &str) -> Result<Self, StorageError> {
        manifest_key(key)?;
        if bytes.len() as u64 > MAX_MANIFEST {
            return Err(StorageError::Integrity);
        }
        let manifest: Self = serde_json::from_slice(bytes).map_err(|_| StorageError::Integrity)?;
        if manifest.version != 1
            || manifest.key != key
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

    pub(super) fn verify(&self, bytes: &[u8]) -> Result<(), StorageError> {
        if self.stored_bytes != bytes.len() as u64
            || Self::scan(&self.key, bytes).map_err(|_| StorageError::Integrity)? != *self
        {
            return Err(StorageError::Integrity);
        }
        Ok(())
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

pub(super) async fn read_verified(
    store: &dyn HistoryStorage,
    key: &str,
    expected: &JournalManifest,
) -> Result<Vec<u8>, StorageError> {
    let bytes = read_data(store, key, expected.stored_bytes)
        .await?
        .ok_or(StorageError::Integrity)?;
    let check = expected.clone();
    tokio::task::spawn_blocking(move || {
        check.verify(&bytes)?;
        Ok(bytes)
    })
    .await
    .map_err(std::io::Error::other)?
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

fn describe(path: &Path) -> Result<JournalManifest, Error> {
    let meta = fs::symlink_metadata(path)?;
    if !meta.is_file() || meta.len() > format::MAX_BYTES {
        return Err(Error::Integrity);
    }
    let name = path
        .file_name()
        .and_then(|n| n.to_str())
        .ok_or(Error::Integrity)?;
    JournalManifest::scan(&format!("live/{name}"), &fs::read(path)?)
}

fn publish(path: &Path, manifest: &JournalManifest) -> Result<(), Error> {
    let dir = path.parent().ok_or(Error::Integrity)?;
    let target = path.with_extension("manifest");
    File::open(path)?.sync_all()?;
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
    publish(path, &describe(path)?)
}

pub(crate) fn recover(dir: &Path) -> Result<(), Error> {
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        if !entry.file_type()?.is_file() || !entry.file_name().to_string_lossy().ends_with(SUFFIX) {
            continue;
        }
        let path = entry.path();
        if path.with_extension("manifest").try_exists()?
            || path.with_extension("gap").try_exists()?
        {
            continue;
        }
        match describe(&path) {
            Ok(manifest) => publish(&path, &manifest)?,
            Err(Error::Integrity | Error::Json(_) | Error::Capacity) => {
                mark_unfinished_journal(&path)?
            }
            Err(error) => return Err(error),
        }
    }
    Ok(())
}
