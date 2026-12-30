use super::{manifest::valid_key, reader::read_with_manifest};
use crate::{
    Error, HistoryStorage, StorageError,
    observation::entity::market_event::market_event::MarketVenue,
};
use serde::{Deserialize, Serialize};
use std::{
    fs::{self, File},
    io::Write,
    path::Path,
};
use uuid::Uuid;

const MAX_MARKER_BYTES: u64 = 64 * 1024;

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Reason {
    UnfinishedPart,
    UnpublishedSegment,
    LegacyMarker,
    UnfinishedJournal,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct GapManifest {
    version: u32,
    key: String,
    pub venue: Option<MarketVenue>,
    session_id: Option<Uuid>,
    first: Option<u64>,
    last: Option<u64>,
    reason: Reason,
    observed_bytes: Option<u64>,
}

fn identity(key: &str) -> (Option<MarketVenue>, Option<Uuid>, Option<u64>) {
    let Some(stem) = key
        .rsplit('/')
        .next()
        .and_then(|name| name.strip_suffix(".gap"))
    else {
        return (None, None, None);
    };
    let Some((venue, rest)) = stem.split_once('-') else {
        return (None, None, None);
    };
    let venue = match venue {
        "bybit" => MarketVenue::Bybit,
        "binance" => MarketVenue::Binance,
        "coinbase" => MarketVenue::Coinbase,
        "hyperliquid" => MarketVenue::Hyperliquid,
        _ => return (None, None, None),
    };
    let Some((session, first)) = rest.rsplit_once('-') else {
        return (None, None, None);
    };
    match (Uuid::parse_str(session), first.parse::<u64>()) {
        (Ok(session), Ok(first)) if first > 0 => (Some(venue), Some(session), Some(first)),
        _ => (None, None, None),
    }
}

impl GapManifest {
    pub fn parse(raw: &[u8], key: &str) -> Result<Self, StorageError> {
        if raw.len() as u64 > MAX_MARKER_BYTES || !valid_key(key) || !key.ends_with(".gap") {
            return Err(StorageError::Integrity);
        }
        let manifest: Self = serde_json::from_slice(raw).map_err(|_| StorageError::Integrity)?;
        if manifest.version != 1
            || manifest.key != key
            || (manifest.venue, manifest.session_id, manifest.first) != identity(key)
            || manifest.last.is_some()
            || (manifest.reason != Reason::LegacyMarker && manifest.observed_bytes.is_none())
        {
            return Err(StorageError::Integrity);
        }
        Ok(manifest)
    }

    pub fn description(&self) -> String {
        format!(
            "Аварийный разрыв {:?}, сессия {}, начало {}, конец неизвестен, {}",
            self.reason,
            self.session_id
                .map_or_else(|| "неизвестна".into(), |id| id.to_string()),
            self.first
                .map_or_else(|| "неизвестно".into(), |n| n.to_string()),
            self.key,
        )
    }

    pub fn read(path: &Path) -> Result<Self, Error> {
        let meta = fs::symlink_metadata(path)?;
        if !meta.is_file() || meta.len() > MAX_MARKER_BYTES {
            return Err(Error::Integrity);
        }
        let bytes = fs::read(path)?;
        let value: Self = serde_json::from_slice(&bytes)?;
        let filename = path
            .file_name()
            .and_then(|n| n.to_str())
            .ok_or(Error::Integrity)?;
        if !path.ends_with(&value.key) && value.key != format!("live/{filename}") {
            return Err(Error::Integrity);
        }
        Ok(Self::parse(&bytes, &value.key)?)
    }
}

fn write_gap(path: &Path, reason: Reason, observed_bytes: Option<u64>) -> Result<(), Error> {
    let parent = path.parent().ok_or(Error::Integrity)?;
    let name = path
        .file_name()
        .and_then(|n| n.to_str())
        .ok_or(Error::Integrity)?;
    let key = format!("live/{name}");
    if !valid_key(&key) {
        return Err(Error::Integrity);
    }
    let existing = match fs::symlink_metadata(path) {
        Ok(meta) if meta.is_file() => {
            if meta.len() > MAX_MARKER_BYTES {
                return Err(Error::Integrity);
            }
            if meta.len() != 0 {
                GapManifest::parse(&fs::read(path)?, &key)?;
                return Ok(());
            }
            true
        }
        Ok(_) => return Err(Error::Integrity),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => false,
        Err(e) => return Err(e.into()),
    };
    let (venue, session_id, first) = identity(&key);
    let manifest = GapManifest {
        version: 1,
        key,
        venue,
        session_id,
        first,
        last: None,
        reason,
        observed_bytes,
    };
    let mut temp = tempfile::NamedTempFile::new_in(parent)?;
    serde_json::to_writer(&mut temp, &manifest)?;
    temp.flush()?;
    temp.as_file().sync_all()?;
    if existing {
        temp.persist(path).map_err(|e| e.error)?;
    } else {
        temp.persist_noclobber(path).map_err(|e| e.error)?;
    }
    File::open(parent)?.sync_all()?;
    tracing::warn!(path=%path.display(),state="gap",reason=?reason,"Незавершённый сегмент");
    Ok(())
}

fn regular(path: &Path) -> Result<bool, Error> {
    match fs::symlink_metadata(path) {
        Ok(meta) if meta.is_file() => Ok(true),
        Ok(_) => Err(Error::Integrity),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(e) => Err(e.into()),
    }
}

pub(super) async fn read_marker(
    store: &dyn HistoryStorage,
    key: &str,
) -> Result<Option<Vec<u8>>, StorageError> {
    let Some(meta) = store.metadata(key).await? else {
        return Ok(None);
    };
    if meta.size == 0 || meta.size > MAX_MARKER_BYTES {
        return Err(StorageError::Integrity);
    }
    let bytes = store.read(key).await?.ok_or(StorageError::Unavailable)?;
    if bytes.len() as u64 != meta.size {
        return Err(StorageError::Integrity);
    }
    GapManifest::parse(&bytes, key)?;
    Ok(Some(bytes))
}

pub(super) fn mark_unfinished_journal(path: &Path, observed_bytes: u64) -> Result<(), Error> {
    write_gap(
        &path.with_extension("gap"),
        Reason::UnfinishedJournal,
        Some(observed_bytes),
    )
}

pub(crate) fn recover(dir: &Path) -> Result<(), Error> {
    let mut stems = std::collections::BTreeSet::new();
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        if entry.file_type()?.is_file()
            && entry
                .path()
                .extension()
                .is_some_and(|ext| ext == "zst" || ext == "part" || ext == "gap")
        {
            stems.insert(entry.path().with_extension("gap"));
        }
    }
    for stem in stems {
        let target = stem.with_extension("zst");
        let manifest = stem.with_extension("json");
        let temp = stem.with_extension("tmp");
        let part = stem.with_extension("part");
        let marker = stem.with_extension("gap");
        if regular(&target)?
            && !regular(&manifest)?
            && regular(&temp)?
            && read_with_manifest(&target, &temp).is_ok()
        {
            fs::hard_link(&temp, &manifest)?;
            File::open(dir)?.sync_all()?;
            fs::remove_file(&temp)?;
            File::open(dir)?.sync_all()?;
            tracing::info!(path=%target.display(), "Восстановлен манифест сегмента");
        }
        if regular(&part)? && regular(&target)? && regular(&manifest)? {
            use std::os::unix::fs::MetadataExt;
            let a = fs::metadata(&part)?;
            let b = fs::metadata(&target)?;
            if a.dev() == b.dev()
                && a.ino() == b.ino()
                && read_with_manifest(&target, &manifest).is_ok()
            {
                fs::remove_file(&part)?;
                File::open(dir)?.sync_all()?;
            }
        }
        if regular(&part)? {
            write_gap(
                &marker,
                Reason::UnfinishedPart,
                Some(fs::metadata(&part)?.len()),
            )?;
        } else if regular(&target)? && !regular(&manifest)? {
            write_gap(
                &marker,
                Reason::UnpublishedSegment,
                Some(fs::metadata(&target)?.len()),
            )?;
        } else if regular(&marker)? && fs::metadata(&marker)?.len() == 0 {
            write_gap(&marker, Reason::LegacyMarker, None)?;
        }
    }
    Ok(())
}
