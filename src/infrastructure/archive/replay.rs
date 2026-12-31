use super::{
    super::{binance, bybit, coinbase, hyperliquid},
    gap::{GapManifest, read_marker},
    journal_catalog::read_data,
    manifest::{MAX_MANIFEST_BYTES, Manifest, SEGMENT_RESERVATION, manifest_key},
    reader::{VerifiedSegment, decode_segment, read_verified_segment},
};
use crate::{
    Error, HistoryStorage, StorageError, Venue,
    observation::{
        entity::archive_segment::archive_segment::ArchiveSegment,
        port::replay_source::{ReplaySource, SourceEntry},
    },
};
use std::path::Path;

pub struct ArchiveReplay(pub Option<History>);

impl ReplaySource for ArchiveReplay {
    fn read(&self, path: &Path) -> Box<dyn Iterator<Item = SourceEntry>> {
        if path.extension().is_some_and(|extension| extension == "gap") {
            let result = match &self.0 {
                None => GapManifest::read(path),
                Some(history) => path.to_str().ok_or(Error::Integrity).and_then(|key| {
                    tokio::runtime::Handle::current().block_on(history.read_gap(key))
                }),
            };
            return Box::new(std::iter::once(match result {
                Ok(manifest) => SourceEntry::Gap {
                    venue: manifest.venue,
                    reason: manifest.description(),
                },
                Err(error) => SourceEntry::Gap {
                    venue: None,
                    reason: format!("Аварийный манифест не прочитан: {error}"),
                },
            }));
        }
        let result = match &self.0 {
            None => read_verified_segment(path),
            Some(history) => path
                .to_str()
                .ok_or(Error::Integrity)
                .and_then(|key| tokio::runtime::Handle::current().block_on(history.read(key))),
        };
        let segment = match result {
            Ok(segment) => segment,
            Err(error) => {
                return Box::new(std::iter::once(SourceEntry::Gap {
                    venue: None,
                    reason: format!("Архив не прочитан: {error}"),
                }));
            }
        };
        let venue = segment.frames.last().map(|frame| frame.venue.into());
        let boundary = segment
            .frames
            .first()
            .zip(segment.frames.last())
            .map(|(first, last)| {
                SourceEntry::Boundary(ArchiveSegment {
                    venue: first.venue.into(),
                    session_id: first.session_id,
                    first: first.sequence,
                    last: last.sequence,
                    end: segment.end.clone(),
                })
            });
        let gap =
            (!matches!(segment.end.as_str(), "rotation" | "shutdown")).then(|| SourceEntry::Gap {
                venue,
                reason: format!("Сегмент завершился с разрывом: {}", segment.end),
            });
        if segment.frames.iter().any(|frame| {
            frame
                .adapter_version
                .ends_with(bybit::control::ARCHIVE_ADAPTER_SUFFIX)
        }) {
            return Box::new(boundary.into_iter().chain(std::iter::once(SourceEntry::Gap {
                venue,
                reason: "Не восстановлены команды динамической подписки; сырые кадры доступны, но не образуют непрерывный поток".into(),
            })).chain(gap));
        }
        Box::new(
            boundary
                .into_iter()
                .chain(segment.frames.into_iter().flat_map(decode_frame))
                .chain(gap),
        )
    }
}

fn decode_frame(frame: crate::RawFrame) -> Vec<SourceEntry> {
    let mut entries = Vec::new();
    if matches!(frame.venue, Venue::Bybit)
        && frame.payload.contains("whales-recover-")
        && let Ok(value) = serde_json::from_str::<serde_json::Value>(&frame.payload)
        && let Some(symbol) = value["req_id"]
            .as_str()
            .and_then(|id| id.strip_prefix("whales-recover-"))
            .and_then(|id| id.split_once('-').map(|(symbol, _)| symbol))
            .filter(|symbol| matches!(*symbol, "BTCUSDT" | "ETHUSDT"))
        && matches!(value["op"].as_str(), Some("subscribe" | "unsubscribe"))
    {
        if value["op"] == "unsubscribe" || value["success"] != true {
            entries.push(SourceEntry::Gap {
                venue: Some(frame.venue.into()),
                reason: format!(
                    "Повторная подписка на стакан {symbol}: кадр {}",
                    frame.sequence
                ),
            });
        }
        return entries;
    }
    if matches!(frame.venue, Venue::Coinbase)
        && frame.payload.contains("subscriptions")
        && let Ok(value) = serde_json::from_str::<serde_json::Value>(&frame.payload)
        && let Some(books) = coinbase::socket::book_members(&value)
        && books.len() < 2
    {
        for symbol in ["BTC-USD", "ETH-USD"] {
            if !books.contains(&symbol) {
                entries.push(SourceEntry::Gap {
                    venue: Some(frame.venue.into()),
                    reason: format!(
                        "Повторная подписка на стакан {symbol}: кадр {}",
                        frame.sequence
                    ),
                });
            }
        }
        return entries;
    }
    let decode = match frame.venue {
        Venue::Bybit => bybit::decode::decode,
        Venue::Binance => binance::decode::decode,
        Venue::Coinbase => coinbase::decode::decode,
        Venue::Hyperliquid => hyperliquid::decode::decode,
    };
    match decode(&frame) {
        Ok(events) => entries.extend(
            events
                .into_iter()
                .map(|event| SourceEntry::Event(Box::new(event))),
        ),
        Err(error) => entries.push(SourceEntry::Gap {
            venue: Some(frame.venue.into()),
            reason: format!("{}: кадр {}: {error}", frame.venue, frame.sequence),
        }),
    }
    entries
}

pub(crate) struct History {
    pub local: Option<super::local::Local>,
    pub remote: Option<super::s3::S3>,
}

impl History {
    pub async fn list(&self) -> Result<Vec<String>, StorageError> {
        let mut keys = std::collections::BTreeSet::new();
        for store in self
            .local
            .iter()
            .map(|s| s as &dyn HistoryStorage)
            .chain(self.remote.iter().map(|s| s as &dyn HistoryStorage))
        {
            let names = store
                .list()
                .await?
                .into_iter()
                .collect::<std::collections::HashSet<_>>();
            let journal_names: Vec<_> = names.iter().cloned().collect();
            keys.extend(super::journal_catalog::keys(&journal_names));
            for name in &names {
                if name.ends_with(".gap")
                    || (name.ends_with(".zst") && names.contains(&manifest_key(name)?))
                {
                    keys.insert(name.clone());
                }
            }
        }
        Ok(keys.into_iter().collect())
    }

    async fn read_gap(&self, key: &str) -> Result<GapManifest, Error> {
        let mut result = None;
        for store in self
            .local
            .iter()
            .map(|s| s as &dyn HistoryStorage)
            .chain(self.remote.iter().map(|s| s as &dyn HistoryStorage))
        {
            if let Some(bytes) = read_marker(store, key).await? {
                let manifest = GapManifest::parse(&bytes, key)?;
                if result
                    .as_ref()
                    .is_some_and(|previous| previous != &manifest)
                {
                    return Err(Error::Integrity);
                }
                result = Some(manifest);
            }
        }
        result.ok_or(Error::Integrity)
    }

    async fn read(&self, key: &str) -> Result<VerifiedSegment, Error> {
        read_history(
            self.local.as_ref().map(|s| s as &dyn HistoryStorage),
            self.remote.as_ref().map(|s| s as &dyn HistoryStorage),
            key,
        )
        .await
    }
}

async fn read_history(
    local: Option<&dyn HistoryStorage>,
    remote: Option<&dyn HistoryStorage>,
    key: &str,
) -> Result<VerifiedSegment, Error> {
    let name = manifest_key(key)?;
    let mut expected = None;
    if let Some(local) = local {
        match read_data(local, &name, MAX_MANIFEST_BYTES).await {
            Ok(Some(raw)) => match load(local, key, &raw, None).await {
                Ok(segment) => return Ok(segment),
                Err(error) if remote.is_none() => return Err(error),
                Err(_) => expected = Some(raw),
            },
            // Повреждение доступного манифеста нельзя скрывать удалённой копией.
            Err(StorageError::Integrity) => return Err(Error::Integrity),
            Err(error) if remote.is_none() => return Err(error.into()),
            _ => {}
        }
    }
    let remote = remote.ok_or(Error::Integrity)?;
    let raw = read_data(remote, &name, MAX_MANIFEST_BYTES)
        .await?
        .ok_or(Error::Integrity)?;
    load(remote, key, &raw, expected.as_deref()).await
}

async fn load(
    store: &dyn HistoryStorage,
    key: &str,
    raw: &[u8],
    expected: Option<&[u8]>,
) -> Result<VerifiedSegment, Error> {
    let data = read_data(store, key, SEGMENT_RESERVATION)
        .await?
        .ok_or(Error::Integrity)?;
    let size = data.len() as u64;
    let manifest = Manifest::parse(raw, key, size)?;
    if let Some(local) = expected
        && Manifest::parse(local, key, size)? != manifest
    {
        return Err(Error::Integrity);
    }
    decode_segment(manifest, &data)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::infrastructure::archive::{local::Local, writer::Writer};
    use std::{
        fs,
        sync::{Arc, Mutex},
    };

    #[tokio::test]
    async fn hybrid_replay_rejects_invalid_local_manifest_before_remote_fallback()
    -> Result<(), Error> {
        let local = tempfile::tempdir()?;
        let remote = tempfile::tempdir()?;
        for dir in [&local, &remote] {
            fs::create_dir(dir.path().join("live"))?;
        }
        let mut writer = Writer::new(
            remote.path().join("live"),
            None,
            256 * 1024 * 1024,
            Arc::new(Mutex::new(())),
        )?;
        writer.append(&crate::RawFrame {
            venue: Venue::Bybit,
            session_id: uuid::Uuid::nil(),
            sequence: 1,
            received_at: time::OffsetDateTime::UNIX_EPOCH,
            adapter_version: "test".into(),
            payload: "{}".into(),
        })?;
        writer.close("shutdown")?;
        let source = Local::new(local.path().into());
        let target = Local::new(remote.path().into());
        let key = target
            .list()
            .await?
            .into_iter()
            .find(|k| k.ends_with(".zst"))
            .ok_or(Error::Integrity)?;
        let read = || read_history(Some(&source), Some(&target), &key);
        assert_eq!(read().await?.frames.len(), 1);
        let path = local.path().join(manifest_key(&key)?);
        let mut valid = fs::read(remote.path().join(manifest_key(&key)?))?;
        valid.resize(MAX_MANIFEST_BYTES as usize, b' ');
        fs::write(&path, valid)?;
        assert_eq!(read().await?.frames.len(), 1);
        for size in [MAX_MANIFEST_BYTES as usize + 1, 0] {
            fs::write(&path, vec![b' '; size])?;
            assert!(
                matches!(read().await, Err(Error::Integrity)),
                "local manifest size {size}"
            );
        }
        Ok(())
    }
}
