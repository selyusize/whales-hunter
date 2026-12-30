use super::{
    super::{binance, bybit, coinbase, hyperliquid},
    manifest::{Manifest, manifest_key},
    reader::{VerifiedSegment, decode_segment, read_verified_segment},
};
use crate::{
    Error, HistoryStorage, StorageError, Venue,
    observation::port::replay_source::{ReplaySource, SourceEntry},
};
use std::path::Path;

pub struct ArchiveReplay(pub Option<History>);

impl ReplaySource for ArchiveReplay {
    fn read(&self, path: &Path) -> Vec<SourceEntry> {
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
                return vec![SourceEntry::Gap {
                    venue: None,
                    reason: format!("Архив не прочитан: {error}"),
                }];
            }
        };
        let mut entries = Vec::new();
        let venue = segment.frames.last().map(|frame| frame.venue.into());
        for frame in segment.frames {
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
        }
        if !matches!(segment.end.as_str(), "rotation" | "shutdown") {
            entries.push(SourceEntry::Gap {
                venue,
                reason: format!("Сегмент завершился с разрывом: {}", segment.end),
            });
        }
        entries
    }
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
            for name in &names {
                if name.ends_with(".zst") && names.contains(&manifest_key(name)?) {
                    keys.insert(name.clone());
                }
            }
        }
        Ok(keys.into_iter().collect())
    }

    async fn read(&self, key: &str) -> Result<VerifiedSegment, Error> {
        let name = manifest_key(key)?;
        if let Some(local) = &self.local {
            match load(local, key, &name).await {
                Ok(segment) => return Ok(segment),
                Err(error) if self.remote.is_none() => return Err(error),
                Err(_) => {}
            }
        }
        let remote = self.remote.as_ref().ok_or(Error::Integrity)?;
        load(remote, key, &name).await
    }
}

async fn load(store: &dyn HistoryStorage, key: &str, name: &str) -> Result<VerifiedSegment, Error> {
    let raw = store.read(name).await?.ok_or(Error::Integrity)?;
    let data = store.read(key).await?.ok_or(Error::Integrity)?;
    let manifest = Manifest::parse(&raw, key, data.len() as u64)?;
    decode_segment(manifest, &data)
}
