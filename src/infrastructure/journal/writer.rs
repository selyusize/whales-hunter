use super::{
    evidence::ObservationReceipt,
    format::{self, Entry, Footer, Header, Record},
};
use crate::infrastructure::archive::{directory::Directory, journal_catalog};
use crate::{
    Error, IngestResult,
    observation::entity::{
        instrument::instrument::FeedInput,
        journal_input::journal_input::{CapturedInput, TransportCommand},
        research::research::ResearchProfile,
    },
};
use serde::Serialize;
use std::{
    fs::{File, OpenOptions},
    io::{BufWriter, Write},
    os::unix::fs::OpenOptionsExt,
    path::{Path, PathBuf},
    time::Instant,
};

pub struct JournalWriter {
    file: BufWriter<File>,
    directory: Directory,
    path: PathBuf,
    managed: bool,
    part: usize,
    part_bytes: u64,
    part_limit: u64,
    origin: Instant,
    max_bytes: u64,
    bytes: u64,
    count: u64,
    chain: String,
    failed: bool,
    finished: bool,
}

impl JournalWriter {
    pub fn create(
        path: &Path,
        profiles: Vec<ResearchProfile>,
        max_bytes: u64,
        origin: Instant,
    ) -> Result<Self, Error> {
        Self::open(path, profiles, max_bytes, None, origin)
    }

    /// В режиме каталога finish публикует единый индекс после последней части.
    pub fn create_rotating(
        path: &Path,
        profiles: Vec<ResearchProfile>,
        max_bytes: u64,
        part_limit: u64,
        origin: Instant,
    ) -> Result<Self, Error> {
        let dir = path
            .parent()
            .filter(|d| !d.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."));
        let path = journal_catalog::managed_path(dir, path)?.ok_or(Error::Integrity)?;
        if path.with_extension("manifest").try_exists()?
            || path.with_extension("gap").try_exists()?
        {
            return Err(Error::Integrity);
        }
        Self::open(&path, profiles, max_bytes, Some(part_limit), origin)
    }

    fn open(
        path: &Path,
        mut profiles: Vec<ResearchProfile>,
        max_bytes: u64,
        rotation: Option<u64>,
        origin: Instant,
    ) -> Result<Self, Error> {
        let part_limit = rotation.unwrap_or(max_bytes);
        if max_bytes == 0
            || max_bytes > format::MAX_BYTES
            || part_limit == 0
            || part_limit > format::MAX_BYTES
        {
            return Err(Error::Config(
                "Недопустимый лимит контрольного журнала".into(),
            ));
        }
        profiles.sort_by(|a, b| {
            let a = &a.flow.key;
            let b = &b.flow.key;
            a.venue
                .cmp(&b.venue)
                .then(a.symbol.cmp(&b.symbol))
                .then(format!("{:?}", a.market).cmp(&format!("{:?}", b.market)))
        });
        if profiles.windows(2).any(|p| p[0].flow.key == p[1].flow.key) {
            return Err(Error::Config("Повтор исследовательского профиля".into()));
        }
        let header = Header {
            version: format::VERSION,
            engine: format::ENGINE.into(),
            profiles_sha256: format::digest(&profiles)?,
            profiles,
        };
        let chain = format::digest(&header)?;
        let parent = path
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."));
        let directory = Directory::open(parent)?;
        let mut writer = Self {
            file: create_part(path)?,
            path: path.into(),
            managed: rotation.is_some(),
            part: 0,
            part_bytes: 0,
            part_limit,
            directory,
            origin,
            max_bytes,
            bytes: 0,
            count: 0,
            chain,
            failed: false,
            finished: false,
        };
        writer.write(&Entry::Header(header))?;
        writer.file.get_ref().sync_all()?;
        writer.directory.sync()?;
        Ok(writer)
    }

    pub fn capture(&self, input: &FeedInput) -> Result<CapturedInput, Error> {
        if self.failed || self.finished {
            return Err(Error::Integrity);
        }
        CapturedInput::capture(input, self.origin)
    }

    pub fn append_transport(&mut self, command: TransportCommand) -> Result<(), Error> {
        if self.failed || self.finished {
            return Err(Error::Integrity);
        }
        let input = CapturedInput::transport(command, self.origin)?;
        self.append(input, &())
    }

    pub fn append(&mut self, input: CapturedInput, result: &impl Serialize) -> Result<(), Error> {
        self.append_record(input, result).map(|_| ())
    }

    pub(crate) fn append_ingest(
        &mut self,
        input: CapturedInput,
        result: &IngestResult,
    ) -> Result<Vec<ObservationReceipt>, Error> {
        let record = self.append_record(input, result)?;
        if result.research_observations.is_empty() {
            return Ok(Vec::new());
        }
        self.failed = true;
        let (venue, session_id) = record.input.session();
        if result.ignored || session_id != result.session_id || venue != result.key.venue {
            return Err(Error::Integrity);
        }
        let journal_key = if self.managed {
            Some(format!(
                "live/{}",
                self.path
                    .file_name()
                    .and_then(|name| name.to_str())
                    .ok_or(Error::Integrity)?
            ))
        } else {
            None
        };
        let mut receipts = Vec::with_capacity(result.research_observations.len());
        let mut ids = std::collections::HashSet::new();
        for observation in &result.research_observations {
            if observation.key != result.key || !ids.insert(&observation.id) {
                return Err(Error::Integrity);
            }
            receipts.push(ObservationReceipt {
                session_id,
                journal_key: journal_key.clone(),
                observation_id: observation.id.clone(),
                observation_sha256: format::digest(observation)?,
                key: observation.key.clone(),
                profile_name: observation.profile_name.clone(),
                activation_id: observation.activation_id,
                decision_sequence: record.sequence,
                decision_sha256: record.sha256.clone(),
                result_sha256: record.result_sha256.clone(),
            });
        }
        self.file.get_ref().sync_all()?;
        self.failed = false;
        Ok(receipts)
    }

    fn append_record(
        &mut self,
        input: CapturedInput,
        result: &impl Serialize,
    ) -> Result<Record, Error> {
        if self.failed || self.finished {
            return Err(Error::Integrity);
        }
        self.failed = true;
        let sequence = self
            .count
            .checked_add(1)
            .filter(|n| *n <= format::MAX_RECORDS)
            .ok_or(Error::Capacity)?;
        let mut record = Record {
            sequence,
            previous_sha256: self.chain.clone(),
            input,
            result_sha256: format::digest(result)?,
            sha256: String::new(),
        };
        record.sha256 = format::record_digest(&record)?;
        let entry = Entry::Record(Box::new(record));
        self.write(&entry)?;
        let Entry::Record(record) = entry else {
            return Err(Error::Integrity);
        };
        self.count = sequence;
        self.chain = record.sha256.clone();
        self.failed = false;
        Ok(*record)
    }

    pub fn invalidate(&mut self) {
        self.failed = true;
    }

    pub fn finish(&mut self) -> Result<(), Error> {
        if self.failed || self.finished {
            return Err(Error::Integrity);
        }
        self.failed = true;
        self.write(&Entry::Footer(Footer {
            records: self.count,
            chain_sha256: self.chain.clone(),
        }))?;
        self.file.get_ref().sync_all()?;
        self.directory.sync()?;
        if self.managed {
            journal_catalog::close(&self.path)?;
        }
        self.finished = true;
        self.failed = false;
        Ok(())
    }

    fn write(&mut self, entry: &Entry) -> Result<(), Error> {
        self.directory.check()?;
        let mut line = serde_json::to_vec(entry)?;
        line.push(b'\n');
        let len = line.len() as u64;
        let next = self
            .bytes
            .checked_add(len)
            .filter(|n| *n <= self.max_bytes)
            .ok_or(Error::Capacity)?;
        if len > format::MAX_LINE || len > self.part_limit {
            return Err(Error::Capacity);
        }
        if self.part_bytes + len > self.part_limit {
            self.part += 1;
            if self.part >= format::MAX_PARTS {
                return Err(Error::Capacity);
            }
            self.file.get_ref().sync_all()?;
            self.directory.check()?;
            self.file = create_part(&self.path.with_added_extension(format!("{:06}", self.part)))?;
            self.directory.sync()?;
            self.part_bytes = 0;
        }
        self.file.write_all(&line)?;
        self.part_bytes += len;
        self.file.flush()?;
        self.bytes = next;
        Ok(())
    }
}

fn create_part(path: &Path) -> Result<BufWriter<File>, Error> {
    Ok(BufWriter::new(
        OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(path)?,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        Context, IngestHandler, IngestListener, InstrumentKey, MarketKind, MarketVenue,
        ResearchObservation,
    };
    use rust_decimal::Decimal;
    use std::sync::Arc;
    use uuid::Uuid;

    #[test]
    fn failed_record_or_conflicting_observations_never_return_receipts()
    -> Result<(), Box<dyn std::error::Error>> {
        let dir = tempfile::tempdir()?;
        let origin = Instant::now();
        let key = InstrumentKey {
            venue: MarketVenue::Bybit,
            market: MarketKind::LinearPerpetual,
            symbol: "BTCUSDT".into(),
        };
        let session_id = Uuid::new_v4();
        let input = FeedInput::Begin {
            key: key.clone(),
            session_id,
        };
        let captured = CapturedInput::capture(&input, origin)?;
        let listener = IngestListener::new(Arc::new(IngestHandler::default()));
        let mut result = listener.listen(input)?;
        result.research_observations.push(ResearchObservation {
            id: "a".repeat(64),
            profile_name: Some("fixture".into()),
            activation_id: Some(Uuid::new_v4()),
            key,
            window_start_ms: 0,
            signals: Vec::new(),
            block_notional: Decimal::ZERO,
            unknown_block_notional: Decimal::ZERO,
            impact: None,
            context: Context::default(),
            facts: None,
        });
        let mut limited =
            JournalWriter::create(&dir.path().join("limited.ndjson"), vec![], 4096, origin)?;
        limited.max_bytes = limited.bytes + 1;
        assert!(matches!(
            limited.append_ingest(captured.clone(), &result),
            Err(Error::Capacity)
        ));
        assert!(limited.finish().is_err());
        let mut conflict =
            JournalWriter::create(&dir.path().join("conflict.ndjson"), vec![], 4096, origin)?;
        result
            .research_observations
            .push(result.research_observations[0].clone());
        assert!(matches!(
            conflict.append_ingest(captured, &result),
            Err(Error::Integrity)
        ));
        assert!(conflict.finish().is_err());
        Ok(())
    }
}
