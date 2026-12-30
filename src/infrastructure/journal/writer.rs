use super::format::{self, Entry, Footer, Header, Record};
use crate::{
    Error,
    observation::entity::{
        instrument::instrument::FeedInput, journal_input::journal_input::CapturedInput,
        research::research::ResearchProfile,
    },
};
use serde::Serialize;
use std::{
    fs::{File, OpenOptions},
    io::{BufWriter, Write},
    os::unix::fs::OpenOptionsExt,
    path::Path,
    time::Instant,
};

pub struct JournalWriter {
    file: BufWriter<File>,
    directory: File,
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
        mut profiles: Vec<ResearchProfile>,
        max_bytes: u64,
        origin: Instant,
    ) -> Result<Self, Error> {
        if max_bytes == 0 || max_bytes > format::MAX_BYTES {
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
        let directory = File::open(parent)?;
        let file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(path)?;
        let mut writer = Self {
            file: BufWriter::new(file),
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
        writer.directory.sync_all()?;
        Ok(writer)
    }

    pub fn capture(&self, input: &FeedInput) -> Result<CapturedInput, Error> {
        if self.failed || self.finished {
            return Err(Error::Integrity);
        }
        CapturedInput::capture(input, self.origin)
    }

    pub fn append(&mut self, input: CapturedInput, result: &impl Serialize) -> Result<(), Error> {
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
        let chain = record.sha256.clone();
        self.write(&Entry::Record(Box::new(record)))?;
        self.count = sequence;
        self.chain = chain;
        self.failed = false;
        Ok(())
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
        self.directory.sync_all()?;
        self.finished = true;
        self.failed = false;
        Ok(())
    }

    fn write(&mut self, entry: &Entry) -> Result<(), Error> {
        let mut line = serde_json::to_vec(entry)?;
        line.push(b'\n');
        let len = line.len() as u64;
        let next = self
            .bytes
            .checked_add(len)
            .filter(|n| *n <= self.max_bytes)
            .ok_or(Error::Capacity)?;
        if len > format::MAX_LINE {
            return Err(Error::Capacity);
        }
        self.file.write_all(&line)?;
        self.file.flush()?;
        self.bytes = next;
        Ok(())
    }
}
