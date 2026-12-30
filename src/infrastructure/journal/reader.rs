use super::format::{self, Entry, Record};
use crate::{Error, observation::entity::research::research::ResearchProfile};
use std::{
    fs::File,
    io::{BufRead, BufReader, Read},
    path::Path,
};

pub struct JournalReader<R: Read = File> {
    file: BufReader<R>,
    pub profiles: Vec<ResearchProfile>,
    pub profile_sha256: String,
    count: u64,
    chain: String,
    finished: bool,
    bytes: u64,
}

impl JournalReader<File> {
    pub fn open(path: &Path) -> Result<Self, Error> {
        let file = File::open(path)?;
        if !file.metadata()?.is_file() || file.metadata()?.len() > format::MAX_BYTES {
            return Err(Error::Capacity);
        }
        let size = file.metadata()?.len();
        Self::from_reader(file, size)
    }
}

impl<R: Read> JournalReader<R> {
    pub fn from_reader(source: R, size: u64) -> Result<Self, Error> {
        if size > format::MAX_BYTES {
            return Err(Error::Capacity);
        }
        let mut reader = Self {
            file: BufReader::new(source),
            profiles: Vec::new(),
            profile_sha256: String::new(),
            count: 0,
            chain: String::new(),
            finished: false,
            bytes: 0,
        };
        let Entry::Header(header) = reader.line()?.ok_or(Error::Integrity)? else {
            return Err(Error::Integrity);
        };
        if header.version != format::VERSION
            || header.engine != format::ENGINE
            || header.profiles_sha256 != format::digest(&header.profiles)?
        {
            return Err(Error::Integrity);
        }
        reader.chain = format::digest(&header)?;
        reader.profile_sha256 = header.profiles_sha256;
        reader.profiles = header.profiles;
        Ok(reader)
    }

    pub fn read_next(&mut self) -> Result<Option<Record>, Error> {
        if self.finished {
            return Ok(None);
        }
        match self.line()?.ok_or(Error::Integrity)? {
            Entry::Record(record) => {
                if record.sequence != self.count.checked_add(1).ok_or(Error::Integrity)?
                    || record.sequence > format::MAX_RECORDS
                    || record.previous_sha256 != self.chain
                    || !format::valid_digest(&record.result_sha256)
                    || format::record_digest(&record)? != record.sha256
                {
                    return Err(Error::Integrity);
                }
                self.count = record.sequence;
                self.chain = record.sha256.clone();
                Ok(Some(*record))
            }
            Entry::Footer(footer) => {
                if footer.records != self.count
                    || footer.chain_sha256 != self.chain
                    || self.line()?.is_some()
                {
                    return Err(Error::Integrity);
                }
                self.finished = true;
                Ok(None)
            }
            Entry::Header(_) => Err(Error::Integrity),
        }
    }

    pub fn verified_summary(&self) -> Result<(u64, String), Error> {
        if !self.finished {
            return Err(Error::Integrity);
        }
        Ok((self.count, self.chain.clone()))
    }

    fn line(&mut self) -> Result<Option<Entry>, Error> {
        let mut line = Vec::new();
        let size = self
            .file
            .by_ref()
            .take(format::MAX_LINE + 1)
            .read_until(b'\n', &mut line)? as u64;
        if size == 0 {
            return Ok(None);
        }
        self.bytes = self
            .bytes
            .checked_add(size)
            .filter(|n| *n <= format::MAX_BYTES)
            .ok_or(Error::Capacity)?;
        if size > format::MAX_LINE || line.last() != Some(&b'\n') {
            return Err(Error::Integrity);
        }
        Ok(Some(serde_json::from_slice(&line)?))
    }
}
