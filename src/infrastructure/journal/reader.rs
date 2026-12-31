use super::format::{self, Entry};
use crate::Error;
use sha2::{Digest, Sha256};
use std::io::{BufRead, Read};

#[derive(Default)]
pub struct JournalReader {
    pub profile_sha256: String,
    pub count: u64,
    pub chain: String,
    pub bytes: u64,
    pub sha256: Sha256,
    finished: bool,
}

impl JournalReader {
    // Граница файла допустима между любыми двумя записями. Состояние
    // проверки заголовка, последовательности и footer общее для всех частей.
    pub fn read_part(
        &mut self,
        mut source: impl BufRead,
        mut consume: impl FnMut(Entry) -> Result<(), Error>,
    ) -> Result<String, Error> {
        let start = self.bytes;
        let mut hash = Sha256::new();
        let mut line = Vec::new();
        loop {
            line.clear();
            let size = source
                .by_ref()
                .take(format::MAX_LINE + 1)
                .read_until(b'\n', &mut line)? as u64;
            if size == 0 {
                break;
            }
            if self.finished || size > format::MAX_LINE || line.last() != Some(&b'\n') {
                return Err(Error::Integrity);
            }
            self.bytes = self
                .bytes
                .checked_add(size)
                .filter(|n| *n <= format::MAX_BYTES)
                .ok_or(Error::Capacity)?;
            self.sha256.update(&line);
            hash.update(&line);
            let entry: Entry = serde_json::from_slice(&line)?;
            match &entry {
                Entry::Header(header) => {
                    if !self.chain.is_empty()
                        || header.version != format::VERSION
                        || !matches!(
                            header.engine.as_str(),
                            format::ENGINE
                                | format::FACTS_ENGINE
                                | format::PREVIOUS_ENGINE
                                | format::LEGACY_ENGINE
                        )
                        || header.profiles_sha256 != format::digest(&header.profiles)?
                    {
                        return Err(Error::Integrity);
                    }
                    self.chain = format::digest(header)?;
                    self.profile_sha256 = header.profiles_sha256.clone();
                }
                Entry::Record(record) => {
                    if self.chain.is_empty()
                        || record.sequence != self.count + 1
                        || record.sequence > format::MAX_RECORDS
                        || record.previous_sha256 != self.chain
                        || !format::valid_digest(&record.result_sha256)
                        || format::record_digest(record)? != record.sha256
                    {
                        return Err(Error::Integrity);
                    }
                    self.count = record.sequence;
                    self.chain = record.sha256.clone();
                }
                Entry::Footer(footer) => {
                    if self.chain.is_empty()
                        || footer.records != self.count
                        || footer.chain_sha256 != self.chain
                    {
                        return Err(Error::Integrity);
                    }
                    self.finished = true;
                }
            }
            consume(entry)?;
        }
        if self.bytes == start {
            return Err(Error::Integrity);
        }
        Ok(hex::encode(hash.finalize()))
    }

    pub fn verify_footer(&self) -> Result<(), Error> {
        if !self.finished {
            return Err(Error::Integrity);
        }
        Ok(())
    }
}
