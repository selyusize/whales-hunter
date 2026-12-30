use crate::{Error, Venue};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    fs::{File, OpenOptions},
    io::{BufWriter, Write},
    path::PathBuf,
    time::{Duration, Instant},
};
use time::OffsetDateTime;
use uuid::Uuid;

const MAX_BYTES: u64 = 128 * 1024 * 1024;

#[derive(Debug, Serialize, Deserialize)]
pub struct RawFrame {
    pub venue: Venue,
    pub session_id: Uuid,
    pub sequence: u64,
    #[serde(with = "time::serde::rfc3339")]
    pub received_at: OffsetDateTime,
    pub adapter_version: String,
    pub payload: String,
}

pub type Offset = u64;

#[derive(Serialize, Deserialize)]
pub(super) struct Manifest {
    pub session_id: Uuid,
    pub first: u64,
    pub last: u64,
    pub bytes: u64,
    pub sha256: String,
    pub end: String,
}

struct Segment {
    session_id: Uuid,
    path: PathBuf,
    started: Instant,
    encoder: zstd::Encoder<'static, BufWriter<File>>,
    first: u64,
    last: u64,
    bytes: u64,
}

pub(crate) struct Writer {
    pub dir: PathBuf,
    pub budget: u64,
    segment: Option<Segment>,
}

impl Writer {
    pub fn new(dir: PathBuf, budget: u64) -> Self {
        Self {
            dir,
            budget,
            segment: None,
        }
    }

    pub fn append(&mut self, frame: &RawFrame) -> Result<Offset, Error> {
        let mut line = serde_json::to_vec(frame)?;
        line.push(b'\n');
        if self.segment.as_ref().is_some_and(|s| {
            s.started.elapsed() >= Duration::from_secs(3600)
                || s.bytes + line.len() as u64 > MAX_BYTES
        }) {
            self.close("rotation")?;
        }
        if self.segment.is_none() {
            let disk = nix::sys::statvfs::statvfs(&self.dir)?;
            let mut used = 0u64;
            for entry in walkdir::WalkDir::new(&self.dir) {
                let entry = entry?;
                if entry.file_type().is_file() {
                    used = used.saturating_add(entry.metadata()?.len());
                }
            }
            if u64::from(disk.blocks_available()) * disk.fragment_size() < MAX_BYTES
                || self.budget.saturating_sub(used) < MAX_BYTES
            {
                return Err(Error::Capacity);
            }
            let path = self.dir.join(format!(
                "{}-{}-{:016}",
                frame.venue, frame.session_id, frame.sequence
            ));
            let file = OpenOptions::new()
                .create_new(true)
                .write(true)
                .open(path.with_extension("part"))?;
            let mut encoder = zstd::Encoder::new(BufWriter::new(file), 3)?;
            encoder.include_checksum(true)?;
            self.segment = Some(Segment {
                session_id: frame.session_id,
                path,
                started: Instant::now(),
                encoder,
                first: frame.sequence,
                last: frame.sequence,
                bytes: 0,
            });
        }
        let segment = self.segment.as_mut().ok_or(Error::Integrity)?;
        let offset = segment.bytes;
        segment.encoder.write_all(&line)?;
        segment.bytes += line.len() as u64;
        segment.last = frame.sequence;
        Ok(offset)
    }

    pub fn close(&mut self, reason: &str) -> Result<(), Error> {
        if let Some(segment) = self.segment.take() {
            let mut out = segment.encoder.finish()?;
            out.flush()?;
            out.get_ref().sync_all()?;
            let part = segment.path.with_extension("part");
            let mut digest = Sha256::new();
            std::io::copy(&mut File::open(&part)?, &mut digest)?;
            let manifest = Manifest {
                session_id: segment.session_id,
                first: segment.first,
                last: segment.last,
                bytes: segment.bytes,
                sha256: hex::encode(digest.finalize()),
                end: reason.into(),
            };
            let mut file = File::create(segment.path.with_extension("tmp"))?;
            serde_json::to_writer(&mut file, &manifest)?;
            file.sync_all()?;
            std::fs::rename(&part, segment.path.with_extension("zst"))?;
            std::fs::rename(
                segment.path.with_extension("tmp"),
                segment.path.with_extension("json"),
            )?;
        }
        Ok(())
    }
}
