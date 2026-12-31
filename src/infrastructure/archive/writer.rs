use super::directory::Directory;
use super::manifest::{MAX_BYTES, MAX_FRAMES, Manifest, SEGMENT_RESERVATION};
use crate::{Error, Venue};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    fs::{File, OpenOptions},
    io::{BufWriter, Write},
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use time::OffsetDateTime;
use uuid::Uuid;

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
    archives: Option<PathBuf>,
    directory: Directory,
    archives_directory: Option<Directory>,
    pub budget: u64,
    pub run_archive_bytes: u64,
    segment: Option<Segment>,
    archive_gate: Arc<Mutex<()>>,
}

impl Writer {
    pub fn new(
        dir: PathBuf,
        archives: Option<PathBuf>,
        budget: u64,
        archive_gate: Arc<Mutex<()>>,
    ) -> Result<Self, Error> {
        let directory = Directory::open(&dir)?;
        let archives_directory = match &archives {
            Some(path) if path.try_exists()? => Some(Directory::open(path)?),
            _ => None,
        };
        Ok(Self {
            dir,
            archives,
            directory,
            archives_directory,
            budget,
            segment: None,
            run_archive_bytes: 0,
            archive_gate,
        })
    }

    pub fn check_storage(&self) -> Result<(), Error> {
        self.directory.check()?;
        if let Some(archives) = &self.archives_directory {
            archives.check()?;
        }
        Ok(())
    }

    pub fn append(&mut self, frame: &RawFrame) -> Result<Offset, Error> {
        self.append_inner(frame, None)
    }

    pub fn append_hashed(
        &mut self,
        frame: &RawFrame,
        digest: &mut Sha256,
    ) -> Result<Offset, Error> {
        self.append_inner(frame, Some(digest))
    }

    fn append_inner(
        &mut self,
        frame: &RawFrame,
        digest: Option<&mut Sha256>,
    ) -> Result<Offset, Error> {
        self.check_storage()?;
        let mut line = serde_json::to_vec(frame)?;
        line.push(b'\n');
        if line.len() as u64 > MAX_BYTES {
            return Err(Error::Capacity);
        }
        if self.segment.as_ref().is_some_and(|s| {
            s.started.elapsed() >= Duration::from_secs(3600)
                || s.last.saturating_sub(s.first) >= MAX_FRAMES - 1
                || s.bytes + line.len() as u64 > MAX_BYTES
        }) {
            self.close("rotation")?;
        }
        if self.segment.is_none() {
            let _guard = self.archive_gate.lock().map_err(|_| Error::Integrity)?;
            self.check_storage()?;
            require_capacity(
                &self.dir,
                self.archives.as_deref(),
                self.budget,
                SEGMENT_RESERVATION,
            )?;
            self.check_storage()?;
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
        if let Some(digest) = digest {
            digest.update(&line);
        }
        Ok(offset)
    }

    pub fn close(&mut self, reason: &str) -> Result<(), Error> {
        self.check_storage()?;
        if let Some(segment) = self.segment.take() {
            let _guard = self.archive_gate.lock().map_err(|_| Error::Integrity)?;
            self.check_storage()?;
            let mut out = segment.encoder.finish()?;
            out.flush()?;
            out.get_ref().sync_all()?;
            let part = segment.path.with_extension("part");
            let mut digest = Sha256::new();
            std::io::copy(&mut File::open(&part)?, &mut digest)?;
            let target = segment.path.with_extension("zst");
            let manifest = Manifest {
                version: 1,
                key: format!(
                    "live/{}",
                    target
                        .file_name()
                        .and_then(|n| n.to_str())
                        .ok_or(Error::Integrity)?
                ),
                stored_bytes: out.get_ref().metadata()?.len(),
                session_id: segment.session_id,
                first: segment.first,
                last: segment.last,
                bytes: segment.bytes,
                sha256: hex::encode(digest.finalize()),
                end: reason.into(),
            };
            let mut file = File::create_new(segment.path.with_extension("tmp"))?;
            serde_json::to_writer(&mut file, &manifest)?;
            file.sync_all()?;
            std::fs::hard_link(&part, &target)?;
            std::fs::remove_file(&part)?;
            self.directory.sync()?;
            std::fs::hard_link(
                segment.path.with_extension("tmp"),
                segment.path.with_extension("json"),
            )?;
            std::fs::remove_file(segment.path.with_extension("tmp"))?;
            self.directory.sync()?;
            self.run_archive_bytes = self
                .run_archive_bytes
                .saturating_add(manifest.stored_bytes)
                .saturating_add(file.metadata()?.len());
        }
        Ok(())
    }
}

pub(crate) fn require_capacity(
    dir: &Path,
    archives: Option<&Path>,
    budget: u64,
    additional: u64,
) -> Result<(), Error> {
    let disk = nix::sys::statvfs::statvfs(dir)?;
    let mut used = 0u64;
    let mut reserved = 0u64;
    for entry in walkdir::WalkDir::new(dir) {
        let entry = entry?;
        if entry.file_type().is_file() {
            let bytes = entry.metadata()?.len();
            used = used.saturating_add(bytes);
            if entry.path().extension().is_some_and(|ext| ext == "part")
                && !entry.path().with_extension("gap").exists()
            {
                reserved = reserved.saturating_add(SEGMENT_RESERVATION.saturating_sub(bytes));
            }
        }
    }
    if let Some(archives) = archives
        && archives.try_exists()?
    {
        for entry in walkdir::WalkDir::new(archives).follow_root_links(false) {
            let entry = entry?;
            if entry.file_type().is_file() {
                used = used.saturating_add(entry.metadata()?.len());
            }
        }
    }
    let required = reserved.saturating_add(additional);
    if used >= budget - budget / 5 {
        tracing::warn!(used, budget, "Занято не менее 80% бюджета истории");
    }
    if u128::from(disk.blocks_available()) * u128::from(disk.fragment_size()) < u128::from(required)
        || budget.saturating_sub(used) < required
    {
        tracing::error!(
            state = "gap",
            used,
            required,
            budget,
            "Запись остановлена из-за нехватки места"
        );
        return Err(Error::Capacity);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn open_segments_reserve_capacity() -> Result<(), Error> {
        let dir = tempfile::tempdir()?;
        let frame = RawFrame {
            venue: Venue::Bybit,
            session_id: Uuid::new_v4(),
            sequence: 1,
            received_at: OffsetDateTime::now_utc(),
            adapter_version: "test".into(),
            payload: "{}".into(),
        };
        let gate = Arc::new(Mutex::new(()));
        let mut first = Writer::new(
            dir.path().into(),
            None,
            MAX_BYTES + 1024 * 1024,
            gate.clone(),
        )?;
        let mut second = Writer::new(dir.path().into(), None, MAX_BYTES + 1024 * 1024, gate)?;
        first.append(&frame)?;
        let other = RawFrame {
            venue: Venue::Binance,
            session_id: Uuid::new_v4(),
            ..frame
        };
        assert!(matches!(second.append(&other), Err(Error::Capacity)));
        first.close("shutdown")?;
        second.append(&other)?;
        second.close("shutdown")?;
        Ok(())
    }
}
