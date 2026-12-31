use super::{
    manifest::{MAX_MANIFEST_BYTES, Manifest, SEGMENT_RESERVATION},
    writer::RawFrame,
};
use crate::{Error, observation::entity::market_event::market_event::MarketVenue};

use std::{
    io::{BufRead, BufReader, Read},
    path::Path,
};

#[derive(Clone, Debug, Eq, PartialEq, serde::Serialize)]
pub struct RawSegmentEvidence {
    pub key: String,
    pub sha256: String,
    pub stored_bytes: u64,
    pub first_frame: u64,
    pub last_frame: u64,
}

pub(crate) struct VerifiedSegment {
    pub frames: Vec<RawFrame>,
    pub end: String,
    pub evidence: RawSegmentEvidence,
}

pub fn read_segment(path: &Path) -> Result<Vec<RawFrame>, Error> {
    Ok(read_verified_segment(path)?.frames)
}

pub(crate) fn read_verified_segment(path: &Path) -> Result<VerifiedSegment, Error> {
    read_with_manifest(path, &path.with_extension("json"))
}

fn read_limited(path: &Path, limit: u64) -> Result<Vec<u8>, Error> {
    let file = std::fs::File::open(path)?;
    if file.metadata()?.len() > limit {
        return Err(Error::Integrity);
    }
    let mut bytes = Vec::new();
    file.take(limit + 1).read_to_end(&mut bytes)?;
    if bytes.len() as u64 > limit {
        return Err(Error::Integrity);
    }
    Ok(bytes)
}

pub(crate) fn read_with_manifest(
    path: &Path,
    manifest_path: &Path,
) -> Result<VerifiedSegment, Error> {
    let raw = read_limited(manifest_path, MAX_MANIFEST_BYTES)?;
    let manifest: Manifest = serde_json::from_slice(&raw)?;
    let filename = path
        .file_name()
        .and_then(|n| n.to_str())
        .ok_or(Error::Integrity)?;
    let key = if manifest.version == 0 {
        format!("live/{filename}")
    } else {
        manifest.key
    };
    if !path.ends_with(&key) && key != format!("live/{filename}") {
        return Err(Error::Integrity);
    }
    let manifest = Manifest::parse(&raw, &key, std::fs::metadata(path)?.len())
        .map_err(|_| Error::Integrity)?;
    let data = read_limited(path, manifest.stored_bytes.min(SEGMENT_RESERVATION))?;
    decode_segment(manifest, &data)
}

pub(super) fn decode_segment(manifest: Manifest, data: &[u8]) -> Result<VerifiedSegment, Error> {
    manifest.verify(data).map_err(|_| Error::Integrity)?;
    let mut stream = zstd::Decoder::new(data)?;
    stream.window_log_max(27)?;
    let mut frames = Vec::new();
    let mut venue = None;
    let mut bytes = 0;
    let mut reader = BufReader::new(stream.take(manifest.bytes + 1));
    let mut line = Vec::new();
    while reader.read_until(b'\n', &mut line)? > 0 {
        if line.last() != Some(&b'\n') {
            return Err(Error::Integrity);
        }
        bytes += line.len() as u64;
        if bytes > manifest.bytes || frames.len() as u64 > manifest.last - manifest.first {
            return Err(Error::Integrity);
        }
        let frame: RawFrame = serde_json::from_slice(&line)?;
        let current_venue: MarketVenue = frame.venue.into();
        if venue.is_some_and(|previous| previous != current_venue)
            || frame.session_id != manifest.session_id
            || Some(frame.sequence) != manifest.first.checked_add(frames.len() as u64)
        {
            return Err(Error::Integrity);
        }
        venue = Some(current_venue);
        frames.push(frame);
        line.clear();
    }
    if bytes != manifest.bytes || frames.last().map(|f| f.sequence) != Some(manifest.last) {
        return Err(Error::Integrity);
    }
    Ok(VerifiedSegment {
        frames,
        end: manifest.end,
        evidence: RawSegmentEvidence {
            key: manifest.key,
            sha256: manifest.sha256,
            stored_bytes: manifest.stored_bytes,
            first_frame: manifest.first,
            last_frame: manifest.last,
        },
    })
}
