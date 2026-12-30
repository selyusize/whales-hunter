use super::{manifest::Manifest, writer::RawFrame};
use crate::{Error, observation::entity::market_event::market_event::MarketVenue};

use std::{
    io::{BufRead, BufReader},
    path::Path,
};

pub(crate) struct VerifiedSegment {
    pub frames: Vec<RawFrame>,
    pub end: String,
}

pub fn read_segment(path: &Path) -> Result<Vec<RawFrame>, Error> {
    Ok(read_verified_segment(path)?.frames)
}

pub(crate) fn read_verified_segment(path: &Path) -> Result<VerifiedSegment, Error> {
    read_with_manifest(path, &path.with_extension("json"))
}

pub(crate) fn read_with_manifest(
    path: &Path,
    manifest_path: &Path,
) -> Result<VerifiedSegment, Error> {
    let raw = std::fs::read(manifest_path)?;
    let data = std::fs::read(path)?;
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
    let manifest = Manifest::parse(&raw, &key, data.len() as u64).map_err(|_| Error::Integrity)?;
    decode_segment(manifest, &data)
}

pub(super) fn decode_segment(manifest: Manifest, data: &[u8]) -> Result<VerifiedSegment, Error> {
    manifest.verify(data).map_err(|_| Error::Integrity)?;
    let stream = zstd::Decoder::new(data)?;
    let mut frames = Vec::new();
    let mut venue = None;
    let mut bytes = 0;
    let mut reader = BufReader::new(stream);
    let mut line = Vec::new();
    while reader.read_until(b'\n', &mut line)? > 0 {
        if line.last() != Some(&b'\n') {
            return Err(Error::Integrity);
        }
        bytes += line.len() as u64;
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
    })
}
