use super::writer::{Manifest, RawFrame};
use crate::Error;
use sha2::{Digest, Sha256};
use std::{
    fs::File,
    io::{BufRead, BufReader},
    path::Path,
};

pub fn read_segment(path: &Path) -> Result<Vec<RawFrame>, Error> {
    let manifest: Manifest = serde_json::from_reader(File::open(path.with_extension("json"))?)?;
    let mut digest = Sha256::new();
    std::io::copy(&mut File::open(path)?, &mut digest)?;
    if hex::encode(digest.finalize()) != manifest.sha256 {
        return Err(Error::Integrity);
    }
    let stream = zstd::Decoder::new(File::open(path)?)?;
    let mut frames = Vec::new();
    let mut bytes = 0;
    for line in BufReader::new(stream).lines() {
        let line = line?;
        bytes += line.len() as u64 + 1;
        let frame: RawFrame = serde_json::from_str(&line)?;
        if frame.session_id != manifest.session_id
            || Some(frame.sequence) != manifest.first.checked_add(frames.len() as u64)
        {
            return Err(Error::Integrity);
        }
        frames.push(frame);
    }
    if bytes != manifest.bytes || frames.last().map(|f| f.sequence) != Some(manifest.last) {
        return Err(Error::Integrity);
    }
    Ok(frames)
}
