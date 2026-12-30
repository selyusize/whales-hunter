use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    io::Write,
    path::{Path, PathBuf},
};
use time::OffsetDateTime;
use uuid::Uuid;
use whales::{RawFrame, Venue};

pub fn archive(
    dir: &Path,
    venue: Venue,
    end: &str,
    payloads: &[Value],
) -> Result<PathBuf, Box<dyn std::error::Error>> {
    archive_at(dir, venue, end, payloads, OffsetDateTime::UNIX_EPOCH)
}

pub fn archive_at(
    dir: &Path,
    venue: Venue,
    end: &str,
    payloads: &[Value],
    start: OffsetDateTime,
) -> Result<PathBuf, Box<dyn std::error::Error>> {
    archive_range(dir, venue, end, payloads, start, 1)
}

pub fn archive_range(
    dir: &Path,
    venue: Venue,
    end: &str,
    payloads: &[Value],
    start: OffsetDateTime,
    first: u64,
) -> Result<PathBuf, Box<dyn std::error::Error>> {
    let path = dir.join(format!("{venue}.zst"));
    let session_id = Uuid::nil();
    let mut raw = Vec::new();
    for (index, payload) in payloads.iter().enumerate() {
        serde_json::to_writer(
            &mut raw,
            &RawFrame {
                venue,
                session_id,
                sequence: index as u64 + first,
                received_at: start + time::Duration::seconds(index as i64),
                adapter_version: "test".into(),
                payload: payload.to_string(),
            },
        )?;
        raw.write_all(b"\n")?;
    }
    let compressed = zstd::encode_all(raw.as_slice(), 3)?;
    std::fs::write(&path, &compressed)?;
    std::fs::write(
        path.with_extension("json"),
        serde_json::to_vec(&json!({
            "session_id": session_id,
            "first": first,
            "last": first + payloads.len() as u64 - 1,
            "bytes": raw.len(),
            "sha256": hex::encode(Sha256::digest(&compressed)),
            "end":end,
        }))?,
    )?;
    Ok(path)
}
