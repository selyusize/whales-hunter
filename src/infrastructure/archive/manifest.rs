use crate::observation::port::history_storage::StorageError;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use uuid::Uuid;

pub(super) const MAX_BYTES: u64 = 128 * 1024 * 1024;
pub(super) const SEGMENT_RESERVATION: u64 = MAX_BYTES + 512 * 1024;
pub(super) const MAX_MANIFEST_BYTES: u64 = 64 * 1024;
pub(super) const MAX_FRAMES: u64 = 1_000_000;

#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Manifest {
    #[serde(default)]
    pub version: u32,
    #[serde(default)]
    pub key: String,
    #[serde(default)]
    pub stored_bytes: u64,
    pub session_id: Uuid,
    pub first: u64,
    pub last: u64,
    pub bytes: u64,
    pub sha256: String,
    pub end: String,
}

pub(super) fn valid_key(key: &str) -> bool {
    (key.starts_with("live/") || key.starts_with("archives/"))
        && key.split('/').all(|s| {
            !s.is_empty()
                && s != "."
                && s != ".."
                && s.bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"-_.".contains(&b))
        })
}

pub(super) fn manifest_key(key: &str) -> Result<String, StorageError> {
    if !valid_key(key) {
        return Err(StorageError::Key);
    }
    let stem = key.strip_suffix(".zst").ok_or(StorageError::Key)?;
    Ok(format!("{stem}.json"))
}

impl Manifest {
    pub fn parse(raw: &[u8], key: &str, size: u64) -> Result<Self, StorageError> {
        if raw.len() as u64 > MAX_MANIFEST_BYTES || size > SEGMENT_RESERVATION {
            return Err(StorageError::Integrity);
        }
        let mut m: Self = serde_json::from_slice(raw).map_err(|_| StorageError::Integrity)?;
        if m.version == 0 && m.key.is_empty() && m.stored_bytes == 0 {
            m.version = 1;
            m.key = key.to_owned();
            m.stored_bytes = size;
        }
        if m.version != 1
            || m.key != key
            || m.stored_bytes != size
            || size == 0
            || m.first > m.last
            || m.last - m.first >= MAX_FRAMES
            || m.bytes > MAX_BYTES
            || m.bytes == 0
            || m.sha256.len() != 64
            || !m.sha256.bytes().all(|b| b.is_ascii_hexdigit())
        {
            return Err(StorageError::Integrity);
        }
        Ok(m)
    }

    pub fn verify(&self, bytes: &[u8]) -> Result<(), StorageError> {
        if self.stored_bytes != bytes.len() as u64
            || self.sha256 != hex::encode(Sha256::digest(bytes))
        {
            return Err(StorageError::Integrity);
        }
        Ok(())
    }
}
