use crate::{
    Error,
    observation::entity::{
        journal_input::journal_input::CapturedInput, research::research::ResearchProfile,
    },
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

pub const VERSION: u32 = 2;
pub const LEGACY_ENGINE: &str = "whales-research-v2";
pub const PREVIOUS_ENGINE: &str = "whales-research-v2.1";
pub const FACTS_ENGINE: &str = "whales-research-v2.2";
pub const ENGINE: &str = "whales-research-v2.3";
pub const MAX_BYTES: u64 = 512 * 1024 * 1024;
pub const DEFAULT_PART_BYTES: u64 = 128 * 1024 * 1024;
pub const MAX_PARTS: usize = 8192;
pub const MAX_LINE: u64 = 2 * 1024 * 1024;
pub const MAX_RECORDS: u64 = 2_000_000;
pub const MAX_OBSERVATIONS: usize = 100_000;

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Header {
    pub version: u32,
    pub engine: String,
    pub profiles: Vec<ResearchProfile>,
    pub profiles_sha256: String,
}

#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Record {
    pub sequence: u64,
    pub previous_sha256: String,
    pub input: CapturedInput,
    pub result_sha256: String,
    pub sha256: String,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Footer {
    pub records: u64,
    pub chain_sha256: String,
}

#[derive(Deserialize, Serialize)]
#[serde(
    tag = "entry",
    content = "data",
    rename_all = "snake_case",
    deny_unknown_fields
)]
pub enum Entry {
    Header(Header),
    Record(Box<Record>),
    Footer(Footer),
}

pub fn digest(value: &impl Serialize) -> Result<String, Error> {
    Ok(hex::encode(Sha256::digest(serde_json::to_vec(value)?)))
}

pub fn record_digest(record: &Record) -> Result<String, Error> {
    digest(&(
        record.sequence,
        &record.previous_sha256,
        &record.input,
        &record.result_sha256,
    ))
}

pub fn valid_digest(hash: &str) -> bool {
    hash.len() == 64
        && hash
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}
