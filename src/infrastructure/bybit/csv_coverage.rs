use crate::Error;
use serde::Deserialize;
use sha2::{Digest, Sha256};
use std::{collections::HashMap, fs::File, io::Read, path::Path};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Manifest {
    version: u32,
    days: Vec<Day>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Day {
    symbol: String,
    date: String,
    sha256: String,
    covered_seconds: Vec<[usize; 2]>,
}

pub struct Coverage {
    days: HashMap<(String, String), Day>,
}

impl Coverage {
    pub fn load(path: &Path, pin: &str, archives: usize) -> Result<Self, Error> {
        const LIMIT: u64 = 8 * 1024 * 1024;
        let mut bytes = Vec::new();
        File::open(path)?.take(LIMIT + 1).read_to_end(&mut bytes)?;
        if bytes.len() as u64 > LIMIT || hex::encode(Sha256::digest(&bytes)) != pin {
            return Err(Error::Archive(
                "Не подтверждён SHA-256 манифеста покрытия CSV".into(),
            ));
        }
        let manifest: Manifest = serde_json::from_slice(&bytes)?;
        if manifest.version != 1 || manifest.days.len() != archives {
            return Err(Error::Archive(
                "Неверная версия или число архивов в манифесте CSV".into(),
            ));
        }
        let mut days = HashMap::new();
        for day in manifest.days {
            let mut end = 0;
            for &[from, to] in &day.covered_seconds {
                if from < end || from >= to || to > 86_400 {
                    return Err(Error::Archive("Неверные границы покрытия суток UTC".into()));
                }
                end = to;
            }
            if days
                .insert((day.symbol.clone(), day.date.clone()), day)
                .is_some()
            {
                return Err(Error::Archive("Повтор суток в манифесте CSV".into()));
            }
        }
        Ok(Self { days })
    }

    pub fn verify(&self, symbol: &str, date: time::Date, sha256: &str) -> Result<Vec<bool>, Error> {
        let day = self
            .days
            .get(&(symbol.into(), date.to_string()))
            .filter(|day| day.sha256 == sha256)
            .ok_or_else(|| {
                Error::Archive(format!("Манифест не подтверждает архив {symbol} {date}"))
            })?;
        let mut mask = vec![false; 86_400];
        for &[from, to] in &day.covered_seconds {
            mask[from..to].fill(true);
        }
        Ok(mask)
    }
}
