use super::directory::Directory;
use crate::Error;
use serde::Serialize;
use std::{
    path::{Path, PathBuf},
    time::Instant,
};
use time::OffsetDateTime;
use uuid::Uuid;

pub(crate) struct Run {
    id: Uuid,
    journal: String,
    started_at: i64,
    origin: Instant,
}

#[derive(Serialize)]
struct Boundary<'a> {
    version: u32,
    run_id: Uuid,
    journal: &'a str,
    at_unix_ms: i64,
    reason: &'a str,
    elapsed_monotonic_ms: u64,
    utc_regressed: bool,
}

impl Run {
    pub fn start(dir: &Path, guard: &Directory, previous_end: Option<i64>) -> Result<Self, Error> {
        let id = Uuid::new_v4();
        let run = Self {
            id,
            journal: format!("run-{id}.control.ndjson"),
            started_at: utc_ms(),
            origin: Instant::now(),
        };
        if previous_end.is_some_and(|at| run.started_at < at) {
            return Err(Error::Archive("UTC уменьшилось между запусками".into()));
        }
        run.write(dir, guard, "run-start", "start", run.started_at)?;
        Ok(run)
    }

    pub fn journal_path(&self, dir: &Path) -> PathBuf {
        dir.join(&self.journal)
    }

    pub fn finish(&self, dir: &Path, guard: &Directory, reason: &str) -> Result<i64, Error> {
        let at = utc_ms();
        let regressed = at < self.started_at;
        self.write(dir, guard, "run-end", reason, at)?;
        if regressed {
            return Err(Error::Archive("UTC уменьшилось во время запуска".into()));
        }
        Ok(at)
    }

    fn write(
        &self,
        dir: &Path,
        guard: &Directory,
        extension: &str,
        reason: &str,
        at: i64,
    ) -> Result<(), Error> {
        guard.check()?;
        let path = dir.join(format!("run-{}.{}", self.id, extension));
        let mut file = tempfile::NamedTempFile::new_in(dir)?;
        let utc_regressed = at < self.started_at;
        serde_json::to_writer(
            &mut file,
            &Boundary {
                version: 1,
                run_id: self.id,
                journal: &self.journal,
                at_unix_ms: at,
                reason,
                elapsed_monotonic_ms: if extension == "run-start" {
                    0
                } else {
                    u64::try_from(self.origin.elapsed().as_millis())
                        .map_err(|_| Error::Integrity)?
                },
                utc_regressed,
            },
        )?;
        file.as_file().sync_all()?;
        guard.check()?;
        file.persist_noclobber(path).map_err(|error| error.error)?;
        guard.sync()
    }
}

fn utc_ms() -> i64 {
    (OffsetDateTime::now_utc().unix_timestamp_nanos() / 1_000_000) as i64
}
