use super::super::archive::writer::{RawFrame, Writer};
use crate::{Error, Venue};
use std::{
    collections::BTreeMap,
    time::{Duration, Instant},
};

#[derive(Default)]
struct Channel {
    frames: u64,
    bytes: u64,
    lag_count: u64,
    lag_sum: i128,
    max_lag: Option<i128>,
}

pub(super) struct Report {
    rows: BTreeMap<&'static str, Channel>,
    started: Instant,
    next: Instant,
    venue: Venue,
    pub gaps: u64,
}

impl Report {
    pub fn new(venue: Venue, channels: &[&'static str]) -> Self {
        let started = Instant::now();
        Self {
            rows: channels
                .iter()
                .map(|&name| (name, Channel::default()))
                .collect(),
            started,
            next: started + Duration::from_secs(86400),
            venue,
            gaps: 0,
        }
    }

    pub fn count(
        &mut self,
        frame: &RawFrame,
        channel: &str,
        ms: Option<i64>,
        writer: &Writer,
    ) -> Result<bool, Error> {
        let Some(row) = self.rows.get_mut(channel) else {
            return Ok(false);
        };
        row.frames += 1;
        row.bytes += frame.payload.len() as u64;
        if let Some(ms) = ms {
            let lag = frame.received_at.unix_timestamp_nanos() / 1_000_000 - i128::from(ms);
            row.lag_sum += lag;
            row.lag_count += 1;
            row.max_lag = Some(row.max_lag.map_or(lag, |max| max.max(lag)));
        }
        self.periodic(writer)?;
        Ok(true)
    }

    pub fn periodic(&mut self, writer: &Writer) -> Result<(), Error> {
        if Instant::now() >= self.next {
            self.print(writer)?;
        }
        Ok(())
    }

    pub fn print(&mut self, writer: &Writer) -> Result<(), Error> {
        let mut archive_bytes = 0;
        let prefix = format!("{}-", self.venue);
        for entry in std::fs::read_dir(&writer.dir)? {
            let entry = entry?;
            if entry.file_name().to_string_lossy().starts_with(&prefix) {
                archive_bytes += entry.metadata()?.len();
            }
        }
        tracing::info!(venue=%self.venue,elapsed_seconds=self.started.elapsed().as_secs(),archive_bytes,"Размер архива на диске");
        for (channel, row) in &self.rows {
            tracing::info!(venue=%self.venue,channel,elapsed_seconds=self.started.elapsed().as_secs(),frames=row.frames,bytes=row.bytes,
                lag_samples=row.lag_count,mean_lag_ms=?row.lag_sum.checked_div(i128::from(row.lag_count)),max_lag_ms=?row.max_lag,gaps=self.gaps,"Сводка записи");
        }
        let elapsed = self.started.elapsed().as_secs();
        self.next = self.started + Duration::from_secs((elapsed / 86400 + 1) * 86400);
        Ok(())
    }
}
