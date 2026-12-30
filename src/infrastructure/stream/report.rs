use super::super::archive::writer::{RawFrame, Writer};
use crate::{Error, Venue};
use std::{
    collections::BTreeMap,
    time::{Duration, Instant},
};

#[derive(Default)]
struct Instrument {
    events: u64,
    decode_gaps: u64,
    max_exchange_lag_ms: Option<i64>,
}

#[derive(Default)]
struct Channel {
    instruments: BTreeMap<String, Instrument>,
    max_queue_lag_us: u64,
    max_queue_depth: usize,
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
    pub fn new(venue: Venue, channels: &[&'static str], symbols: &[String]) -> Self {
        let started = Instant::now();
        Self {
            rows: channels
                .iter()
                .map(|&name| {
                    let mut row = Channel::default();
                    for symbol in symbols {
                        row.instruments
                            .insert(symbol.clone(), Instrument::default());
                    }
                    (name, row)
                })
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
        queue_lag: Duration,
        depth: usize,
    ) -> bool {
        let Some(row) = self.rows.get_mut(channel) else {
            return false;
        };
        row.frames += 1;
        row.max_queue_lag_us = row
            .max_queue_lag_us
            .max(u64::try_from(queue_lag.as_micros()).unwrap_or(u64::MAX));
        row.max_queue_depth = row.max_queue_depth.max(depth);
        row.bytes += frame.payload.len() as u64;
        if let Some(ms) = ms {
            let lag = frame.received_at.unix_timestamp_nanos() / 1_000_000 - i128::from(ms);
            row.lag_sum += lag;
            row.lag_count += 1;
            row.max_lag = Some(row.max_lag.map_or(lag, |max| max.max(lag)));
        }
        true
    }

    pub fn decoded(&mut self, channel: &str, symbol: &str, lag_ms: Option<i64>) {
        if let Some(row) = self
            .rows
            .get_mut(channel)
            .and_then(|row| row.instruments.get_mut(symbol))
        {
            row.events += 1;
            row.max_exchange_lag_ms = row.max_exchange_lag_ms.max(lag_ms);
        }
    }

    pub fn decode_gap(&mut self, channel: &str, symbol: &str) {
        if let Some(row) = self
            .rows
            .get_mut(channel)
            .and_then(|row| row.instruments.get_mut(symbol))
        {
            row.decode_gaps += 1;
        }
    }

    pub fn periodic(&mut self, writer: &Writer) -> Result<(), Error> {
        if Instant::now() >= self.next {
            self.print(writer)?;
        }
        Ok(())
    }

    pub fn print(&mut self, writer: &Writer) -> Result<(), Error> {
        tracing::info!(venue=%self.venue,elapsed_seconds=self.started.elapsed().as_secs(),
            run_archive_bytes=writer.run_archive_bytes,session_gaps=self.gaps,"Сводка площадки");
        for (channel, row) in &self.rows {
            tracing::info!(venue=%self.venue,channel,elapsed_seconds=self.started.elapsed().as_secs(),frames=row.frames,bytes=row.bytes,
                lag_samples=row.lag_count,mean_lag_ms=?row.lag_sum.checked_div(i128::from(row.lag_count)),max_lag_ms=?row.max_lag,
                max_queue_lag_us=row.max_queue_lag_us,max_queue_depth=row.max_queue_depth,"Сводка записи");
            for (symbol, stats) in &row.instruments {
                tracing::info!(venue=%self.venue, channel, symbol, events=stats.events, decode_gaps=stats.decode_gaps,
                    max_exchange_lag_ms=stats.max_exchange_lag_ms, "Сводка инструмента");
            }
        }
        let elapsed = self.started.elapsed().as_secs();
        self.next = self.started + Duration::from_secs((elapsed / 86400 + 1) * 86400);
        Ok(())
    }
}
