use super::command::{Command, Episode, Report, Series};
use crate::{
    Error,
    observation::{
        entity::{
            signal::signal::Detector,
            window::window::{Input, Window},
        },
        service::flow,
    },
};
use std::collections::HashSet;

pub struct Handler;

impl Handler {
    pub fn handle(&self, command: Command) -> Result<Report, Error> {
        let span = command
            .until_ms
            .checked_sub(command.from_ms)
            .ok_or(Error::Integrity)?;
        if !(1000..=3_600_000).contains(&span)
            || command.from_ms.rem_euclid(1000) != 0
            || command.until_ms.rem_euclid(1000) != 0
            || command.allowance_ms < 0
            || command.observations.len() > 100_000
            || command
                .observations
                .windows(2)
                .any(|pair| pair[0].received_ms > pair[1].received_ms)
        {
            return Err(Error::Config(
                "Некорректный диапазон или порядок записи".into(),
            ));
        }
        let first_gap = command
            .observations
            .iter()
            .position(|observation| matches!(observation.input, Input::Gap));
        let mut results = Vec::new();
        for (step, profile) in [(1000, &command.fixed), (100, &command.sliding)] {
            if profile.step_ms != step || profile.duration_ms != 1000 || profile.key != command.key
            {
                return Err(Error::Config("Профиль не соответствует серии окон".into()));
            }
            let count = ((span - 1000) / step + 1) as usize;
            let mut rows = vec![Vec::new(); count];
            for (index, observation) in command.observations.iter().enumerate() {
                let Input::Trade { trade } = &observation.input else {
                    continue;
                };
                if !(command.from_ms..command.until_ms).contains(&trade.executed_at_ms) {
                    continue;
                }
                let relative = trade.executed_at_ms - command.from_ms;
                let last = (relative / step) as usize;
                let first = (((relative - 999).max(0) + step - 1) / step) as usize;
                for bucket in rows.iter_mut().take(last + 1).skip(first) {
                    bucket.push(index);
                }
            }
            let mut result = Series {
                step_ms: step,
                windows: count,
                complete_windows: 0,
                raw_signals: 0,
                repeated_signals: 0,
                late_window_rows: 0,
                late_duplicate_rows: 0,
                late_rejected_rows: 0,
                distinct_late_trades: 0,
                episodes: Vec::new(),
            };
            let mut latest = [None::<usize>; 2];
            let mut late = HashSet::new();
            for (index, row) in rows.into_iter().enumerate() {
                let start = command.from_ms + index as i64 * step;
                let cutoff = start
                    .checked_add(1000)
                    .and_then(|end| end.checked_add(command.allowance_ms))
                    .ok_or(Error::Integrity)?;
                let close = command
                    .observations
                    .partition_point(|observation| observation.received_ms < cutoff);
                let close_at = command
                    .observations
                    .get(close)
                    .map(|observation| observation.received_ms);
                let mut window =
                    Window::new(command.key.clone(), start, 1000, command.allowance_ms, step)?;
                if !command.source_complete || first_gap.is_some_and(|gap| gap <= close) {
                    window.gap();
                }
                for i in row {
                    let observation = &command.observations[i];
                    let Input::Trade { trade } = &observation.input else {
                        return Err(Error::Integrity);
                    };
                    window.advance(
                        close_at
                            .filter(|at| *at <= observation.received_ms)
                            .unwrap_or(observation.received_ms),
                    );
                    if window
                        .accept(trade.clone(), Some(observation.received_ms))
                        .is_err()
                    {
                        if window.closed() {
                            result.late_rejected_rows += 1;
                        } else {
                            window.gap();
                        }
                    }
                }
                if let Some(at) = close_at {
                    window.advance(at);
                }
                result.complete_windows += usize::from(window.complete());
                for signal in flow::detect(&window, profile) {
                    result.raw_signals += 1;
                    let detector = match signal.detector {
                        Detector::Single => 0,
                        Detector::Net => 1,
                    };
                    if let Some(episode) = latest[detector].and_then(|i| result.episodes.get_mut(i))
                        && episode.first.side == signal.side
                        && signal.window_start_ms <= episode.last_window_end_ms
                    {
                        result.repeated_signals += 1;
                        episode.raw_windows += 1;
                        episode.last_window_end_ms = signal.window_start_ms + 1000;
                        if signal.amount > episode.maximum.amount {
                            episode.maximum = signal;
                        }
                    } else {
                        latest[detector] = Some(result.episodes.len());
                        result.episodes.push(Episode {
                            last_window_end_ms: signal.window_start_ms + 1000,
                            first: signal.clone(),
                            maximum: signal,
                            raw_windows: 1,
                        });
                    }
                }
                result.late_duplicate_rows += window.late_duplicate_rows;
                let corrections = window.corrections();
                result.late_window_rows += corrections.len();
                for correction in corrections {
                    let time = (command.key.venue == crate::MarketVenue::Hyperliquid)
                        .then_some(correction.trade.executed_at_ms);
                    late.insert((correction.trade.id, time));
                }
            }
            result.distinct_late_trades = late.len();
            results.push(result);
        }
        let sliding = results.pop().ok_or(Error::Integrity)?;
        let fixed = results.pop().ok_or(Error::Integrity)?;
        Ok(Report {
            key: command.key,
            from_ms: command.from_ms,
            until_ms: command.until_ms,
            fixed,
            sliding,
        })
    }
}
