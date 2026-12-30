use super::command::{Command, Day, Parameters, Pilot, Report, WindowComparison};
use crate::{
    Error,
    observation::{
        entity::window::window::FlowTotals,
        port::trade_archive::TradeArchive,
        service::{baseline, pilot, sliding},
    },
};
use rust_decimal::Decimal;
use std::collections::{HashMap, HashSet};

pub struct Handler<'a> {
    source: &'a dyn TradeArchive,
}

impl<'a> Handler<'a> {
    pub fn new(source: &'a dyn TradeArchive) -> Self {
        Self { source }
    }

    pub fn handle(&self, command: Command) -> Result<Report, Error> {
        if command.archives.is_empty() {
            return Err(Error::Config("Укажите хотя бы один архив".into()));
        }
        let mut days = Vec::new();
        let mut pilots = Vec::new();
        let mut window_comparisons = Vec::new();

        let mut history = HashMap::new();
        for path in command.archives {
            let mut ids = HashSet::new();
            let mut amounts = Vec::new();
            let mut seconds = vec![FlowTotals::default(); 86_400];
            let mut buckets = vec![FlowTotals::default(); 864_000];
            let mut large_trades = 0;
            let archive = self.source.read(&path, &mut |trade| {
                let index = (trade.executed_at_ms / 1000).rem_euclid(86_400) as usize;
                let amount = seconds[index].record(&trade)?;
                let bucket = trade.executed_at_ms.div_euclid(100).rem_euclid(864_000) as usize;
                buckets[bucket].record(&trade)?;
                if !ids.insert(trade.id) {
                    return Err(Error::Archive("повтор trdMatchID".into()));
                }
                amounts.push(amount);
                large_trades += usize::from(amount >= pilot::LARGE);
                Ok(())
            })?;
            let symbol = archive.symbol;
            let date = archive.date;
            if history.contains_key(&(symbol.clone(), date)) {
                return Err(Error::Config(format!("Повтор архива {symbol} {date}")));
            }
            let yesterday = date.previous_day().ok_or(Error::Integrity)?;
            let verified = archive.covered_seconds.is_some();
            let previous =
                history
                    .get(&(symbol.clone(), yesterday))
                    .copied()
                    .filter(|(fixed, sliding)| {
                        !verified || *fixed != [Decimal::ZERO; 2] || *sliding != [Decimal::ZERO; 2]
                    });
            let pilot_thresholds = previous
                .map(|(fixed, _)| fixed)
                .filter(|fixed| !verified || *fixed != [Decimal::ZERO; 2]);
            // Без манифеста сохраняем расчёт исторического пилота. У него нет
            // подтверждённых окон, даже если исходный файл распакован без ошибок.
            let known = archive
                .covered_seconds
                .unwrap_or_else(|| vec![true; 86_400]);
            if known.len() != seconds.len() {
                return Err(Error::Integrity);
            }
            let summary = pilot::summarize(&mut seconds, pilot_thresholds, &known)?;
            let fixed_windows =
                seconds
                    .iter()
                    .zip(&known)
                    .map(|(second, &known)| sliding::Metrics {
                        known,
                        largest: second.largest,
                        net: second.net(),
                    });
            let metrics = sliding::windows(&buckets, &known)?;
            let (fixed_baseline, fixed_thresholds) = baseline::window_thresholds(
                fixed_windows
                    .clone()
                    .filter(|w| w.known)
                    .map(|w| (w.largest, w.net)),
                seconds.len(),
                verified,
            )?;
            let (sliding_baseline, sliding_thresholds) = baseline::window_thresholds(
                metrics
                    .iter()
                    .filter(|w| w.known)
                    .map(|w| (w.largest, w.net)),
                metrics.len(),
                verified,
            )?;
            history.insert(
                (symbol.clone(), date),
                (fixed_thresholds, sliding_thresholds),
            );
            if let Some((fixed, sliding)) = previous {
                window_comparisons.push(WindowComparison {
                    symbol: symbol.clone(),
                    date: date.to_string(),
                    trained_on: yesterday.to_string(),
                    fixed: sliding::compare(fixed_windows, 1000, fixed, pilot::COOLDOWN * 1000),
                    sliding: sliding::compare(
                        metrics.into_iter(),
                        100,
                        sliding,
                        pilot::COOLDOWN * 1000,
                    ),
                    late_trades: None,
                });
            }

            if let Some(outcomes) = summary.outcomes {
                pilots.push(Pilot {
                    symbol: symbol.clone(),
                    date: date.to_string(),
                    trained_on: yesterday.to_string(),
                    outcomes,
                });
            }
            days.push(Day {
                symbol,
                date: date.to_string(),
                sha256: archive.sha256,
                rows: amounts.len(),
                unknown_seconds: seconds.len() - fixed_baseline.covered_windows,
                fixed_baseline,
                sliding_baseline,
                p999_trade: baseline::percentile(amounts)?,
                large_trades,
                qualifying_seconds: summary.qualifying,
                missed_seconds: summary.missed,
            });
        }
        Ok(Report {
            missing: ["received_at", "BT", "orderbook"],
            coverage_proven: days.iter().all(|day| day.unknown_seconds == 0),
            coverage_manifest_sha256: command.coverage_manifest_sha256,
            live_profile_ready: false,
            parameters: Parameters {
                large_usdt: pilot::LARGE,
                dominance_percent: 80,
                quantile_per_mille: baseline::QUANTILE_PER_MILLE,
                cooldown_seconds: pilot::COOLDOWN,
                price_offsets_seconds: [1, pilot::HORIZON],
                move_bps: pilot::MOVE_BPS,
            },
            days,
            pilots,
            window_comparisons,
        })
    }
}
