use super::command::{Command, Day, Parameters, Pilot, Report, WindowComparison};
use crate::{
    Error,
    observation::{
        entity::window::window::FlowTotals,
        port::trade_archive::TradeArchive,
        service::{baseline, pilot, sliding},
    },
};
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
        let mut sliding_history = HashMap::new();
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
            let previous = history.get(&(symbol.clone(), yesterday)).copied();
            let summary = pilot::summarize(&mut seconds, previous)?;
            let thresholds = [
                baseline::percentile(seconds.iter().map(|second| second.largest).collect())?,
                baseline::percentile(seconds.iter().map(|second| second.net().abs()).collect())?,
            ];
            history.insert((symbol.clone(), date), thresholds);
            let metrics = sliding::windows(&buckets)?;
            let sliding_thresholds = [
                baseline::percentile(metrics.iter().map(|window| window.largest).collect())?,
                baseline::percentile(metrics.iter().map(|window| window.net.abs()).collect())?,
            ];
            if let (Some(fixed), Some(sliding)) = (
                previous,
                sliding_history.get(&(symbol.clone(), yesterday)).copied(),
            ) {
                window_comparisons.push(WindowComparison {
                    symbol: symbol.clone(),
                    date: date.to_string(),
                    trained_on: yesterday.to_string(),
                    fixed: sliding::compare(
                        seconds.iter().map(|second| sliding::Metrics {
                            largest: second.largest,
                            net: second.net(),
                        }),
                        1000,
                        fixed,
                        pilot::COOLDOWN * 1000,
                    ),
                    sliding: sliding::compare(
                        metrics.into_iter(),
                        100,
                        sliding,
                        pilot::COOLDOWN * 1000,
                    ),
                    late_trades: None,
                });
            }
            sliding_history.insert((symbol.clone(), date), sliding_thresholds);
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
                p999_trade: baseline::percentile(amounts)?,
                large_trades,
                qualifying_seconds: summary.qualifying,
                missed_seconds: summary.missed,
            });
        }
        Ok(Report {
            missing: ["received_at", "BT", "orderbook"],
            coverage_proven: false,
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
