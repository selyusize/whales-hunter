use super::command::{Command, Day, Parameters, Pilot, Report};
use crate::{
    Error,
    observation::{port::trade_archive::TradeArchive, service::pilot},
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
        let mut history = HashMap::new();
        for path in command.archives {
            let mut ids = HashSet::new();
            let mut amounts = Vec::new();
            let mut seconds = vec![pilot::Second::default(); 86_400];
            let mut large_trades = 0;
            let archive = self.source.read(&path, &mut |trade| {
                let index = (trade.executed_at_ms / 1000).rem_euclid(86_400) as usize;
                let amount = seconds[index].record(&trade)?;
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
            history.insert((symbol.clone(), date), summary.thresholds);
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
                p999_trade: pilot::percentile(amounts)?,
                large_trades,
                qualifying_seconds: summary.qualifying,
                missed_seconds: summary.missed,
            });
        }
        Ok(Report {
            missing: ["received_at", "BT", "orderbook"],
            parameters: Parameters {
                large_usdt: pilot::LARGE,
                dominance_percent: 80,
                quantile_per_mille: pilot::QUANTILE_PER_MILLE,
                cooldown_seconds: pilot::COOLDOWN,
                price_offsets_seconds: [1, pilot::HORIZON],
                move_bps: pilot::MOVE_BPS,
            },
            days,
            pilots,
        })
    }
}
