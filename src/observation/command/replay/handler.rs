use super::command::{Command, DEDUP_LIMIT, ReplayEntry, ReplayReport};
use crate::{
    Error,
    observation::{
        entity::{
            archive_segment::archive_segment::Continuity,
            market_event::market_event::{MarketData, MarketVenue},
        },
        port::replay_source::{ReplaySource, SourceEntry},
        service::{coverage, grouping},
    },
};
use std::collections::{HashMap, HashSet, VecDeque};

pub struct Handler<'a> {
    source: &'a dyn ReplaySource,
}

impl<'a> Handler<'a> {
    pub fn new(source: &'a dyn ReplaySource) -> Self {
        Self { source }
    }

    pub fn handle(&self, command: Command<'_>) -> Result<ReplayReport, Error> {
        let Command { input, mut export } = command;
        if input.segments.is_empty() {
            return Err(Error::Config("Укажите хотя бы один сегмент".into()));
        }
        let mut report = ReplayReport::default();
        let streaming = export.is_some();
        let mut order = HashMap::new();
        let mut seen = HashMap::new();
        let mut conflicts = HashSet::new();
        let mut continuity = Continuity::default();
        let mut emit = |entry| -> Result<(), Error> {
            if let Some(write) = export.as_mut() {
                return write(&entry);
            }
            report.entries.push(entry);
            Ok(())
        };
        for segment in input.segments {
            for entry in self.source.read(&segment) {
                match entry {
                    SourceEntry::Boundary(boundary) => {
                        let venue = boundary.venue;
                        if let Some(reason) = continuity.observe(boundary) {
                            emit(ReplayEntry::Gap {
                                venue: Some(venue),
                                segment: segment.clone(),
                                reason,
                            })?;
                        }
                    }
                    SourceEntry::Event(event) => {
                        if let MarketData::Trade(trade) = &event.data {
                            let key = (
                                event.venue,
                                event.market,
                                event.symbol.clone(),
                                trade.id.clone(),
                                (event.venue == MarketVenue::Hyperliquid)
                                    .then_some(trade.executed_at_ms),
                            );
                            if let Some((first, at)) = seen.get(&key) {
                                if first == trade
                                    && *at == event.exchange_at
                                    && !conflicts.contains(&key)
                                {
                                    report.duplicate_trades += 1;
                                } else {
                                    report.conflicting_trades += 1;
                                    conflicts.insert(key);
                                    emit(ReplayEntry::Gap {
                                        venue: Some(event.venue),
                                        segment: segment.clone(),
                                        reason: format!(
                                            "Конфликт ID сделки {}: {} в кадре {}",
                                            trade.id, event.symbol, event.frame_sequence
                                        ),
                                    })?;
                                }
                                continue;
                            }
                            if streaming {
                                let stream = (event.venue, event.market, event.symbol.clone());
                                let ids = order.entry(stream).or_insert_with(VecDeque::new);
                                if ids.len() == DEDUP_LIMIT
                                    && let Some(expired) = ids.pop_front()
                                {
                                    seen.remove(&expired);
                                    conflicts.remove(&expired);
                                }
                                ids.push_back(key.clone());
                            }
                            seen.insert(key, (trade.clone(), event.exchange_at));
                        }
                        emit(ReplayEntry::Event { event })?;
                    }
                    SourceEntry::Gap { venue, reason } => emit(ReplayEntry::Gap {
                        venue,
                        segment: segment.clone(),
                        reason,
                    })?,
                }
            }
        }
        if streaming {
            return Ok(report);
        }
        let entries = report.entries.iter().map(|entry| match entry {
            ReplayEntry::Event { event } => Ok(event.as_ref()),
            ReplayEntry::Gap { venue, .. } => Err(*venue),
        });
        report.coverage = coverage::compare(entries.clone())?;
        report.coinbase_grouping = grouping::score(entries.filter_map(|entry| match entry {
            Ok(event) if event.venue == MarketVenue::Coinbase => Some(Some(event)),
            Err(None | Some(MarketVenue::Coinbase)) => Some(None),
            _ => None,
        }))?;
        Ok(report)
    }
}
