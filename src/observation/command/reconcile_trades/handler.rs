use super::command::{Command, ReconcileReport};
use crate::{
    Error,
    observation::{
        entity::{
            archive_segment::archive_segment::Continuity,
            market_event::market_event::{MarketData, MarketKind, MarketVenue},
        },
        port::{
            recent_trades::RecentTradeSource,
            replay_source::{ReplaySource, SourceEntry},
        },
        service::reconcile,
    },
};

pub struct Handler<'a> {
    archive: &'a dyn ReplaySource,
    recent: &'a dyn RecentTradeSource,
}

impl<'a> Handler<'a> {
    pub fn new(archive: &'a dyn ReplaySource, recent: &'a dyn RecentTradeSource) -> Self {
        Self { archive, recent }
    }

    pub fn handle(&self, command: Command) -> Result<ReconcileReport, Error> {
        if !matches!(command.symbol.as_str(), "BTCUSDT" | "ETHUSDT")
            || command.before_id.is_empty()
            || command.after_id.is_empty()
            || command.before_id == command.after_id
            || command.segments.is_empty()
        {
            return Err(Error::Config(
                "Укажите инструмент, разные ID границ и WS-сегменты".into(),
            ));
        }
        let recent = self.recent.read(&command.recent_json, &command.symbol)?;
        let mut observed = Vec::new();
        let mut before_session = None;
        let mut after_seen = false;
        let mut gap = false;
        let mut continuity = Continuity::default();
        for path in command.segments {
            for entry in self.archive.read(&path) {
                match entry {
                    SourceEntry::Boundary(boundary) => {
                        let venue = boundary.venue;
                        let broken = continuity.observe(boundary).is_some();
                        if broken
                            && venue == MarketVenue::Bybit
                            && before_session.is_some()
                            && !after_seen
                        {
                            gap = true;
                        }
                    }
                    SourceEntry::Event(event)
                        if event.venue == MarketVenue::Bybit
                            && event.market == MarketKind::LinearPerpetual
                            && event.symbol == command.symbol =>
                    {
                        if let MarketData::Trade(trade) = &event.data {
                            if trade.id == command.before_id && before_session.is_none() {
                                before_session = Some(event.session_id);
                            }
                            if trade.id == command.after_id && !after_seen {
                                if before_session.is_some_and(|session| session != event.session_id)
                                {
                                    gap = true;
                                }
                                after_seen = true;
                            }
                            observed.push(*event);
                        }
                    }
                    SourceEntry::Gap {
                        venue: None | Some(MarketVenue::Bybit),
                        ..
                    } if before_session.is_some() && !after_seen => gap = true,
                    _ => {}
                }
            }
        }
        Ok(reconcile::compare(
            &command.before_id,
            &command.after_id,
            &observed,
            recent,
            gap,
        ))
    }
}
