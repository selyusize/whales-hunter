use crate::{
    Error,
    observation::entity::{book::book::BookState, instrument_key::instrument_key::InstrumentKey},
};
use rust_decimal::Decimal;
use std::collections::VecDeque;

pub(crate) struct BookSample {
    pub exchange_ms: i64,
    pub received_ms: i64,
    pub state: BookState,
}

pub(crate) enum BookEntry {
    Sample(BookSample),
    Gap(i64),
    Untimed(i64),
}

impl BookEntry {
    pub fn received_ms(&self) -> i64 {
        match self {
            Self::Sample(sample) => sample.received_ms,
            Self::Gap(at) | Self::Untimed(at) => *at,
        }
    }
}

pub struct BookHistory {
    pub(crate) key: InstrumentKey,
    pub(crate) tick_size: Option<Decimal>,
    pub(crate) entries: VecDeque<BookEntry>,
}

impl BookHistory {
    pub fn new(key: InstrumentKey, tick_size: Option<Decimal>) -> Self {
        Self {
            key,
            tick_size: tick_size.filter(|tick| *tick > Decimal::ZERO),
            entries: VecDeque::new(),
        }
    }

    pub fn record(
        &mut self,
        exchange_ms: i64,
        received_ms: i64,
        state: BookState,
    ) -> Result<(), Error> {
        let valid = state
            .bids
            .last_key_value()
            .zip(state.asks.first_key_value())
            .is_some_and(|((bid, _), (ask, _))| bid < ask)
            && state
                .bids
                .iter()
                .chain(state.asks.iter())
                .all(|(price, qty)| *price > Decimal::ZERO && *qty > Decimal::ZERO);
        if !valid
            || self
                .entries
                .back()
                .is_some_and(|entry| entry.received_ms() > received_ms)
            || matches!(self.entries.back(), Some(BookEntry::Sample(previous)) if previous.exchange_ms > exchange_ms)
        {
            self.gap(received_ms);
            return Err(Error::Integrity);
        }
        self.entries.push_back(BookEntry::Sample(BookSample {
            exchange_ms,
            received_ms,
            state,
        }));
        self.trim(received_ms);
        Ok(())
    }

    pub(crate) fn untimed(&mut self, received_ms: i64) {
        self.entries.push_back(BookEntry::Untimed(received_ms));
        self.trim(received_ms);
    }

    pub(crate) fn has_time(&self) -> bool {
        matches!(self.entries.back(), Some(BookEntry::Sample(_)))
    }

    pub fn gap(&mut self, received_ms: i64) {
        let at = self
            .entries
            .back()
            .map_or(received_ms, |entry| entry.received_ms().max(received_ms));
        if !matches!(self.entries.back(), Some(BookEntry::Gap(_))) {
            self.entries.push_back(BookEntry::Gap(at));
        }
        self.trim(at);
    }

    fn trim(&mut self, now: i64) {
        while self.entries.len() > 4096
            || self
                .entries
                .front()
                .is_some_and(|entry| now.saturating_sub(entry.received_ms()) > 10_000)
        {
            self.entries.pop_front();
        }
    }
}
