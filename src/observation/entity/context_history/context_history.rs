use crate::{
    Error,
    observation::entity::{
        instrument_key::instrument_key::InstrumentKey,
        market_event::market_event::{Liquidation, Side},
    },
};
use rust_decimal::Decimal;
use serde::Serialize;
use std::collections::VecDeque;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ContextValue {
    Mark,
    Index,
    OpenInterest,
}

#[derive(Clone, Debug)]
pub(crate) enum TickerEntry {
    Snapshot(i64),
    Value(Sample),
}

impl TickerEntry {
    fn received_ms(&self) -> i64 {
        match self {
            Self::Snapshot(at) => *at,
            Self::Value(sample) => sample.received_ms,
        }
    }
}

#[derive(Clone, Debug)]
pub(crate) struct Sample {
    pub field: ContextValue,
    pub exchange_ms: i64,
    pub received_ms: i64,
    pub value: Decimal,
}

pub(crate) struct LiquidationSample {
    pub exchange_ms: i64,
    pub received_ms: i64,
    pub side: Side,
    pub amount: Decimal,
}

pub struct ContextHistory {
    pub(crate) key: InstrumentKey,
    pub(crate) values: VecDeque<TickerEntry>,
    pub(crate) ticker_gaps: VecDeque<i64>,
    pub(crate) liquidations: VecDeque<LiquidationSample>,
    pub(crate) liquidation_coverage: VecDeque<(i64, bool)>,
}

impl ContextHistory {
    pub fn new(key: InstrumentKey) -> Self {
        Self {
            key,
            values: VecDeque::new(),
            ticker_gaps: VecDeque::new(),
            liquidations: VecDeque::new(),
            liquidation_coverage: VecDeque::new(),
        }
    }

    pub fn key(&self) -> &InstrumentKey {
        &self.key
    }

    pub fn record_value(
        &mut self,
        field: ContextValue,
        exchange_ms: i64,
        received_ms: i64,
        value: Decimal,
    ) -> Result<(), Error> {
        if value < Decimal::ZERO
            || (value == Decimal::ZERO && field != ContextValue::OpenInterest)
            || self
                .values
                .back()
                .is_some_and(|sample| sample.received_ms() > received_ms)
        {
            self.ticker_gap(received_ms);
            return Err(Error::Integrity);
        }
        self.push_ticker(TickerEntry::Value(Sample {
            field,
            exchange_ms,
            received_ms,
            value,
        }));
        Ok(())
    }

    pub(crate) fn snapshot(&mut self, received_ms: i64) {
        self.push_ticker(TickerEntry::Snapshot(received_ms));
    }

    fn push_ticker(&mut self, entry: TickerEntry) {
        let received_ms = entry.received_ms();
        self.values.push_back(entry);
        while self.values.len() > 8192
            || self
                .values
                .front()
                .is_some_and(|sample| received_ms.saturating_sub(sample.received_ms()) > 70_000)
        {
            self.values.pop_front();
        }
    }

    pub fn ticker_gap(&mut self, at: i64) {
        let at = self.ticker_gaps.back().map_or(at, |last| at.max(*last));
        self.ticker_gaps.push_back(at);
        while self.ticker_gaps.len() > 1024 {
            self.ticker_gaps.pop_front();
        }
    }

    pub fn liquidations_ready(&mut self, at: i64) {
        if self
            .liquidation_coverage
            .back()
            .is_none_or(|(_, ready)| !ready)
        {
            self.liquidation_coverage.push_back((at, true));
        }
        while self.liquidation_coverage.len() > 1024 {
            self.liquidation_coverage.pop_front();
        }
    }

    pub fn liquidation_gap(&mut self, at: i64) {
        if self
            .liquidation_coverage
            .back()
            .is_none_or(|(_, ready)| *ready)
        {
            self.liquidation_coverage.push_back((at, false));
        }
        while self.liquidation_coverage.len() > 1024 {
            self.liquidation_coverage.pop_front();
        }
    }

    pub fn record_liquidation(
        &mut self,
        exchange_ms: i64,
        received_ms: i64,
        value: Liquidation,
    ) -> Result<(), Error> {
        let amount = value
            .bankruptcy_price
            .checked_mul(value.qty)
            .filter(|n| n.scale() == value.bankruptcy_price.scale() + value.qty.scale());
        let Some(amount) = amount.filter(|_| {
            value.bankruptcy_price > Decimal::ZERO
                && value.qty > Decimal::ZERO
                && value.liquidated_side != Side::Unknown
        }) else {
            self.liquidation_gap(received_ms);
            return Err(Error::Integrity);
        };
        if self
            .liquidations
            .back()
            .is_some_and(|sample| sample.received_ms > received_ms)
            || exchange_ms != value.executed_at_ms
        {
            self.liquidation_gap(received_ms);
            return Err(Error::Integrity);
        }
        self.liquidations.push_back(LiquidationSample {
            exchange_ms,
            received_ms,
            side: value.liquidated_side,
            amount,
        });
        while self.liquidations.len() > 8192
            || self
                .liquidations
                .front()
                .is_some_and(|sample| received_ms.saturating_sub(sample.received_ms) > 70_000)
        {
            if let Some(old) = self.liquidations.pop_front()
                && received_ms.saturating_sub(old.received_ms) <= 5_000
            {
                self.liquidation_gap(received_ms);
            }
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
pub struct Context {
    pub long_liquidations: Option<Decimal>,
    pub short_liquidations: Option<Decimal>,
    pub oi_change: Option<Decimal>,
    pub basis_bps: Option<Decimal>,
    pub missing: Vec<ContextMissing>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ContextMissing {
    LiquidationCoverage,
    OpenInterestHistory,
    MarkIndex,
    Arithmetic,
}
