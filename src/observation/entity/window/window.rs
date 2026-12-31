use crate::{
    Error,
    observation::entity::{
        instrument_key::instrument_key::InstrumentKey,
        market_event::market_event::{MarketVenue, Side, Trade},
    },
};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;

#[derive(Clone, Debug, Default)]
pub(crate) struct FlowTotals {
    pub buy: Decimal,
    pub sell: Decimal,
    pub largest: Decimal,
    pub largest_side: Option<Side>,
    pub largest_id: Option<String>,
    pub last: Option<Decimal>,
}

impl FlowTotals {
    pub fn record(&mut self, trade: &Trade) -> Result<Decimal, Error> {
        let amount = trade_amount(trade)?;
        let (current, other) = match trade.side {
            Side::Buy => (self.buy, self.sell),
            Side::Sell => (self.sell, self.buy),
            Side::Unknown => return Err(Error::Integrity),
        };
        let sum = current
            .checked_add(amount)
            .filter(|value| value.scale() == current.scale().max(amount.scale()))
            .ok_or_else(|| Error::Archive("Сумма исполнений не помещается в Decimal".into()))?;
        sum.checked_add(other)
            .filter(|value| value.scale() == sum.scale().max(other.scale()))
            .ok_or_else(|| Error::Archive("Общий объём не помещается в Decimal".into()))?;
        match trade.side {
            Side::Buy => self.buy = sum,
            Side::Sell => self.sell = sum,
            Side::Unknown => return Err(Error::Integrity),
        }
        if amount > self.largest {
            self.largest = amount;
            self.largest_side = Some(trade.side);
            self.largest_id = Some(trade.id.clone());
        }
        self.last = Some(trade.price);
        Ok(amount)
    }

    pub fn net(&self) -> Decimal {
        self.buy - self.sell
    }

    pub fn dominance(&self) -> Option<Decimal> {
        self.buy.max(self.sell).checked_div(self.buy + self.sell)
    }
}

fn trade_amount(trade: &Trade) -> Result<Decimal, Error> {
    if trade.price <= Decimal::ZERO || trade.qty <= Decimal::ZERO || trade.side == Side::Unknown {
        return Err(Error::Archive("Некорректное исполнение".into()));
    }
    trade
        .price
        .checked_mul(trade.qty)
        .filter(|value| value.scale() == trade.price.scale() + trade.qty.scale())
        .ok_or_else(|| Error::Archive("Номинал не помещается в Decimal без округления".into()))
}

#[derive(Clone, Debug, Serialize)]
pub struct Correction {
    pub trade: Trade,
    pub received_ms: Option<i64>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct WindowFacts {
    pub window_start_ms: i64,
    pub window_ms: i64,
    pub closed_at_ms: i64,
    pub complete: bool,
    pub pressure_known: bool,
    pub buy_notional: Decimal,
    pub sell_notional: Decimal,
    pub net_notional: Decimal,
    pub trade_count: u64,
    pub largest_notional: Decimal,
    pub largest_trade: Option<Trade>,
    pub largest_trade_received_ms: Option<i64>,
    pub last_included_received_ms: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub largest_trade_received_at: Option<time::OffsetDateTime>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_included_received_at: Option<time::OffsetDateTime>,
}

pub struct Window {
    key: InstrumentKey,
    start_ms: i64,
    end_ms: i64,
    deadline_ms: i64,
    closed_at_ms: Option<i64>,
    step_ms: i64,
    valid: bool,
    totals: FlowTotals,
    trade_count: u64,
    largest_trade_key: Option<(String, Option<i64>)>,
    largest_trade_received_ms: Option<i64>,
    last_included_received_ms: Option<i64>,
    largest_trade_received_at: Option<time::OffsetDateTime>,
    last_included_received_at: Option<time::OffsetDateTime>,
    block_notional: Decimal,
    unknown_block_notional: Decimal,
    seen: HashMap<(String, Option<i64>), Trade>,
    corrections: Vec<Correction>,
    late_ids: HashMap<(String, Option<i64>), usize>,
    pub(crate) late_duplicate_rows: usize,
}

impl Window {
    pub fn new(
        key: InstrumentKey,
        start_ms: i64,
        duration_ms: i64,
        allowance_ms: i64,
        step_ms: i64,
    ) -> Result<Self, Error> {
        if duration_ms != 1000
            || allowance_ms < 0
            || key.symbol.is_empty()
            || !matches!(step_ms, 100 | 1000)
            || start_ms.rem_euclid(step_ms) != 0
        {
            return Err(Error::Config("Некорректные параметры окна".into()));
        }
        let end_ms = start_ms.checked_add(duration_ms).ok_or(Error::Integrity)?;
        let deadline_ms = end_ms.checked_add(allowance_ms).ok_or(Error::Integrity)?;
        Ok(Self {
            key,
            start_ms,
            end_ms,
            deadline_ms,
            closed_at_ms: None,
            step_ms,
            valid: true,
            totals: FlowTotals::default(),
            trade_count: 0,
            largest_trade_key: None,
            largest_trade_received_ms: None,
            last_included_received_ms: None,
            largest_trade_received_at: None,
            last_included_received_at: None,
            block_notional: Decimal::ZERO,
            unknown_block_notional: Decimal::ZERO,
            seen: HashMap::new(),
            corrections: Vec::new(),
            late_ids: HashMap::new(),
            late_duplicate_rows: 0,
        })
    }

    pub fn push(&mut self, trade: Trade) -> Result<(), Error> {
        self.accept(trade, None)
    }

    pub fn accept(&mut self, trade: Trade, received_ms: Option<i64>) -> Result<(), Error> {
        self.accept_captured(trade, received_ms, None)
    }

    pub(crate) fn accept_captured(
        &mut self,
        trade: Trade,
        received_ms: Option<i64>,
        received_at: Option<time::OffsetDateTime>,
    ) -> Result<(), Error> {
        let exact = received_at.filter(|at| {
            at.offset() == time::UtcOffset::UTC
                && received_ms.is_some_and(|ms| {
                    at.unix_timestamp_nanos().div_euclid(1_000_000) == i128::from(ms)
                })
        });
        if !(self.start_ms..self.end_ms).contains(&trade.executed_at_ms) {
            return Err(Error::Config("Сделка вне границ окна".into()));
        }
        let id = (
            trade.id.clone(),
            (self.key.venue == MarketVenue::Hyperliquid).then_some(trade.executed_at_ms),
        );
        if let Some(first) = self.seen.get(&id) {
            if first == &trade {
                self.late_duplicate_rows += usize::from(self.closed());
                return Ok(());
            }
            if !self.closed() {
                self.valid = false;
                return Err(Error::Archive("Конфликт ID сделки".into()));
            }
        }
        if self.closed() {
            if let Some(&index) = self.late_ids.get(&id) {
                if self.corrections[index].trade != trade {
                    return Err(Error::Archive("Конфликт ID поздней сделки".into()));
                }
                self.late_duplicate_rows += 1;
                return Ok(());
            }
            if trade.id.is_empty() || self.late_ids.len() >= 100_000 {
                return Err(Error::Archive(
                    "Недопустимый ID или превышен лимит коррекций".into(),
                ));
            }
            trade_amount(&trade)?;
            self.late_ids.insert(id, self.corrections.len());
            self.corrections.push(Correction { trade, received_ms });
            return Ok(());
        }
        if trade.id.is_empty() || self.seen.len() >= 100_000 {
            self.valid = false;
            return Err(Error::Archive(
                "Недопустимый ID или превышен лимит окна".into(),
            ));
        }
        let recorded = if trade.block_trade == Some(true)
            || (self.key.venue == MarketVenue::Bybit && trade.block_trade.is_none())
        {
            let total = if trade.block_trade == Some(true) {
                &mut self.block_notional
            } else {
                &mut self.unknown_block_notional
            };
            trade_amount(&trade).and_then(|amount| {
                *total = total
                    .checked_add(amount)
                    .filter(|n| n.scale() == total.scale().max(amount.scale()))
                    .ok_or(Error::Integrity)?;
                Ok(())
            })
        } else {
            let previous_largest = self.totals.largest;
            self.totals.record(&trade).map(|amount| {
                self.trade_count += 1;
                if amount > previous_largest {
                    self.largest_trade_key = Some(id.clone());
                    self.largest_trade_received_ms = received_ms;
                    self.largest_trade_received_at = exact;
                }
                self.last_included_received_at = if self.trade_count == 1 {
                    exact
                } else {
                    self.last_included_received_at
                        .zip(exact)
                        .map(|(last, received)| last.max(received))
                };
                if let Some(received) = received_ms {
                    self.last_included_received_ms = Some(
                        self.last_included_received_ms
                            .map_or(received, |last| last.max(received)),
                    );
                }
            })
        };
        if let Err(error) = recorded {
            self.valid = false;
            return Err(error);
        }
        self.seen.insert(id, trade);
        Ok(())
    }

    pub fn advance(&mut self, received_ms: i64) {
        if received_ms >= self.deadline_ms && !self.closed() {
            self.closed_at_ms = Some(received_ms);
        }
    }

    pub fn gap(&mut self) {
        if !self.closed() {
            self.valid = false;
        }
    }

    pub fn contains(&self, ms: i64) -> bool {
        (self.start_ms..self.end_ms).contains(&ms)
    }

    pub fn key(&self) -> &InstrumentKey {
        &self.key
    }
    pub fn start_ms(&self) -> i64 {
        self.start_ms
    }
    pub fn duration_ms(&self) -> i64 {
        self.end_ms - self.start_ms
    }
    pub fn step_ms(&self) -> i64 {
        self.step_ms
    }
    pub fn closed_at_ms(&self) -> Option<i64> {
        self.closed_at_ms
    }
    pub fn closed(&self) -> bool {
        self.closed_at_ms.is_some()
    }
    pub fn complete(&self) -> bool {
        self.closed() && self.valid
    }
    pub fn net(&self) -> Decimal {
        self.totals.net()
    }
    pub fn dominance(&self) -> Option<Decimal> {
        self.totals.dominance()
    }
    pub(crate) fn totals(&self) -> &FlowTotals {
        &self.totals
    }
    pub(crate) fn facts(&self) -> Result<WindowFacts, Error> {
        let largest_trade = self
            .largest_trade_key
            .as_ref()
            .map(|key| self.seen.get(key).cloned().ok_or(Error::Integrity))
            .transpose()?;
        if largest_trade.is_some() != (self.trade_count > 0) {
            return Err(Error::Integrity);
        }
        Ok(WindowFacts {
            window_start_ms: self.start_ms,
            window_ms: self.duration_ms(),
            closed_at_ms: self.closed_at_ms.ok_or(Error::Integrity)?,
            complete: self.complete(),
            pressure_known: self.pressure_known(),
            buy_notional: self.totals.buy,
            sell_notional: self.totals.sell,
            net_notional: self.totals.net(),
            trade_count: self.trade_count,
            largest_notional: self.totals.largest,
            largest_trade,
            largest_trade_received_ms: self.largest_trade_received_ms,
            last_included_received_ms: self.last_included_received_ms,
            largest_trade_received_at: self.largest_trade_received_at,
            last_included_received_at: self.last_included_received_at,
        })
    }

    pub fn trades(&self) -> impl Iterator<Item = &Trade> {
        self.seen.values().filter(|trade| {
            trade.block_trade != Some(true)
                && (self.key.venue != MarketVenue::Bybit || trade.block_trade == Some(false))
        })
    }
    pub fn block_notional(&self) -> Decimal {
        self.block_notional
    }
    pub fn unknown_block_notional(&self) -> Decimal {
        self.unknown_block_notional
    }
    pub fn pressure_known(&self) -> bool {
        self.unknown_block_notional.is_zero()
    }
    pub fn corrections(self) -> Vec<Correction> {
        self.corrections
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Input {
    Trade { trade: Trade },
    Gap,
    Tick,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct Observation {
    pub received_ms: i64,
    #[serde(flatten)]
    pub input: Input,
}
