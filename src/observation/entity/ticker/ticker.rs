use crate::observation::entity::market_event::market_event::{TickerUpdate, UpdateKind};
use rust_decimal::Decimal;
use time::OffsetDateTime;

#[derive(Clone, Debug, Eq, PartialEq, serde::Serialize)]
pub struct TimedValue {
    pub value: Decimal,
    pub exchange_time_ms: Option<i64>,
    pub received_at: Option<OffsetDateTime>,
}

#[derive(Clone, Debug, Default, Eq, PartialEq, serde::Serialize)]
pub struct TickerState {
    pub mark_price: Option<TimedValue>,
    pub index_price: Option<TimedValue>,
    pub funding_rate: Option<TimedValue>,
    pub open_interest: Option<TimedValue>,
    pub single_open_interest: Option<TimedValue>,
}

#[derive(Default)]
pub struct Ticker {
    state: Option<TickerState>,
}

impl Ticker {
    pub fn state(&self) -> Option<&TickerState> {
        self.state.as_ref()
    }

    pub fn reset(&mut self) {
        self.state = None;
    }

    pub fn apply(
        &mut self,
        update: TickerUpdate,
        exchange_time_ms: Option<i64>,
        received_at: Option<OffsetDateTime>,
    ) -> bool {
        if update.update_kind == UpdateKind::Snapshot {
            self.state = Some(TickerState::default());
        }
        let Some(state) = self.state.as_mut() else {
            return false;
        };
        for (field, value) in [
            (&mut state.mark_price, update.mark_price),
            (&mut state.index_price, update.index_price),
            (&mut state.funding_rate, update.funding_rate),
            (&mut state.open_interest, update.open_interest),
            (&mut state.single_open_interest, update.single_open_interest),
        ] {
            if let Some(value) = value {
                *field = Some(TimedValue {
                    value,
                    exchange_time_ms,
                    received_at,
                });
            }
        }
        true
    }
}
