use crate::observation::entity::market_event::market_event::{BookUpdate, UpdateKind};
use rust_decimal::Decimal;
use std::{collections::BTreeMap, sync::Arc};

#[derive(Clone, Debug, Default, Eq, PartialEq, serde::Serialize)]
pub struct BookState {
    pub bids: Arc<BTreeMap<Decimal, Decimal>>,
    pub asks: Arc<BTreeMap<Decimal, Decimal>>,
    pub update_id: Option<u64>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
pub enum BookError {
    #[error("Стакан ждёт снимок")]
    MissingSnapshot,
    #[error("Версия стакана регрессировала")]
    RegressedVersion,
    #[error("Противоречивый повтор обновления")]
    ConflictingUpdate,
    #[error("Некорректный уровень стакана")]
    InvalidLevel,
    #[error("Отсутствует одна из сторон стакана")]
    IncompleteBook,
    #[error("Пересечённый стакан")]
    CrossedBook,
}

#[derive(Default)]
pub struct Book {
    state: Option<BookState>,
    last_update: Option<BookUpdate>,
}

impl Book {
    pub fn state(&self) -> Option<&BookState> {
        self.state.as_ref()
    }

    pub fn reset(&mut self) {
        self.state = None;
        self.last_update = None;
    }

    pub fn apply(&mut self, update: BookUpdate) -> Result<BookState, BookError> {
        let snapshot = update.update_kind == UpdateKind::Snapshot;
        let restart = snapshot && update.update_id == Some(1);
        if update.update_id == Some(0) {
            self.reset();
            return Err(BookError::InvalidLevel);
        }
        if !snapshot && (self.state.is_none() || update.update_id == Some(1)) {
            self.reset();
            return Err(BookError::MissingSnapshot);
        }
        if !restart
            && let Some(previous) = &self.state
            && let (Some(last), Some(next)) = (previous.update_id, update.update_id)
        {
            if next < last {
                self.reset();
                return Err(BookError::RegressedVersion);
            }
            if next == last {
                if self.last_update.as_ref() == Some(&update) {
                    return Ok(previous.clone());
                }
                self.reset();
                return Err(BookError::ConflictingUpdate);
            }
        }
        let mut state = if snapshot {
            BookState::default()
        } else {
            self.state.take().ok_or(BookError::MissingSnapshot)?
        };
        for (levels, updates) in [
            (&mut state.bids, &update.bids),
            (&mut state.asks, &update.asks),
        ] {
            let levels = Arc::make_mut(levels);
            let mut prices = BTreeMap::new();
            for level in updates {
                if level.price <= Decimal::ZERO
                    || level.qty < Decimal::ZERO
                    || (snapshot
                        && prices
                            .insert(level.price, level.qty)
                            .is_some_and(|qty| qty != level.qty))
                {
                    self.reset();
                    return Err(BookError::InvalidLevel);
                }
                if level.qty == Decimal::ZERO {
                    levels.remove(&level.price);
                } else {
                    levels.insert(level.price, level.qty);
                }
            }
        }
        let (Some((bid, _)), Some((ask, _))) =
            (state.bids.last_key_value(), state.asks.first_key_value())
        else {
            self.reset();
            return Err(BookError::IncompleteBook);
        };
        if bid >= ask {
            self.reset();
            return Err(BookError::CrossedBook);
        }
        state.update_id = update.update_id;
        self.last_update = Some(update);
        self.state = Some(state.clone());
        Ok(state)
    }
}
