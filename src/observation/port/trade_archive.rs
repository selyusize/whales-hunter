use crate::{Error, observation::entity::market_event::market_event::Trade};
use std::path::Path;
use time::Date;

pub struct Archive {
    pub symbol: String,
    pub date: Date,
    pub sha256: String,
    pub covered_seconds: Option<Vec<bool>>,
}

// Архив содержит только исполнения. Времени получения и книги в этом порту нет.
pub trait TradeArchive {
    fn read(
        &self,
        path: &Path,
        consume: &mut dyn FnMut(Trade) -> Result<(), Error>,
    ) -> Result<Archive, Error>;
}
