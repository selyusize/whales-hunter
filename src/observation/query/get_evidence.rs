pub mod dto;
pub mod fetcher;
pub mod query;
pub(crate) use crate::observation::{
    entity::delivery_signal::delivery_signal::HistoricalSource,
    port::history::HistoricalDeclaration,
};
