use crate::{Error, observation::entity::recent_trade::recent_trade::RecentWindow};
use std::path::Path;

pub trait RecentTradeSource {
    fn read(&self, path: &Path, symbol: &str) -> Result<RecentWindow, Error>;
}
