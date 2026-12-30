use super::command::Command;
use crate::{
    Error,
    observation::{entity::cross_market::cross_market::Comparison, service::cross_market},
};
pub struct Handler;
impl Handler {
    pub fn handle(&self, command: Command) -> Result<Comparison, Error> {
        if command.markets.len() > 100_000 {
            return Err(Error::Config("Превышен лимит снимков".into()));
        }
        Ok(cross_market::compare(command.cutoff_ms, &command.markets))
    }
}
