use super::command::Command;
use crate::{
    Error,
    observation::{entity::address_rank::address_rank::RankReport, service::address_rank},
};
pub struct Handler;
impl Handler {
    pub fn handle(&self, command: Command) -> Result<RankReport, Error> {
        address_rank::rank(command.cutoff_ms, command.source_complete, command.events)
    }
}
