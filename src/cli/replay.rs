use crate::{
    Error,
    observation::command::replay::{
        command::{ReplayInput, ReplayReport},
        handler::Handler,
    },
};

pub fn replay(input: ReplayInput, handler: &Handler<'_>) -> Result<ReplayReport, Error> {
    handler.handle(input)
}
