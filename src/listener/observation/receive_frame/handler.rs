use crate::{
    Error,
    observation::command::ingest::{
        command::{Command, FeedInput, IngestResult},
        handler::Handler,
    },
};
use std::sync::Arc;

pub struct Listener {
    handler: Arc<Handler>,
}

impl Listener {
    pub fn new(handler: Arc<Handler>) -> Self {
        Self { handler }
    }

    pub fn listen(&self, input: FeedInput) -> Result<IngestResult, Error> {
        self.handler.handle(Command { input })
    }
}
