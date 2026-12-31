pub use crate::observation::command::publish_status::command::{
    Binding, Instrument, SourceGeneration, State, StatusInput,
};
use crate::observation::{
    command::publish_status::{command::Command, handler::Handler},
    error::SubscriptionError,
};
pub struct Listener {
    handler: Handler,
}
impl Listener {
    pub fn new(handler: Handler) -> Self {
        Self { handler }
    }
    pub async fn listen(&self, input: StatusInput) -> Result<(), SubscriptionError> {
        self.handler.handle(Command { input }).await
    }
}
