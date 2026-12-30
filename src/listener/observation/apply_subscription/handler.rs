pub use crate::observation::command::apply_subscriptions::command::{
    Declaration, Input, Operation, Request,
};
use crate::observation::{
    command::apply_subscriptions::{
        command::{Command, Update},
        handler::Handler,
    },
    error::SubscriptionError,
};

pub struct Listener {
    handler: Handler,
}

impl Listener {
    pub fn new(handler: Handler) -> Self {
        Self { handler }
    }

    pub async fn listen(&self, input: Input) -> Result<Update, SubscriptionError> {
        self.handler.handle(Command { input }).await
    }
}
