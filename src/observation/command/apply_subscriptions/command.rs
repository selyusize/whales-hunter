use crate::ResearchProfile;
pub use crate::observation::entity::subscription::{
    application::{Operation, Request},
    subscription::Declaration,
};
use uuid::Uuid;

pub struct Command {
    pub input: Input,
}

pub enum Input {
    Connected(Uuid),
    Snapshot(Vec<Declaration>),
    Acknowledged(Request),
}

pub struct Planned {
    pub request: Request,
    pub config: Option<ResearchProfile>,
}

pub struct Update {
    pub bindings: Vec<crate::observation::entity::subscription::watermark::Binding>,
    pub requests: Vec<Planned>,
    pub candidates: Vec<(String, u64)>,
}
