use crate::observation::entity::subscription::subscription::{Principal, Spec};

pub struct Command {
    pub principal: Principal,
    pub id: String,
    pub expected_revision: u64,
    pub spec: Spec,
}
