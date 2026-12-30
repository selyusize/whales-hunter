use crate::observation::entity::subscription::subscription::Principal;

pub struct Query {
    pub principal: Principal,
    pub id: String,
    pub revision: Option<u64>,
}
