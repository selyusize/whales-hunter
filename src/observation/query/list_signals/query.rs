use crate::observation::entity::subscription::subscription::Principal;

pub struct Query {
    pub principal: Principal,
    pub symbol: String,
    pub limit: u32,
    pub cursor: Option<String>,
}
