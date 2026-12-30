use crate::observation::{
    command::set_subscription::handler::Handler, query::get_subscription::fetcher::Fetcher,
};
use std::sync::Arc;

pub(crate) struct ApiState<R> {
    pub set: Handler<Arc<R>>,
    pub get: Fetcher<Arc<R>>,
}
