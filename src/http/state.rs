use crate::observation::{
    command::set_subscription::handler::Handler, query::get_subscription::fetcher::Fetcher,
};
use std::sync::Arc;

pub(crate) struct ApiState<R> {
    pub set: Handler<Arc<R>>,
    pub get: Fetcher<Arc<R>>,
}

pub(crate) struct HistoryState<R> {
    pub list: crate::observation::query::list_signals::fetcher::Fetcher<R>,
    pub overview: crate::observation::aggregate::signal_overview::Aggregate<R>,
}
