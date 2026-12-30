use super::{
    action::observation::{get_signal, get_subscription, list_signals, set_subscription},
    auth::{CredentialRegistry, RequestContext, authenticate},
    error::ApiError,
    state::{ApiState, HistoryState},
};
use crate::observation::{
    command::set_subscription::{Repository, handler::Handler},
    query::get_subscription::fetcher::Fetcher,
};
use axum::{
    Extension, Router,
    extract::DefaultBodyLimit,
    http::StatusCode,
    middleware,
    routing::{get, put},
};
use std::sync::Arc;

async fn not_found(Extension(context): Extension<RequestContext>) -> ApiError {
    ApiError::new(
        StatusCode::NOT_FOUND,
        "route_not_found",
        "Маршрут не найден",
        &context.request_id,
    )
}

async fn method_not_allowed(Extension(context): Extension<RequestContext>) -> ApiError {
    ApiError::new(
        StatusCode::METHOD_NOT_ALLOWED,
        "method_not_allowed",
        "Метод не поддерживается",
        &context.request_id,
    )
}

pub(crate) fn router<R: Repository + 'static>(
    set: Handler<Arc<R>>,
    get: Fetcher<Arc<R>>,
    credentials: CredentialRegistry,
) -> Router {
    Router::new()
        .route(
            "/api/v1/subscriptions/{id}",
            put(set_subscription::handle::<R>).get(get_subscription::handle::<R>),
        )
        .fallback(not_found)
        .method_not_allowed_fallback(method_not_allowed)
        .with_state(Arc::new(ApiState { set, get }))
        .layer(DefaultBodyLimit::max(16 * 1024))
        .layer(middleware::from_fn_with_state(credentials, authenticate))
}

pub(crate) fn history_router<R: crate::observation::query::get_signal::Repository + 'static>(
    state: HistoryState<R>,
    credentials: CredentialRegistry,
) -> Router {
    Router::new()
        .route("/api/v1/observations", get(list_signals::handle::<R>))
        .route("/api/v1/observations/{id}", get(get_signal::handle::<R>))
        .method_not_allowed_fallback(method_not_allowed)
        .with_state(Arc::new(state))
        .layer(middleware::from_fn_with_state(credentials, authenticate))
}
