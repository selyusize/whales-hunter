use super::{
    action::observation::{get_subscription, set_subscription},
    auth::{CredentialRegistry, RequestContext, authenticate},
    error::ApiError,
    state::ApiState,
};
use crate::observation::{
    command::set_subscription::{Repository, handler::Handler},
    query::get_subscription::fetcher::Fetcher,
};
use axum::{
    Extension, Router, extract::DefaultBodyLimit, http::StatusCode, middleware, routing::put,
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
