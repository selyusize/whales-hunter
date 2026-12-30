use crate::{
    http::{auth::RequestContext, error::ApiError, state::ApiState},
    observation::{
        command::set_subscription::{Repository, SubscriptionDto},
        query::get_subscription::query::Query,
    },
};
use axum::{
    Extension, Json,
    extract::{Path, State, rejection::PathRejection},
    http::Uri,
};
use std::sync::Arc;

pub(crate) async fn handle<R: Repository + 'static>(
    State(state): State<Arc<ApiState<R>>>,
    Extension(context): Extension<RequestContext>,
    uri: Uri,
    path: Result<Path<String>, PathRejection>,
) -> Result<Json<SubscriptionDto>, ApiError> {
    let Path(id) = path.map_err(|_| ApiError::invalid(&context.request_id))?;
    if uri.query().is_some_and(|q| !q.is_empty()) {
        return Err(ApiError::invalid(&context.request_id));
    }
    state
        .get
        .fetch(Query {
            principal: context.principal,
            id,
            revision: None,
        })
        .await
        .map(Json)
        .map_err(|e| ApiError::from_subscription(e, &context.request_id))
}
