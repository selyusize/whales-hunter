use crate::{
    http::{auth::RequestContext, error::ApiError, state::HistoryState},
    observation::{aggregate::signal_overview::OverviewDto, query::get_signal::Repository},
};
use axum::{
    Extension, Json,
    extract::{Path, State, rejection::PathRejection},
    http::Uri,
};
use std::sync::Arc;

pub(crate) async fn handle<R: Repository + 'static>(
    State(state): State<Arc<HistoryState<R>>>,
    Extension(context): Extension<RequestContext>,
    uri: Uri,
    path: Result<Path<String>, PathRejection>,
) -> Result<Json<OverviewDto>, ApiError> {
    let Path(id) = path.map_err(|_| ApiError::invalid(&context.request_id))?;
    if uri.query().is_some_and(|q| !q.is_empty()) {
        return Err(ApiError::invalid(&context.request_id));
    }
    state
        .overview
        .fetch(context.principal, id)
        .await
        .map(Json)
        .map_err(|e| ApiError::from_history(e, &context.request_id))
}
