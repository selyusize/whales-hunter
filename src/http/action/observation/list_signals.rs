use crate::{
    http::{auth::RequestContext, error::ApiError, state::HistoryState},
    observation::query::list_signals::{Repository, dto::Page, query::Query},
};
use axum::{
    Extension, Json,
    extract::{Query as HttpQuery, State, rejection::QueryRejection},
};
use serde::Deserialize;
use std::sync::Arc;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Params {
    symbol: String,
    limit: Option<u32>,
    cursor: Option<String>,
}

pub(crate) async fn handle<R: Repository + 'static>(
    State(state): State<Arc<HistoryState<R>>>,
    Extension(context): Extension<RequestContext>,
    query: Result<HttpQuery<Params>, QueryRejection>,
) -> Result<Json<Page>, ApiError> {
    let HttpQuery(params) = query.map_err(|_| ApiError::invalid(&context.request_id))?;
    state
        .list
        .fetch(Query {
            principal: context.principal,
            symbol: params.symbol,
            limit: params.limit.unwrap_or(50),
            cursor: params.cursor,
        })
        .await
        .map(Json)
        .map_err(|e| ApiError::from_history(e, &context.request_id))
}
