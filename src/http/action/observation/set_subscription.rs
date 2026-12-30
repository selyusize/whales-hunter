use crate::{
    http::{auth::RequestContext, error::ApiError, state::ApiState},
    observation::command::set_subscription::{Command, PutRequest, Repository, SubscriptionDto},
};
use axum::{
    Extension, Json,
    extract::{
        Path, State,
        rejection::{JsonRejection, PathRejection},
    },
    http::{StatusCode, Uri},
};
use std::sync::Arc;

pub(crate) async fn handle<R: Repository + 'static>(
    State(state): State<Arc<ApiState<R>>>,
    Extension(context): Extension<RequestContext>,
    uri: Uri,
    path: Result<Path<String>, PathRejection>,
    body: Result<Json<PutRequest>, JsonRejection>,
) -> Result<Json<SubscriptionDto>, ApiError> {
    let Path(id) = path.map_err(|_| ApiError::invalid(&context.request_id))?;
    if uri.query().is_some_and(|q| !q.is_empty()) {
        return Err(ApiError::invalid(&context.request_id));
    }
    let Json(input) = body.map_err(|error| {
        if error.status() == StatusCode::PAYLOAD_TOO_LARGE {
            ApiError::new(
                StatusCode::PAYLOAD_TOO_LARGE,
                "payload_too_large",
                "Слишком большой запрос",
                &context.request_id,
            )
        } else {
            ApiError::invalid(&context.request_id)
        }
    })?;
    state
        .set
        .handle(Command {
            principal: context.principal,
            id,
            expected_revision: input.expected_revision,
            spec: input.spec,
        })
        .await
        .map(Json)
        .map_err(|e| ApiError::from_subscription(e, &context.request_id))
}
