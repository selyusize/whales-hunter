use crate::observation::error::{HistoryError, SubscriptionError};
use axum::{
    Json,
    http::{StatusCode, header},
    response::{IntoResponse, Response},
};
use serde::Serialize;

#[derive(Serialize)]
struct ErrorBody {
    code: &'static str,
    message: &'static str,
    request_id: String,
}

pub(crate) struct ApiError {
    status: StatusCode,
    body: ErrorBody,
}

impl ApiError {
    pub fn new(
        status: StatusCode,
        code: &'static str,
        message: &'static str,
        request_id: &str,
    ) -> Self {
        Self {
            status,
            body: ErrorBody {
                code,
                message,
                request_id: request_id.into(),
            },
        }
    }

    pub fn invalid(request_id: &str) -> Self {
        Self::new(
            StatusCode::BAD_REQUEST,
            "invalid_request",
            "Некорректный запрос",
            request_id,
        )
    }

    pub fn from_history(error: HistoryError, request_id: &str) -> Self {
        let (status, code, message) = match error {
            HistoryError::Invalid => (
                StatusCode::BAD_REQUEST,
                "invalid_request",
                "Некорректный запрос",
            ),
            HistoryError::NotFound => (
                StatusCode::NOT_FOUND,
                "signal_not_found",
                "Наблюдение не найдено",
            ),
            HistoryError::Corrupt(_) => (
                StatusCode::INTERNAL_SERVER_ERROR,
                "internal_error",
                "Внутренняя ошибка",
            ),
            HistoryError::Unavailable(_) => (
                StatusCode::SERVICE_UNAVAILABLE,
                "dependency_unavailable",
                "Хранилище недоступно",
            ),
        };
        Self::new(status, code, message, request_id)
    }
    pub fn from_subscription(error: SubscriptionError, request_id: &str) -> Self {
        let (status, code, message) = match error {
            SubscriptionError::Invalid(_) => (
                StatusCode::BAD_REQUEST,
                "invalid_request",
                "Некорректный запрос",
            ),
            SubscriptionError::Forbidden => {
                (StatusCode::FORBIDDEN, "forbidden", "Недостаточно прав")
            }
            SubscriptionError::NotFound => (
                StatusCode::NOT_FOUND,
                "subscription_not_found",
                "Подписка не найдена",
            ),
            SubscriptionError::Conflict => (
                StatusCode::CONFLICT,
                "revision_conflict",
                "Конфликт ревизий",
            ),
            SubscriptionError::Corrupt(_) => (
                StatusCode::INTERNAL_SERVER_ERROR,
                "internal_error",
                "Внутренняя ошибка",
            ),
            SubscriptionError::Unavailable(_) => (
                StatusCode::SERVICE_UNAVAILABLE,
                "dependency_unavailable",
                "Хранилище недоступно",
            ),
        };
        Self::new(status, code, message, request_id)
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let mut response = (self.status, Json(self.body)).into_response();
        if self.status == StatusCode::UNAUTHORIZED {
            response.headers_mut().insert(
                header::WWW_AUTHENTICATE,
                header::HeaderValue::from_static("Bearer"),
            );
        }
        response
    }
}
