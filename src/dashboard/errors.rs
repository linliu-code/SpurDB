// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

//! Read service statuses to UI responses, in one place.

use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use tonic::Code;

use crate::query_service::flight_sql_service::BUSY_MESSAGE;

/// Client-visible text is fixed or the read service's own, never transport text.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum UiError {
    #[error("{0}")]
    BadRequest(String),
    #[error("query timed out; narrow the time range")]
    TimedOut,
    #[error("server busy, retry")]
    Busy,
    #[error("too many rows; add a filter")]
    TooManyRows,
    #[error("{0}")]
    Invalid(String),
    #[error("not found")]
    NotFound,
    #[error("{0}")]
    Unsupported(String),
    #[error("internal: {0}")]
    Internal(String),
}

impl UiError {
    pub fn status(&self) -> StatusCode {
        match self {
            UiError::BadRequest(_) | UiError::Invalid(_) => StatusCode::BAD_REQUEST,
            UiError::NotFound => StatusCode::NOT_FOUND,
            UiError::Unsupported(_) => StatusCode::NOT_IMPLEMENTED,
            UiError::TimedOut => StatusCode::GATEWAY_TIMEOUT,
            UiError::Busy => StatusCode::SERVICE_UNAVAILABLE,
            UiError::TooManyRows => StatusCode::UNPROCESSABLE_ENTITY,
            UiError::Internal(_) => StatusCode::INTERNAL_SERVER_ERROR,
        }
    }

    pub fn message(&self) -> String {
        match self {
            UiError::Internal(_) => "query failed".into(),
            other => other.to_string(),
        }
    }
}

impl IntoResponse for UiError {
    fn into_response(self) -> Response {
        if let UiError::Internal(detail) = &self {
            tracing::error!(%detail, "spurdb request failed");
        }
        (
            self.status(),
            axum::Json(serde_json::json!({ "error": self.message() })),
        )
            .into_response()
    }
}

pub fn from_status(s: &tonic::Status) -> UiError {
    match s.code() {
        Code::DeadlineExceeded => UiError::TimedOut,
        Code::ResourceExhausted if s.message() == BUSY_MESSAGE => UiError::Busy,
        Code::ResourceExhausted => UiError::TooManyRows,
        Code::InvalidArgument => UiError::Invalid(s.message().to_string()),
        code => UiError::Internal(format!("{code:?}: {}", s.message())),
    }
}

pub(crate) fn from_flight(e: arrow_flight::error::FlightError) -> UiError {
    match e {
        arrow_flight::error::FlightError::Tonic(s) => from_status(&s),
        other => UiError::Internal(other.to_string()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::query_service::execution_limits::LimitError;
    use crate::query_service::flight_sql_service::to_status;
    use tonic::Status;

    async fn body(e: UiError) -> (StatusCode, serde_json::Value) {
        let r = e.into_response();
        let status = r.status();
        let bytes = axum::body::to_bytes(r.into_body(), 1 << 16).await.unwrap();
        (status, serde_json::from_slice(&bytes).unwrap())
    }

    #[test]
    fn each_read_status_maps_per_spec() {
        let cases = [
            (
                Status::deadline_exceeded("query exceeded the 60s limit"),
                UiError::TimedOut,
            ),
            (to_status(LimitError::Busy.into()), UiError::Busy),
            (
                to_status(LimitError::TooManyRows(1_000_000).into()),
                UiError::TooManyRows,
            ),
            (
                to_status(LimitError::TimedOut(std::time::Duration::from_secs(60)).into()),
                UiError::TimedOut,
            ),
            (
                Status::invalid_argument("rejected: only SELECT is allowed"),
                UiError::Invalid("rejected: only SELECT is allowed".into()),
            ),
        ];
        for (s, want) in cases {
            assert_eq!(from_status(&s), want, "{s:?}");
        }
        for s in [
            Status::internal("query failed"),
            Status::unavailable("tcp connect error: Connection refused"),
            Status::unknown("h2 protocol error"),
        ] {
            assert!(matches!(from_status(&s), UiError::Internal(_)), "{s:?}");
        }
    }

    #[test]
    fn each_error_has_its_http_status() {
        let cases = [
            (UiError::BadRequest("x".into()), 400),
            (UiError::TimedOut, 504),
            (UiError::Busy, 503),
            (UiError::TooManyRows, 422),
            (UiError::Invalid("x".into()), 400),
            (UiError::Internal("x".into()), 500),
        ];
        for (e, code) in cases {
            assert_eq!(e.status().as_u16(), code, "{e:?}");
        }
    }

    #[tokio::test]
    async fn transport_text_never_reaches_the_body() {
        let e = from_status(&Status::unavailable("tcp connect error 10.0.0.7:8815"));
        let (status, json) = body(e).await;
        assert_eq!(status, 500);
        assert_eq!(json, serde_json::json!({ "error": "query failed" }));
    }

    #[tokio::test]
    async fn read_wording_is_passed_through() {
        let (status, json) = body(from_status(&Status::invalid_argument(
            "unknown column: nope",
        )))
        .await;
        assert_eq!(status, 400);
        assert_eq!(json["error"], "unknown column: nope");
        let (status, json) = body(UiError::TimedOut).await;
        assert_eq!(status, 504);
        assert_eq!(json["error"], "query timed out; narrow the time range");
    }
}
