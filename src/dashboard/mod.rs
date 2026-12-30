// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

//! The `spurdb` trace explorer, a plain Flight SQL client of the read service.

pub mod api;
pub mod assets;
pub mod client;
pub mod config;
pub mod cost;
pub mod errors;
pub mod evals;
pub mod experiments;
pub mod json;
pub mod params;
pub mod sql;
pub mod tree;

use std::sync::Arc;
use std::time::Instant;

use arrow::record_batch::RecordBatch;
use axum::extract::Request;
use axum::http::StatusCode;
use axum::middleware::Next;
use axum::response::Response;
use axum::routing::{get, MethodRouter};
use axum::Router;
use metrics::{counter, histogram};

use crate::common::telemetry::names;
pub use client::ReadClient;
pub use cost::Prices;
pub use errors::UiError;

#[async_trait::async_trait]
pub trait Reader: Send + Sync {
    async fn query(&self, sql: &str) -> Result<Vec<RecordBatch>, UiError>;
}

#[derive(Clone)]
pub struct AppState {
    pub read: Arc<dyn Reader>,
    pub prices: Arc<Prices>,
    /// False in Parquet mode, which has no eval tables: the eval GETs answer 501.
    pub evals: bool,
}

impl AppState {
    pub fn new(read: Arc<dyn Reader>, prices: Arc<Prices>) -> Self {
        Self {
            read,
            prices,
            evals: true,
        }
    }
}

pub fn router(state: AppState) -> Router {
    let evals = evals::routes(state.evals);
    Router::new()
        .route("/api/traces", tracked("traces", get(api::list_traces)))
        .route(
            "/api/observations",
            tracked("observations", get(api::list_observations)),
        )
        .route(
            "/api/sessions",
            tracked("sessions", get(api::list_sessions)),
        )
        .route("/api/users", tracked("users", get(api::list_users)))
        .route("/api/dashboard", tracked("dashboard", get(api::dashboard)))
        .route("/api/traces/{id}", tracked("trace", get(api::get_trace)))
        .route(
            "/api/spans/{trace_id}/{span_id}",
            tracked("span", get(api::get_span)),
        )
        .merge(evals)
        .fallback(assets::serve)
        .with_state(state)
        .layer(crate::writer::endpoint::body_idle_timeout())
}

/// A fixed label per route: a raw path label is unbounded.
fn tracked(endpoint: &'static str, r: MethodRouter<AppState>) -> MethodRouter<AppState> {
    r.layer(axum::middleware::from_fn(
        move |req: Request, next: Next| observe(endpoint, req, next),
    ))
}

async fn observe(endpoint: &'static str, req: Request, next: Next) -> Response {
    let started = Instant::now();
    let resp = next.run(req).await;
    counter!(names::UI_REQUESTS, "endpoint" => endpoint, "outcome" => outcome(resp.status()))
        .increment(1);
    histogram!(names::UI_REQUEST_SECONDS, "endpoint" => endpoint)
        .record(started.elapsed().as_secs_f64());
    resp
}

fn outcome(s: StatusCode) -> &'static str {
    match s.as_u16() {
        200..=299 => "ok",
        404 => "not_found",
        400 => "bad_request",
        422 => "too_many_rows",
        501 => "unsupported",
        503 => "busy",
        504 => "timeout",
        _ => "error",
    }
}

pub fn metrics_router(handle: metrics_exporter_prometheus::PrometheusHandle) -> Router {
    Router::new()
        .route("/health", get(|| async { "ok" }))
        .route(
            "/metrics",
            get(move || {
                crate::common::telemetry::record_process_cpu();
                let body = crate::common::telemetry::render(&handle);
                async move {
                    (
                        [(
                            axum::http::header::CONTENT_TYPE,
                            "text/plain; version=0.0.4",
                        )],
                        body,
                    )
                }
            }),
        )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::query_service::metrics::testing::{self, Capture};
    use axum::body::Body;
    use tower::ServiceExt;

    struct Fake(Result<(), UiError>);

    #[async_trait::async_trait]
    impl Reader for Fake {
        async fn query(&self, _: &str) -> Result<Vec<RecordBatch>, UiError> {
            self.0.clone().map(|_| vec![])
        }
    }

    fn app(query: Result<(), UiError>) -> Router {
        router(AppState::new(
            Arc::new(Fake(query)),
            Arc::new(Prices::default()),
        ))
    }

    fn get(path: &str) -> axum::http::Request<Body> {
        axum::http::Request::get(path).body(Body::empty()).unwrap()
    }

    async fn json(r: Response) -> serde_json::Value {
        let b = axum::body::to_bytes(r.into_body(), 1 << 16).await.unwrap();
        serde_json::from_slice(&b).unwrap()
    }

    #[tokio::test]
    async fn eval_gets_answer_501_without_eval_tables_and_read_with_them() {
        let paths = [
            "/api/v1/datasets",
            "/api/v1/datasets/d",
            "/api/v1/datasets/d/items",
            "/api/v1/datasets/d/items/i",
            "/api/v1/datasets/d/versions",
            "/api/v1/datasets/d/versions/1/items",
            "/api/v1/scores",
            "/api/v1/scores/s",
        ];
        for p in paths {
            let mut state = AppState::new(Arc::new(Fake(Ok(()))), Arc::new(Prices::default()));
            state.evals = false;
            let r = router(state).oneshot(get(p)).await.unwrap();
            assert_eq!(r.status(), 501, "{p}");
            assert!(json(r).await["error"]
                .as_str()
                .unwrap()
                .contains("SPURDB_TABLE_FORMAT=iceberg"));
            let r = app(Ok(())).oneshot(get(p)).await.unwrap();
            assert_ne!(r.status(), 501, "{p}");
        }
    }

    #[tokio::test]
    async fn the_api_answers_without_a_session() {
        let r = app(Ok(())).oneshot(get("/api/traces")).await.unwrap();
        assert_eq!(r.status(), 200);
        assert!(r.headers().get("set-cookie").is_none());
        let r = app(Ok(())).oneshot(get("/api/session")).await.unwrap();
        assert_eq!(r.status(), 404, "sign-in is gone");
    }

    #[tokio::test]
    async fn a_read_failure_is_not_leaked() {
        let r = app(Err(UiError::Internal("tcp connect error 10.1.2.3".into())))
            .oneshot(get("/api/traces"))
            .await
            .unwrap();
        assert_eq!(r.status(), 500);
        assert_eq!(json(r).await["error"], "query failed");
    }

    #[test]
    fn requests_are_counted_by_fixed_endpoint_and_outcome() {
        let cap = Capture::default();
        testing::run(&cap, async {
            let r = app(Err(UiError::TimedOut))
                .oneshot(get("/api/traces?x=1"))
                .await
                .unwrap();
            assert_eq!(r.status(), 504);
        });
        assert_eq!(
            cap.counter("spurdb_ui_requests_total{endpoint=traces,outcome=timeout}"),
            1
        );
        assert_eq!(
            cap.observations("spurdb_ui_request_seconds{endpoint=traces}"),
            1
        );
        assert!(
            cap.counter_names().iter().all(|n| !n.contains("/api")),
            "{:?}",
            cap.counter_names()
        );
    }

    #[tokio::test]
    async fn unknown_api_paths_are_json_404s_not_the_frontend() {
        for p in ["/api/nope", "/api/traces/a/b/c"] {
            let r = app(Ok(())).oneshot(get(p)).await.unwrap();
            assert_eq!(r.status(), 404, "{p}");
            assert_eq!(json(r).await["error"], "not found", "{p}");
        }
        let r = app(Ok(())).oneshot(get("/traces")).await.unwrap();
        assert!(matches!(r.status().as_u16(), 200 | 503), "{}", r.status());
        assert!(r.headers()["content-type"]
            .to_str()
            .unwrap()
            .starts_with("text/html"));
    }
}
