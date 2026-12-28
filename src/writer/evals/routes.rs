// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

//! `/api/v1/scores` on the writer. Ack = the Iceberg commit succeeded.

use crate::writer::endpoint::{read_capped, WriteError};
use crate::writer::evals::scores::{self, EvalStore, ScoreError};
use axum::body::Body;
use axum::extract::{Path, State};
use axum::http::{header, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{patch, post};
use axum::{Json, Router};
use serde_json::{json, Value};
use std::sync::Arc;

const MAX_BODY_BYTES: usize = 8 << 20;

#[derive(Clone)]
pub(crate) struct EvalState {
    /// None in Iceberg mode when the eval tables could not be opened at start.
    pub store: Option<Arc<EvalStore>>,
    pub iceberg: bool,
}

pub(crate) fn router(state: EvalState) -> Router {
    Router::new()
        .route("/api/v1/scores", post(create))
        .route("/api/v1/scores/{score_id}", patch(update).delete(delete))
        .with_state(state)
}

impl IntoResponse for ScoreError {
    fn into_response(self) -> Response {
        let (status, body) = match self {
            ScoreError::Invalid(m) => (StatusCode::BAD_REQUEST, json!({ "error": m })),
            ScoreError::TooLarge(m) => (StatusCode::PAYLOAD_TOO_LARGE, json!({ "error": m })),
            ScoreError::Unsupported(m) => (StatusCode::NOT_IMPLEMENTED, json!({ "error": m })),
            ScoreError::NotFound(m) => (StatusCode::NOT_FOUND, json!({ "error": m })),
            ScoreError::Conflict {
                message,
                current_revision,
            } => (
                StatusCode::CONFLICT,
                json!({ "error": message, "current_revision": current_revision }),
            ),
            ScoreError::Busy(m) => {
                tracing::warn!(error = %m, "score write not committed");
                return (
                    StatusCode::SERVICE_UNAVAILABLE,
                    [(header::RETRY_AFTER, "1")],
                    Json(json!({ "error": m })),
                )
                    .into_response();
            }
            ScoreError::Internal(m) => {
                tracing::error!(error = %m, "score write failed");
                (StatusCode::INTERNAL_SERVER_ERROR, json!({ "error": m }))
            }
        };
        (status, Json(body)).into_response()
    }
}

fn store(state: &EvalState) -> Result<Arc<EvalStore>, ScoreError> {
    if !state.iceberg {
        return Err(ScoreError::Unsupported(
            "scores need an Iceberg table; set SPURDB_TABLE_FORMAT=iceberg".into(),
        ));
    }
    state.store.clone().ok_or_else(|| {
        ScoreError::Busy("eval tables are unavailable; see the writer's start-up log".into())
    })
}

async fn json_body(body: Body) -> Result<Value, ScoreError> {
    let bytes = read_capped(body, MAX_BODY_BYTES)
        .await
        .map_err(|e| match e {
            WriteError::PayloadTooLarge { limit } => {
                ScoreError::TooLarge(format!("body exceeds {limit} bytes"))
            }
            other => ScoreError::Invalid(format!("{other:?}")),
        })?;
    serde_json::from_slice(&bytes)
        .map_err(|e| ScoreError::Invalid(format!("body is not JSON: {e}")))
}

/// Runs the write in an owned task, so a dropped connection cannot abandon a commit halfway.
async fn owned<T: Send + 'static>(
    work: impl std::future::Future<Output = Result<T, ScoreError>> + Send + 'static,
) -> Result<T, ScoreError> {
    tokio::spawn(work)
        .await
        .map_err(|e| ScoreError::Internal(format!("score task: {e}")))?
}

async fn create(State(state): State<EvalState>, body: Body) -> Response {
    let store = match store(&state) {
        Ok(s) => s,
        Err(e) => return e.into_response(),
    };
    let body = match json_body(body).await {
        Ok(b) => b,
        Err(e) => return e.into_response(),
    };
    let items = match body.get("scores").and_then(Value::as_array) {
        Some(items) if !items.is_empty() && items.len() <= scores::MAX_BATCH => items,
        _ => {
            return ScoreError::Invalid(format!(
                "body must be {{\"scores\": [...]}} with 1-{} items",
                scores::MAX_BATCH
            ))
            .into_response()
        }
    };
    let parsed = match items
        .iter()
        .enumerate()
        .map(|(i, item)| {
            scores::parse_create(item).map_err(|e| match e {
                ScoreError::Invalid(m) => ScoreError::Invalid(format!("scores[{i}]: {m}")),
                other => other,
            })
        })
        .collect::<Result<Vec<_>, _>>()
    {
        Ok(p) => p,
        Err(e) => return e.into_response(),
    };
    match owned(async move { store.create(parsed).await }).await {
        Ok(ids) => Json(json!({
            "scores": ids
                .into_iter()
                .map(|id| json!({ "score_id": id, "revision": 1 }))
                .collect::<Vec<_>>()
        }))
        .into_response(),
        Err(e) => e.into_response(),
    }
}

async fn update(
    State(state): State<EvalState>,
    Path(score_id): Path<String>,
    body: Body,
) -> Response {
    let store = match store(&state) {
        Ok(s) => s,
        Err(e) => return e.into_response(),
    };
    let body = match json_body(body).await {
        Ok(b) => b,
        Err(e) => return e.into_response(),
    };
    let (id, (if_revision, content)) =
        match scores::score_id(&score_id).and_then(|id| Ok((id, scores::parse_update(&body)?))) {
            Ok(p) => p,
            Err(e) => return e.into_response(),
        };
    let response_id = id.clone();
    match owned(async move { store.update(&id, if_revision, content).await }).await {
        Ok(revision) => {
            Json(json!({ "score_id": response_id, "revision": revision })).into_response()
        }
        Err(e) => e.into_response(),
    }
}

async fn delete(State(state): State<EvalState>, Path(score_id): Path<String>) -> Response {
    let store = match store(&state) {
        Ok(s) => s,
        Err(e) => return e.into_response(),
    };
    let id = match scores::score_id(&score_id) {
        Ok(id) => id,
        Err(e) => return e.into_response(),
    };
    let response_id = id.clone();
    match owned(async move { store.delete(&id).await }).await {
        Ok(()) => Json(json!({ "score_id": response_id, "deleted": true })).into_response(),
        Err(e) => e.into_response(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::writer::evals::table::tests::{scratch, sql_config};
    use axum::http::Request;
    use tower::ServiceExt;

    struct App {
        dir: std::path::PathBuf,
        store: Arc<EvalStore>,
        router: Router,
    }

    impl Drop for App {
        fn drop(&mut self) {
            std::fs::remove_dir_all(&self.dir).ok();
        }
    }

    async fn app(tag: &str) -> App {
        let dir = scratch(tag);
        let store = crate::writer::evals::table::open_all(&sql_config(&dir, "db")).await;
        App {
            dir,
            store: store.clone().unwrap(),
            router: router(EvalState {
                store,
                iceberg: true,
            }),
        }
    }

    async fn call(router: &Router, method: &str, path: &str, body: Body) -> (u16, Value, Response) {
        let req = Request::builder()
            .method(method)
            .uri(path)
            .header("content-type", "application/json")
            .body(body)
            .unwrap();
        let r = router.clone().oneshot(req).await.unwrap();
        let status = r.status().as_u16();
        let headers = r.headers().clone();
        let bytes = axum::body::to_bytes(r.into_body(), 1 << 20).await.unwrap();
        let body = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
        let mut back = Response::new(Body::empty());
        *back.headers_mut() = headers;
        (status, body, back)
    }

    fn content() -> Value {
        json!({
            "name": "helpfulness", "value_type": "NUMERIC", "numeric_value": 0.5,
            "subject_type": "TRACE", "subject_id": "t1", "source": "HUMAN",
        })
    }

    fn with(mut v: Value, key: &str, val: Value) -> Value {
        v.as_object_mut().unwrap().insert(key.into(), val);
        v
    }

    fn body(v: Value) -> Body {
        Body::from(v.to_string())
    }

    #[tokio::test]
    async fn the_score_lifecycle_maps_to_its_status_codes() {
        let a = app("routes-life").await;
        let r = &a.router;
        let (s, b, _) = call(
            r,
            "POST",
            "/api/v1/scores",
            body(json!({ "scores": [with(content(), "score_id", json!("s1")), content()] })),
        )
        .await;
        assert_eq!(s, 200, "{b}");
        assert_eq!(b["scores"][0], json!({ "score_id": "s1", "revision": 1 }));
        assert_eq!(b["scores"][1]["revision"], 1);
        assert_ne!(b["scores"][1]["score_id"], "s1");

        let patch = |rev: i64| body(with(content(), "if_revision", json!(rev)));
        let (s, b, _) = call(r, "PATCH", "/api/v1/scores/s1", patch(1)).await;
        assert_eq!((s, b), (200, json!({ "score_id": "s1", "revision": 2 })));

        let (s, b, _) = call(
            r,
            "PATCH",
            "/api/v1/scores/s1",
            body(with(
                with(content(), "numeric_value", json!(0.9)),
                "if_revision",
                json!(1),
            )),
        )
        .await;
        assert_eq!(s, 409, "{b}");
        assert_eq!(b["current_revision"], 2);

        let (s, b, _) = call(r, "PATCH", "/api/v1/scores/missing", patch(1)).await;
        assert_eq!(s, 404, "{b}");

        let (s, b, _) = call(r, "DELETE", "/api/v1/scores/s1", Body::empty()).await;
        assert_eq!((s, b), (200, json!({ "score_id": "s1", "deleted": true })));

        let (s, b, _) = call(r, "PATCH", "/api/v1/scores/s1", patch(2)).await;
        assert_eq!(s, 409, "{b}");
    }

    #[tokio::test]
    async fn a_dropped_request_still_commits_its_update() {
        let a = app("routes-drop").await;
        let r = a.router.clone();
        let (s, _, _) = call(
            &r,
            "POST",
            "/api/v1/scores",
            body(json!({ "scores": [with(content(), "score_id", json!("s1"))] })),
        )
        .await;
        assert_eq!(s, 200);
        let (reached, at_commit) = tokio::sync::oneshot::channel::<()>();
        let (release, released) = tokio::sync::oneshot::channel::<()>();
        a.store.before_next_commit(Box::new(move || {
            Box::pin(async move {
                reached.send(()).ok();
                released.await.ok();
            })
        }));
        let request = tokio::spawn(async move {
            call(
                &r,
                "PATCH",
                "/api/v1/scores/s1",
                body(with(content(), "if_revision", json!(1))),
            )
            .await
        });
        at_commit.await.unwrap();
        request.abort();
        assert!(request.await.unwrap_err().is_cancelled());
        release.send(()).ok();
        let next = with(
            with(content(), "numeric_value", json!(0.9)),
            "if_revision",
            json!(2),
        );
        let (s, b, _) = call(&a.router, "PATCH", "/api/v1/scores/s1", body(next)).await;
        assert_eq!((s, b["revision"].clone()), (200, json!(3)), "{b}");
    }

    #[tokio::test]
    async fn malformed_requests_get_400_or_413_and_write_nothing() {
        let a = app("routes-bad").await;
        let r = &a.router;
        let bad_item =
            json!({ "scores": [content(), with(content(), "value_type", json!("TEXT"))] });
        let cases: Vec<(&str, &str, Body, u16, &str)> = vec![
            (
                "POST",
                "/api/v1/scores",
                Body::from("{not json"),
                400,
                "not JSON",
            ),
            (
                "POST",
                "/api/v1/scores",
                body(json!({ "scores": [] })),
                400,
                "1-1000",
            ),
            ("POST", "/api/v1/scores", body(bad_item), 400, "scores[1]"),
            (
                "PATCH",
                "/api/v1/scores/s1",
                body(content()),
                400,
                "if_revision",
            ),
            (
                "POST",
                "/api/v1/scores",
                Body::from(vec![b' '; MAX_BODY_BYTES + 1]),
                413,
                "exceeds",
            ),
        ];
        for (method, path, b, want, needle) in cases {
            let (s, b, _) = call(r, method, path, b).await;
            assert_eq!(s, want, "{method} {path}: {b}");
            assert!(b["error"].as_str().unwrap().contains(needle), "{b}");
        }
        let (s, _, _) = call(
            r,
            "PATCH",
            "/api/v1/scores/s1",
            body(with(content(), "if_revision", json!(1))),
        )
        .await;
        assert_eq!(s, 404, "the rejected batch must not have created anything");
    }

    #[tokio::test]
    async fn without_iceberg_501_and_without_tables_503() {
        let parquet = router(EvalState {
            store: None,
            iceberg: false,
        });
        let (s, b, _) = call(&parquet, "DELETE", "/api/v1/scores/s1", Body::empty()).await;
        assert_eq!(s, 501);
        assert!(b["error"]
            .as_str()
            .unwrap()
            .contains("SPURDB_TABLE_FORMAT=iceberg"));

        let unopened = router(EvalState {
            store: None,
            iceberg: true,
        });
        let (s, _, r) = call(&unopened, "POST", "/api/v1/scores", body(json!({}))).await;
        assert_eq!(s, 503);
        assert_eq!(r.headers().get(header::RETRY_AFTER).unwrap(), "1");
    }
}
