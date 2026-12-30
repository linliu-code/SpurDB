// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

//! `/api/v1/scores` and `/api/v1/datasets` on the writer. Ack = the Iceberg commit succeeded.

use crate::writer::endpoint::{read_capped, WriteError};
use crate::writer::evals::datasets;
use crate::writer::evals::experiments;
use crate::writer::evals::scores::{self, EvalError, EvalStore};
use axum::body::Body;
use axum::extract::{Path, Query, State};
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
        .route("/api/v1/datasets", post(create_dataset))
        .route("/api/v1/datasets/{dataset_id}", patch(update_dataset))
        .route("/api/v1/datasets/{dataset_id}/items", post(add_items))
        .route(
            "/api/v1/datasets/{dataset_id}/items/{item_id}",
            patch(update_item).delete(delete_item),
        )
        .route("/api/v1/datasets/{dataset_id}/versions", post(publish))
        .route("/api/v1/experiments/runs", post(create_run))
        .route("/api/v1/experiments/runs/{run_id}", patch(update_run))
        .route(
            "/api/v1/experiments/runs/{run_id}/results",
            post(write_results),
        )
        .with_state(state)
}

impl IntoResponse for EvalError {
    fn into_response(self) -> Response {
        let (status, body) = match self {
            EvalError::Invalid(m) => (StatusCode::BAD_REQUEST, json!({ "error": m })),
            EvalError::TooLarge(m) => (StatusCode::PAYLOAD_TOO_LARGE, json!({ "error": m })),
            EvalError::Unsupported(m) => (StatusCode::NOT_IMPLEMENTED, json!({ "error": m })),
            EvalError::NotFound(m) => (StatusCode::NOT_FOUND, json!({ "error": m })),
            EvalError::Conflict {
                message,
                current_revision,
            } => (
                StatusCode::CONFLICT,
                json!({ "error": message, "current_revision": current_revision }),
            ),
            EvalError::Unfinished {
                missing,
                unfinished,
                missing_count,
                unfinished_count,
            } => (
                StatusCode::CONFLICT,
                json!({
                    "error": "run has unfinished examples",
                    "missing": missing,
                    "unfinished": unfinished,
                    "missing_count": missing_count,
                    "unfinished_count": unfinished_count,
                }),
            ),
            EvalError::Busy(m) => {
                tracing::warn!(error = %m, "eval write not committed");
                return (
                    StatusCode::SERVICE_UNAVAILABLE,
                    [(header::RETRY_AFTER, "1")],
                    Json(json!({ "error": m })),
                )
                    .into_response();
            }
            EvalError::Internal(m) => {
                tracing::error!(error = %m, "eval write failed");
                (StatusCode::INTERNAL_SERVER_ERROR, json!({ "error": m }))
            }
        };
        (status, Json(body)).into_response()
    }
}

fn store(state: &EvalState) -> Result<Arc<EvalStore>, EvalError> {
    if !state.iceberg {
        return Err(EvalError::Unsupported(
            "eval tables need an Iceberg table; set SPURDB_TABLE_FORMAT=iceberg".into(),
        ));
    }
    state.store.clone().ok_or_else(|| {
        EvalError::Busy("eval tables are unavailable; see the writer's start-up log".into())
    })
}

async fn json_body(body: Body) -> Result<Value, EvalError> {
    json_body_or_empty(body)
        .await?
        .ok_or_else(|| EvalError::Invalid("body is not JSON: it is empty".into()))
}

/// The body as JSON; `None` when it is empty.
async fn json_body_or_empty(body: Body) -> Result<Option<Value>, EvalError> {
    let bytes = read_capped(body, MAX_BODY_BYTES)
        .await
        .map_err(|e| match e {
            WriteError::PayloadTooLarge { limit } => {
                EvalError::TooLarge(format!("body exceeds {limit} bytes"))
            }
            other => EvalError::Invalid(format!("{other:?}")),
        })?;
    if bytes.iter().all(u8::is_ascii_whitespace) {
        return Ok(None);
    }
    serde_json::from_slice(&bytes)
        .map(Some)
        .map_err(|e| EvalError::Invalid(format!("body is not JSON: {e}")))
}

/// Runs the write in an owned task, so a dropped connection cannot abandon a commit halfway.
async fn owned<T: Send + 'static>(
    work: impl std::future::Future<Output = Result<T, EvalError>> + Send + 'static,
) -> Result<T, EvalError> {
    tokio::spawn(work)
        .await
        .map_err(|e| EvalError::Internal(format!("eval write task: {e}")))?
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
            return EvalError::Invalid(format!(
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
                EvalError::Invalid(m) => EvalError::Invalid(format!("scores[{i}]: {m}")),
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

/// Unwraps a step's result, or returns its error as the response.
macro_rules! step {
    ($e:expr) => {
        match $e {
            Ok(v) => v,
            Err(e) => return EvalError::into_response(e),
        }
    };
}

fn item_json((item_id, revision, revision_id): (String, i64, String)) -> Value {
    json!({ "item_id": item_id, "revision": revision, "revision_id": revision_id })
}

async fn create_dataset(State(state): State<EvalState>, body: Body) -> Response {
    let store = step!(store(&state));
    let body = step!(json_body(body).await);
    let (id, content) = step!(datasets::parse_dataset_create(&body));
    let (id, revision) = step!(owned(async move { store.create_dataset(id, content).await }).await);
    Json(json!({ "dataset_id": id, "revision": revision })).into_response()
}

async fn update_dataset(
    State(state): State<EvalState>,
    Path(dataset_id): Path<String>,
    body: Body,
) -> Response {
    let store = step!(store(&state));
    let body = step!(json_body(body).await);
    let id = step!(datasets::id("dataset_id", &dataset_id));
    let (if_revision, content) = step!(datasets::parse_dataset_update(&body));
    let response_id = id.clone();
    let revision =
        step!(owned(async move { store.update_dataset(&id, if_revision, content).await }).await);
    Json(json!({ "dataset_id": response_id, "revision": revision })).into_response()
}

async fn add_items(
    State(state): State<EvalState>,
    Path(dataset_id): Path<String>,
    body: Body,
) -> Response {
    let store = step!(store(&state));
    let body = step!(json_body(body).await);
    let id = step!(datasets::id("dataset_id", &dataset_id));
    let items = match body.get("items").and_then(Value::as_array) {
        Some(items) if !items.is_empty() && items.len() <= datasets::MAX_ITEMS => items,
        _ => {
            return EvalError::Invalid(format!(
                "body must be {{\"items\": [...]}} with 1-{} items",
                datasets::MAX_ITEMS
            ))
            .into_response()
        }
    };
    let parsed = step!(items
        .iter()
        .enumerate()
        .map(|(i, item)| {
            datasets::parse_item_create(item).map_err(|e| match e {
                EvalError::Invalid(m) => EvalError::Invalid(format!("items[{i}]: {m}")),
                other => other,
            })
        })
        .collect::<Result<Vec<_>, _>>());
    let added = step!(owned(async move { store.add_items(&id, parsed).await }).await);
    Json(json!({ "items": added.into_iter().map(item_json).collect::<Vec<_>>() })).into_response()
}

async fn update_item(
    State(state): State<EvalState>,
    Path((dataset_id, item_id)): Path<(String, String)>,
    body: Body,
) -> Response {
    let store = step!(store(&state));
    let body = step!(json_body(body).await);
    let id = step!(datasets::id("dataset_id", &dataset_id));
    let item = step!(datasets::id("item_id", &item_id));
    let (if_revision, content) = step!(datasets::parse_item_update(&body));
    let revised = step!(
        owned(async move { store.update_item(&id, &item, if_revision, content).await }).await
    );
    Json(item_json(revised)).into_response()
}

async fn delete_item(
    State(state): State<EvalState>,
    Path((dataset_id, item_id)): Path<(String, String)>,
    Query(q): Query<std::collections::HashMap<String, String>>,
) -> Response {
    let store = step!(store(&state));
    let id = step!(datasets::id("dataset_id", &dataset_id));
    let item = step!(datasets::id("item_id", &item_id));
    let if_revision = match q.get("if_revision").and_then(|r| r.parse::<i64>().ok()) {
        Some(r) if (1..i64::MAX).contains(&r) => r,
        _ => {
            return EvalError::Invalid("`?if_revision=` is required: a revision >= 1".into())
                .into_response()
        }
    };
    let deleted =
        step!(owned(async move { store.delete_item(&id, &item, if_revision).await }).await);
    let mut body = item_json(deleted);
    body["deleted"] = json!(true);
    Json(body).into_response()
}

async fn publish(
    State(state): State<EvalState>,
    Path(dataset_id): Path<String>,
    body: Body,
) -> Response {
    let store = step!(store(&state));
    let body = step!(json_body_or_empty(body).await);
    let id = step!(datasets::id("dataset_id", &dataset_id));
    let (description, source) = step!(datasets::parse_publish(&body.unwrap_or_else(|| json!({}))));
    let response_id = id.clone();
    let (version, created) =
        step!(owned(async move { store.publish(&id, description, source).await }).await);
    Json(json!({ "dataset_id": response_id, "version": version, "created": created }))
        .into_response()
}

async fn create_run(State(state): State<EvalState>, body: Body) -> Response {
    let store = step!(store(&state));
    let body = step!(json_body(body).await);
    let (id, content) = step!(experiments::parse_run_create(&body));
    let (id, revision) = step!(owned(async move { store.create_run(id, content).await }).await);
    Json(json!({ "run_id": id, "revision": revision })).into_response()
}

async fn update_run(
    State(state): State<EvalState>,
    Path(run_id): Path<String>,
    body: Body,
) -> Response {
    let store = step!(store(&state));
    let body = step!(json_body(body).await);
    let id = step!(datasets::id("run_id", &run_id));
    let update = step!(experiments::parse_run_update(&body));
    let response_id = id.clone();
    let revision = step!(owned(async move { store.update_run(&id, update).await }).await);
    Json(json!({ "run_id": response_id, "revision": revision })).into_response()
}

async fn write_results(
    State(state): State<EvalState>,
    Path(run_id): Path<String>,
    body: Body,
) -> Response {
    let store = step!(store(&state));
    let body = step!(json_body(body).await);
    let id = step!(datasets::id("run_id", &run_id));
    let entries = match body.get("results").and_then(Value::as_array) {
        Some(r) if !r.is_empty() && r.len() <= experiments::MAX_RESULTS => r,
        _ => {
            return EvalError::Invalid(format!(
                "body must be {{\"results\": [...]}} with 1-{} results",
                experiments::MAX_RESULTS
            ))
            .into_response()
        }
    };
    let mut batch = Vec::with_capacity(entries.len());
    for (i, e) in entries.iter().enumerate() {
        batch.push(step!(experiments::parse_result(e).map_err(|e| match e {
            EvalError::Invalid(m) => EvalError::Invalid(format!("results[{i}]: {m}")),
            other => other,
        })));
    }
    let written = step!(owned(async move { store.write_results(&id, batch).await }).await);
    let results: Vec<Value> = written
        .into_iter()
        .map(|(result_id, item_id, attempt, revision)| {
            json!({ "result_id": result_id, "item_id": item_id, "attempt": attempt, "revision": revision })
        })
        .collect();
    Json(json!({ "results": results })).into_response()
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
        let (s, _, _) = call(
            &parquet,
            "POST",
            "/api/v1/datasets/d/versions",
            Body::empty(),
        )
        .await;
        assert_eq!(s, 501);

        let unopened = router(EvalState {
            store: None,
            iceberg: true,
        });
        let (s, _, r) = call(&unopened, "POST", "/api/v1/scores", body(json!({}))).await;
        assert_eq!(s, 503);
        assert_eq!(r.headers().get(header::RETRY_AFTER).unwrap(), "1");
        let (s, _, _) = call(&unopened, "POST", "/api/v1/datasets", body(json!({}))).await;
        assert_eq!(s, 503);
    }

    #[tokio::test]
    async fn the_dataset_lifecycle_maps_to_its_status_codes() {
        let a = app("routes-datasets").await;
        let r = &a.router;
        let (s, b, _) = call(
            r,
            "POST",
            "/api/v1/datasets",
            body(json!({"dataset_id": "d", "name": "qa"})),
        )
        .await;
        assert_eq!((s, b), (200, json!({"dataset_id": "d", "revision": 1})));
        let (s, b, _) = call(r, "POST", "/api/v1/datasets", body(json!({"name": "qa"}))).await;
        assert_eq!(
            (s, b["dataset_id"].clone()),
            (200, json!("d")),
            "same content: a retry"
        );
        let other = json!({"name": "qa", "description": "x"});
        let (s, _, _) = call(r, "POST", "/api/v1/datasets", body(other)).await;
        assert_eq!(s, 409, "name taken");
        let items = json!({"items": [{"item_id": "i", "input": {"q": 1}}]});
        let (s, b, _) = call(r, "POST", "/api/v1/datasets/d/items", body(items.clone())).await;
        assert_eq!(s, 200, "{b}");
        assert_eq!(b["items"][0]["revision"], 1);
        let (s, _, _) = call(r, "POST", "/api/v1/datasets/d/items", body(items)).await;
        assert_eq!(s, 200, "retry");
        let (s, _, _) = call(
            r,
            "POST",
            "/api/v1/datasets/none/items",
            body(json!({"items": [{"input": 1}]})),
        )
        .await;
        assert_eq!(s, 404);
        let (s, b, _) = call(r, "POST", "/api/v1/datasets/d/versions", Body::empty()).await;
        assert_eq!(
            (s, b),
            (
                200,
                json!({"dataset_id": "d", "version": 1, "created": true})
            )
        );
        let edit = json!({"if_revision": 1, "input": {"q": 2}, "status": "active"});
        let (s, b, _) = call(r, "PATCH", "/api/v1/datasets/d/items/i", body(edit.clone())).await;
        assert_eq!((s, b["revision"].clone()), (200, json!(2)));
        let (s, b, _) = call(
            r,
            "PATCH",
            "/api/v1/datasets/d/items/i",
            body(json!({"if_revision": 1, "input": 3, "status": "active"})),
        )
        .await;
        assert_eq!((s, b["current_revision"].clone()), (409, json!(2)));
        let (s, _, _) = call(r, "DELETE", "/api/v1/datasets/d/items/i", Body::empty()).await;
        assert_eq!(s, 400, "a delete needs if_revision");
        let (s, b, _) = call(
            r,
            "DELETE",
            "/api/v1/datasets/d/items/i?if_revision=abc",
            Body::empty(),
        )
        .await;
        assert_eq!(s, 400);
        assert!(b["error"].is_string(), "{b}");
        let (s, b, _) = call(
            r,
            "DELETE",
            "/api/v1/datasets/d/items/i?if_revision=2",
            Body::empty(),
        )
        .await;
        assert_eq!((s, b["deleted"].clone()), (200, json!(true)));
        let (s, b, _) = call(
            r,
            "POST",
            "/api/v1/datasets/d/versions",
            body(json!({"description": "v2"})),
        )
        .await;
        assert_eq!((s, b["version"].clone()), (200, json!(2)));
        let (s, _, _) = call(
            r,
            "PATCH",
            "/api/v1/datasets/d",
            body(json!({"if_revision": 1, "name": "qa", "status": "archived"})),
        )
        .await;
        assert_eq!(s, 200);
        let (s, _, _) = call(r, "POST", "/api/v1/datasets/d/versions", Body::empty()).await;
        assert_eq!(s, 409, "archived");
    }

    #[tokio::test]
    async fn an_experiment_over_http_finalizes_only_when_every_example_is_final() {
        let a = app("routes-experiments").await;
        let r = &a.router;
        call(
            r,
            "POST",
            "/api/v1/datasets",
            body(json!({"dataset_id": "d", "name": "qa"})),
        )
        .await;
        let items = json!({"items": [{"item_id": "a", "input": 1}, {"item_id": "b", "input": 2}]});
        call(r, "POST", "/api/v1/datasets/d/items", body(items)).await;
        call(r, "POST", "/api/v1/datasets/d/versions", Body::empty()).await;
        let run = json!({"run_id": "r", "name": "v3", "dataset_id": "d", "dataset_version": 1, "status": "RUNNING"});
        let (s, b, _) = call(r, "POST", "/api/v1/experiments/runs", body(run)).await;
        assert_eq!((s, b), (200, json!({"run_id": "r", "revision": 1})));
        let results = json!({"results": [{"item_id": "a", "attempt": 1, "status": "SUCCEEDED", "actual_output": "x"}]});
        let (s, b, _) = call(
            r,
            "POST",
            "/api/v1/experiments/runs/r/results",
            body(results),
        )
        .await;
        assert_eq!(s, 200, "{b}");
        assert_eq!(b["results"][0]["revision"], 1);
        let fin = json!({"if_revision": 1, "name": "v3", "status": "COMPLETED"});
        let (s, b, _) = call(r, "PATCH", "/api/v1/experiments/runs/r", body(fin.clone())).await;
        assert_eq!(s, 409, "{b}");
        assert_eq!(
            (b["missing"].clone(), b["missing_count"].clone()),
            (json!(["b"]), json!(1))
        );
        let bad = json!({"results": [{"item_id": "zz", "attempt": 1, "status": "RUNNING"}]});
        let (s, b, _) = call(r, "POST", "/api/v1/experiments/runs/r/results", body(bad)).await;
        assert_eq!(s, 400, "{b}");
        let skip = json!({"results": [{"item_id": "b", "attempt": 1, "status": "SKIPPED", "skip_reason": "n/a"}]});
        assert_eq!(
            call(r, "POST", "/api/v1/experiments/runs/r/results", body(skip))
                .await
                .0,
            200
        );
        let (s, b, _) = call(r, "PATCH", "/api/v1/experiments/runs/r", body(fin)).await;
        assert_eq!((s, b), (200, json!({"run_id": "r", "revision": 2})));
        let (s, _, _) = call(
            r,
            "POST",
            "/api/v1/experiments/runs/nope/results",
            body(json!({"results": []})),
        )
        .await;
        assert_eq!(
            s, 400,
            "an empty batch is invalid before the run is looked up"
        );
    }
}
