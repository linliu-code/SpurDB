// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

//! Dataset, score and experiment GETs (design §5.3): each one a SELECT over a SQL relation, so API and
//! SQL reads agree. Keyset pages on the relation's key stay stable while the set changes.

use axum::extract::rejection::QueryRejection;
use axum::extract::{Path, Query, Request, State};
use axum::middleware::Next;
use axum::response::IntoResponse;
use axum::routing::get;
use axum::{Json, Router};
use base64::Engine as _;
use serde::Deserialize;
use serde_json::{json, Value};

use super::errors::UiError;
use super::json::{rows_capped, Row};
use super::params::{parse_ts, sql_string, sql_ts, sql_value};
use super::sql::PAGE;
use super::{tracked, AppState};

const MAX_CURSOR_BYTES: usize = 1024;

pub fn routes(available: bool) -> Router<AppState> {
    let routes = Router::new()
        .route("/api/v1/datasets", tracked("datasets", get(list_datasets)))
        .route(
            "/api/v1/datasets/{dataset_id}",
            tracked("dataset", get(get_dataset)),
        )
        .route(
            "/api/v1/datasets/{dataset_id}/items",
            tracked("dataset_items", get(list_items)),
        )
        .route(
            "/api/v1/datasets/{dataset_id}/items/{item_id}",
            tracked("dataset_item", get(get_item)),
        )
        .route(
            "/api/v1/datasets/{dataset_id}/versions",
            tracked("dataset_versions", get(list_versions)),
        )
        .route(
            "/api/v1/datasets/{dataset_id}/versions/{version}/items",
            tracked("dataset_version_items", get(list_version_items)),
        )
        .route("/api/v1/scores", tracked("scores", get(list_scores)))
        .route(
            "/api/v1/scores/{score_id}",
            tracked("score", get(get_score)),
        )
        .route(
            "/api/v1/experiments/runs",
            tracked("experiment_runs", get(list_runs)),
        )
        .route(
            "/api/v1/experiments/runs/{run_id}",
            tracked("experiment_run", get(get_run)),
        )
        .route(
            "/api/v1/experiments/runs/{run_id}/results",
            tracked("experiment_results", get(list_results)),
        )
        .route(
            "/api/v1/experiments/runs/{run_id}/results/{result_id}",
            tracked("experiment_result", get(get_result)),
        )
        .merge(super::experiments::routes());
    if available {
        return routes;
    }
    routes.route_layer(axum::middleware::from_fn(|_: Request, _: Next| async {
        UiError::Unsupported(
            "eval tables need an Iceberg table; set SPURDB_TABLE_FORMAT=iceberg".into(),
        )
        .into_response()
    }))
}

const DATASET_JSON: &[&str] = &["metadata", "input_schema", "expected_output_schema"];
const ITEM_JSON: &[&str] = &["input", "expected_output", "metadata"];
const VERSION_JSON: &[&str] = &["source"];
const SCORE_JSON: &[&str] = &["metadata"];
pub(super) const RUN_JSON: &[&str] = &["configuration", "metadata", "error"];
pub(super) const RESULT_JSON: &[&str] = &[
    "actual_output",
    "error",
    "metadata",
    "input",
    "expected_output",
];

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PageQuery {
    limit: Option<String>,
    cursor: Option<String>,
    status: Option<String>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RunQuery {
    limit: Option<String>,
    cursor: Option<String>,
    dataset_id: Option<String>,
    dataset_version: Option<String>,
    status: Option<String>,
    created_from: Option<String>,
    created_to: Option<String>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ResultQuery {
    limit: Option<String>,
    cursor: Option<String>,
    status: Option<String>,
    item_id: Option<String>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ScoreQuery {
    limit: Option<String>,
    cursor: Option<String>,
    subject_type: Option<String>,
    subject_id: Option<String>,
    trace_id: Option<String>,
    name: Option<String>,
    value_type: Option<String>,
    source: Option<String>,
    evaluator_name: Option<String>,
    evaluator_version: Option<String>,
    created_from: Option<String>,
    created_to: Option<String>,
}

pub(super) fn query<T>(q: Result<Query<T>, QueryRejection>) -> Result<T, UiError> {
    q.map(|Query(q)| q)
        .map_err(|e| UiError::BadRequest(format!("invalid query string: {}", e.body_text())))
}

pub(super) fn nonempty(v: &Option<String>) -> Option<&str> {
    v.as_deref().filter(|s| !s.is_empty())
}

pub(super) fn limit(v: &Option<String>) -> Result<usize, UiError> {
    match nonempty(v) {
        None => Ok(PAGE),
        Some(s) => s
            .parse::<usize>()
            .ok()
            .filter(|n| (1..=PAGE).contains(n))
            .ok_or_else(|| UiError::BadRequest(format!("limit must be 1 to {PAGE}"))),
    }
}

/// The last key of a page, string or integer, as base64url JSON.
pub(super) fn encode_cursor(key: &Value) -> String {
    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(json!({ "k": key }).to_string())
}

/// Integer page keys; every other key is text. A cursor of the other type is rejected.
fn integer_key(key: &str) -> bool {
    key == "version"
}

pub(super) fn decode_cursor(v: &Option<String>, integer: bool) -> Result<Option<String>, UiError> {
    let Some(s) = nonempty(v) else {
        return Ok(None);
    };
    let invalid = || UiError::BadRequest("invalid cursor".into());
    if s.len() > MAX_CURSOR_BYTES.div_ceil(3) * 4 {
        return Err(invalid());
    }
    let raw = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(s)
        .map_err(|_| invalid())?;
    let wire: Value = serde_json::from_slice(&raw).map_err(|_| invalid())?;
    match wire.get("k") {
        Some(Value::String(k)) if !integer => sql_value(k).map(Some).map_err(|_| invalid()),
        Some(Value::Number(n)) if integer && n.is_i64() => Ok(Some(n.to_string())),
        _ => Err(invalid()),
    }
}

/// `SELECT * FROM relation WHERE ... ORDER BY key LIMIT n + 1`: the extra row says whether
/// another page follows.
fn page_sql(
    relation: &str,
    mut conds: Vec<String>,
    key: &str,
    after: Option<String>,
    n: usize,
) -> String {
    if let Some(after) = after {
        conds.push(format!("{key} > {after}"));
    }
    let filter = if conds.is_empty() {
        String::new()
    } else {
        format!(" WHERE {}", conds.join(" AND "))
    };
    format!(
        "SELECT * FROM {relation}{filter} ORDER BY {key} LIMIT {}",
        n + 1
    )
}

/// Stored JSON text back to JSON. SQL NULL drops the key, so an omitted value and an
/// explicit `null` stay distinct (design §3).
fn decode_json(mut row: Row, cols: &[&str]) -> Result<Row, UiError> {
    for col in cols {
        match row.remove(*col) {
            None | Some(Value::Null) => {}
            Some(Value::String(s)) => {
                let v = serde_json::from_str(&s)
                    .map_err(|e| UiError::Internal(format!("stored {col} is not JSON: {e}")))?;
                row.insert((*col).to_string(), v);
            }
            Some(other) => {
                return Err(UiError::Internal(format!("stored {col} is {other}")));
            }
        }
    }
    Ok(row)
}

pub(super) async fn select(
    state: &AppState,
    sql: &str,
    json_cols: &[&str],
) -> Result<Vec<Row>, UiError> {
    let batches = state.read.query(sql).await?;
    rows_capped(&batches, usize::MAX)
        .into_iter()
        .map(|r| decode_json(r, json_cols))
        .collect()
}

async fn page(
    state: &AppState,
    relation: &str,
    conds: Vec<String>,
    key: &str,
    cursor: &Option<String>,
    n: usize,
    json_cols: &[&str],
) -> Result<(Vec<Row>, Option<String>), UiError> {
    let sql = page_sql(
        relation,
        conds,
        key,
        decode_cursor(cursor, integer_key(key))?,
        n,
    );
    let mut rows = select(state, &sql, json_cols).await?;
    if rows.len() <= n {
        return Ok((rows, None));
    }
    rows.truncate(n);
    let next = rows
        .last()
        .and_then(|r| r.get(key))
        .map(encode_cursor)
        .ok_or_else(|| UiError::Internal(format!("page row without {key}")))?;
    Ok((rows, Some(next)))
}

fn body(rows: Vec<Row>, next: Option<String>) -> Json<Value> {
    Json(json!({ "rows": rows, "next_cursor": next }))
}

async fn one(state: &AppState, sql: String, json_cols: &[&str]) -> Result<Json<Value>, UiError> {
    let mut rows = select(state, &sql, json_cols).await?;
    match rows.len() {
        0 => Err(UiError::NotFound),
        1 => Ok(Json(Value::Object(rows.remove(0)))),
        n => Err(UiError::Internal(format!("{n} rows for one key"))),
    }
}

pub(super) async fn exists(state: &AppState, sql: String) -> Result<(), UiError> {
    if state
        .read
        .query(&sql)
        .await?
        .iter()
        .all(|b| b.num_rows() == 0)
    {
        return Err(UiError::NotFound);
    }
    Ok(())
}

pub(super) fn eq(col: &str, v: &str) -> Result<String, UiError> {
    Ok(format!("{col} = {}", sql_value(v)?))
}

fn filter(conds: &mut Vec<String>, col: &str, v: &Option<String>) -> Result<(), UiError> {
    if let Some(v) = nonempty(v) {
        conds.push(format!("{col} = {}", sql_string(v)?));
    }
    Ok(())
}

pub(super) fn version_of(v: &str) -> Result<i64, UiError> {
    v.parse()
        .map_err(|_| UiError::BadRequest("version must be an integer".into()))
}

type Res = Result<Json<Value>, UiError>;

async fn list_datasets(
    State(s): State<AppState>,
    q: Result<Query<PageQuery>, QueryRejection>,
) -> Res {
    let q = query(q)?;
    let mut conds = vec![];
    filter(&mut conds, "status", &q.status)?;
    let (rows, next) = page(
        &s,
        "datasets",
        conds,
        "dataset_id",
        &q.cursor,
        limit(&q.limit)?,
        DATASET_JSON,
    )
    .await?;
    Ok(body(rows, next))
}

async fn get_dataset(State(s): State<AppState>, Path(id): Path<String>) -> Res {
    one(
        &s,
        format!("SELECT * FROM datasets WHERE {}", eq("dataset_id", &id)?),
        DATASET_JSON,
    )
    .await
}

async fn list_items(
    State(s): State<AppState>,
    Path(id): Path<String>,
    q: Result<Query<PageQuery>, QueryRejection>,
) -> Res {
    let q = query(q)?;
    let mut conds = vec![eq("dataset_id", &id)?];
    filter(&mut conds, "status", &q.status)?;
    let (rows, next) = page(
        &s,
        "dataset_items",
        conds,
        "item_id",
        &q.cursor,
        limit(&q.limit)?,
        ITEM_JSON,
    )
    .await?;
    if rows.is_empty() {
        exists(
            &s,
            format!(
                "SELECT dataset_id FROM datasets WHERE {}",
                eq("dataset_id", &id)?
            ),
        )
        .await?;
    }
    Ok(body(rows, next))
}

async fn get_item(State(s): State<AppState>, Path((id, item)): Path<(String, String)>) -> Res {
    let sql = format!(
        "SELECT * FROM dataset_items WHERE {} AND {}",
        eq("dataset_id", &id)?,
        eq("item_id", &item)?
    );
    one(&s, sql, ITEM_JSON).await
}

async fn list_versions(
    State(s): State<AppState>,
    Path(id): Path<String>,
    q: Result<Query<PageQuery>, QueryRejection>,
) -> Res {
    let q = query(q)?;
    if q.status.is_some() {
        return Err(UiError::BadRequest("versions have no status".into()));
    }
    let conds = vec![eq("dataset_id", &id)?];
    let (rows, next) = page(
        &s,
        "dataset_versions",
        conds,
        "version",
        &q.cursor,
        limit(&q.limit)?,
        VERSION_JSON,
    )
    .await?;
    if rows.is_empty() {
        exists(
            &s,
            format!(
                "SELECT dataset_id FROM datasets WHERE {}",
                eq("dataset_id", &id)?
            ),
        )
        .await?;
    }
    Ok(body(rows, next))
}

async fn list_version_items(
    State(s): State<AppState>,
    Path((id, version)): Path<(String, String)>,
    q: Result<Query<PageQuery>, QueryRejection>,
) -> Res {
    let q = query(q)?;
    if q.status.is_some() {
        return Err(UiError::BadRequest("version items have no status".into()));
    }
    let version = version_of(&version)?;
    let conds = vec![eq("dataset_id", &id)?, format!("version = {version}")];
    let (rows, next) = page(
        &s,
        "dataset_version_items",
        conds.clone(),
        "item_id",
        &q.cursor,
        limit(&q.limit)?,
        ITEM_JSON,
    )
    .await?;
    if rows.is_empty() {
        exists(
            &s,
            format!(
                "SELECT version FROM dataset_versions WHERE {}",
                conds.join(" AND ")
            ),
        )
        .await?;
    }
    Ok(body(rows, next))
}

async fn list_scores(
    State(s): State<AppState>,
    q: Result<Query<ScoreQuery>, QueryRejection>,
) -> Res {
    let q = query(q)?;
    let mut conds = vec![];
    for (col, v) in [
        ("subject_type", &q.subject_type),
        ("subject_id", &q.subject_id),
        ("trace_id", &q.trace_id),
        ("name", &q.name),
        ("value_type", &q.value_type),
        ("source", &q.source),
        ("evaluator_name", &q.evaluator_name),
        ("evaluator_version", &q.evaluator_version),
    ] {
        filter(&mut conds, col, v)?;
    }
    created_range(&mut conds, &q.created_from, &q.created_to)?;
    let (rows, next) = page(
        &s,
        "scores",
        conds,
        "score_id",
        &q.cursor,
        limit(&q.limit)?,
        SCORE_JSON,
    )
    .await?;
    Ok(body(rows, next))
}

async fn get_score(State(s): State<AppState>, Path(id): Path<String>) -> Res {
    one(
        &s,
        format!("SELECT * FROM scores WHERE {}", eq("score_id", &id)?),
        SCORE_JSON,
    )
    .await
}

async fn list_runs(State(s): State<AppState>, q: Result<Query<RunQuery>, QueryRejection>) -> Res {
    let q = query(q)?;
    let mut conds = vec![];
    filter(&mut conds, "dataset_id", &q.dataset_id)?;
    filter(&mut conds, "status", &q.status)?;
    if let Some(v) = nonempty(&q.dataset_version) {
        conds.push(format!("dataset_version = {}", version_of(v)?));
    }
    created_range(&mut conds, &q.created_from, &q.created_to)?;
    let (mut rows, next) = page(
        &s,
        "experiment_runs",
        conds,
        "run_id",
        &q.cursor,
        limit(&q.limit)?,
        RUN_JSON,
    )
    .await?;
    if !rows.is_empty() {
        let ids: Vec<String> = rows
            .iter()
            .filter_map(|r| r.get("run_id").and_then(Value::as_str))
            .map(sql_value)
            .collect::<Result<_, _>>()?;
        let sql = format!(
            "SELECT * FROM experiment_run_counts WHERE run_id IN ({})",
            ids.join(", ")
        );
        let mut counts: std::collections::HashMap<String, Row> = select(&s, &sql, &[])
            .await?
            .into_iter()
            .filter_map(|mut c| match c.remove("run_id") {
                Some(Value::String(id)) => Some((id, c)),
                _ => None,
            })
            .collect();
        for r in &mut rows {
            let id = r.get("run_id").and_then(Value::as_str).unwrap_or_default();
            if let Some(c) = counts.remove(id) {
                r.insert("counts".into(), Value::Object(c));
            }
        }
    }
    Ok(body(rows, next))
}

fn created_range(
    conds: &mut Vec<String>,
    from: &Option<String>,
    to: &Option<String>,
) -> Result<(), UiError> {
    if let Some(v) = nonempty(from) {
        conds.push(format!(
            "created_at >= {}",
            sql_ts(parse_ts("created_from", v)?)
        ));
    }
    if let Some(v) = nonempty(to) {
        conds.push(format!(
            "created_at < {}",
            sql_ts(parse_ts("created_to", v)?)
        ));
    }
    Ok(())
}

async fn get_run(State(s): State<AppState>, Path(id): Path<String>) -> Res {
    let key = eq("run_id", &id)?;
    let Json(mut run) = one(
        &s,
        format!("SELECT * FROM experiment_runs WHERE {key}"),
        RUN_JSON,
    )
    .await?;
    let Json(mut counts) = one(
        &s,
        format!("SELECT * FROM experiment_run_counts WHERE {key}"),
        &[],
    )
    .await?;
    if let (Value::Object(run), Value::Object(counts)) = (&mut run, &mut counts) {
        counts.remove("run_id");
        run.insert("counts".into(), Value::Object(std::mem::take(counts)));
    }
    Ok(Json(run))
}

async fn list_results(
    State(s): State<AppState>,
    Path(id): Path<String>,
    q: Result<Query<ResultQuery>, QueryRejection>,
) -> Res {
    let q = query(q)?;
    let mut conds = vec![eq("run_id", &id)?];
    filter(&mut conds, "status", &q.status)?;
    filter(&mut conds, "item_id", &q.item_id)?;
    let (rows, next) = page(
        &s,
        "experiment_results",
        conds,
        "result_id",
        &q.cursor,
        limit(&q.limit)?,
        RESULT_JSON,
    )
    .await?;
    if rows.is_empty() {
        exists(
            &s,
            format!(
                "SELECT run_id FROM experiment_runs WHERE {}",
                eq("run_id", &id)?
            ),
        )
        .await?;
    }
    Ok(body(rows, next))
}

async fn get_result(State(s): State<AppState>, Path((id, result)): Path<(String, String)>) -> Res {
    let sql = format!(
        "SELECT * FROM experiment_results WHERE {} AND {}",
        eq("run_id", &id)?,
        eq("result_id", &result)?
    );
    one(&s, sql, RESULT_JSON).await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cursors_round_trip_strings_and_integers_and_reject_garbage() {
        let s = Some(encode_cursor(&json!("it's")));
        assert_eq!(
            decode_cursor(&s, false).unwrap().as_deref(),
            Some("'it''s'")
        );
        let n = Some(encode_cursor(&json!(7)));
        assert_eq!(decode_cursor(&n, true).unwrap().as_deref(), Some("7"));
        let invalid = Err(UiError::BadRequest("invalid cursor".into()));
        assert_eq!(
            decode_cursor(&s, true),
            invalid,
            "a text cursor on an integer key"
        );
        assert_eq!(
            decode_cursor(&n, false),
            invalid,
            "an integer cursor on a text key"
        );
        for bad in [
            "!!".to_string(),
            encode_cursor(&json!(1.5)),
            encode_cursor(&json!(null)),
            encode_cursor(&json!("a\0b")),
            "A".repeat(2000),
        ] {
            for integer in [false, true] {
                assert_eq!(decode_cursor(&Some(bad.clone()), integer), invalid);
            }
        }
        assert_eq!(decode_cursor(&Some(String::new()), false), Ok(None));
    }

    #[test]
    fn limit_is_bounded_by_the_page() {
        assert_eq!(limit(&None), Ok(PAGE));
        assert_eq!(limit(&Some("1".into())), Ok(1));
        for bad in ["0", "51", "-1", "x"] {
            assert!(limit(&Some(bad.into())).is_err(), "{bad}");
        }
    }

    #[test]
    fn page_sql_puts_the_cursor_after_the_filters() {
        assert_eq!(
            page_sql(
                "scores",
                vec!["name = 'a'".into()],
                "score_id",
                Some("'s9'".into()),
                2
            ),
            "SELECT * FROM scores WHERE name = 'a' AND score_id > 's9' ORDER BY score_id LIMIT 3"
        );
        assert_eq!(
            page_sql("datasets", vec![], "dataset_id", None, 50),
            "SELECT * FROM datasets ORDER BY dataset_id LIMIT 51"
        );
    }

    #[test]
    fn json_text_decodes_and_sql_null_drops_the_key() {
        let row: Row = serde_json::from_value(json!({
            "input": "{\"q\":[1,null]}", "expected_output": null, "metadata": "null", "item_id": "a"
        }))
        .unwrap();
        let got = decode_json(row, ITEM_JSON).unwrap();
        assert_eq!(
            Value::Object(got),
            json!({ "input": {"q": [1, null]}, "metadata": null, "item_id": "a" })
        );
    }
}
