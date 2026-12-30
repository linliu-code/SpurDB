// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

//! List endpoints: `GET /api/{traces,observations,sessions,users}` -> `{rows, next_cursor}`, and the dashboard.

use std::collections::HashMap;

use axum::extract::rejection::{PathRejection, QueryRejection};
use axum::extract::{Path, Query, State};
use axum::http::header::CONTENT_TYPE;
use axum::response::{IntoResponse, Response};
use axum::Json;
use serde_json::{json, Map, Value};

use super::cost::{cost, Part};
use super::errors::UiError;
use super::json::{rows, Row};
use super::params::{now, rfc3339, Cursor, Level, RawQuery, TimeRange};
use super::sql::{self, Group, PAGE};
use super::AppState;

type ListResult = Result<Json<Value>, UiError>;

fn raw(q: Result<Query<RawQuery>, QueryRejection>) -> Result<RawQuery, UiError> {
    q.map(|Query(q)| q)
        .map_err(|_| UiError::BadRequest("invalid query string".into()))
}

fn str_of<'a>(row: &'a Row, col: &str) -> Result<&'a str, UiError> {
    row.get(col)
        .and_then(Value::as_str)
        .ok_or_else(|| UiError::Internal(format!("list row without {col}")))
}

fn paginate(
    range: &TimeRange,
    mut rows: Vec<Row>,
    ts: &str,
    key: &str,
    sub: Option<&str>,
) -> Result<(Vec<Row>, Option<String>), UiError> {
    if rows.len() <= PAGE {
        return Ok((rows, None));
    }
    rows.truncate(PAGE);
    let last = rows.last().expect("PAGE > 0");
    let t = chrono::DateTime::parse_from_rfc3339(str_of(last, ts)?)
        .map_err(|e| UiError::Internal(format!("cursor timestamp: {e}")))?;
    let c = Cursor {
        range: *range,
        ts: t.with_timezone(&chrono::Utc),
        key: str_of(last, key)?.to_string(),
        sub: sub
            .map(|s| str_of(last, s).map(str::to_string))
            .transpose()?,
    };
    Ok((rows, Some(c.encode())))
}

/// The resolved range is echoed so the client can reuse what a defaulted `to` became.
fn page(range: &TimeRange, rows: Vec<Row>, next: Option<String>) -> Json<Value> {
    Json(json!({
        "range": { "from": rfc3339(range.from), "to": rfc3339(range.to) },
        "rows": rows,
        "next_cursor": next,
    }))
}

fn f64_of(row: &Row, col: &str) -> Option<f64> {
    row.get(col).and_then(Value::as_f64)
}

async fn estimate(
    state: &AppState,
    range: &TimeRange,
    g: Group,
    key: &str,
    rows: &mut [Row],
) -> Result<(), UiError> {
    let keys = rows
        .iter()
        .map(|r| str_of(r, key).map(str::to_string))
        .collect::<Result<Vec<_>, _>>()?;
    let mut parts: HashMap<String, Vec<Part>> = HashMap::new();
    // A NUL cannot be quoted, so that row's cost is unknown rather than the page failing.
    let quotable: Vec<String> = keys.iter().filter(|k| !k.contains('\0')).cloned().collect();
    if !quotable.is_empty() {
        let usage = state
            .read
            .query(&sql::usage_by_model(range, g, &quotable)?)
            .await?;
        for u in super::json::rows(&usage) {
            parts
                .entry(str_of(&u, "gkey")?.to_string())
                .or_default()
                .push(part_of(&u));
        }
    }
    for (row, k) in rows.iter_mut().zip(&keys) {
        let got = parts.get(k).map_or(&[][..], Vec::as_slice);
        let provided = f64_of(row, "cost_total");
        let (c, est, partial) = key_cost(k, provided, got, &state.prices);
        row.insert("cost_total".into(), c.map_or(Value::Null, Value::from));
        row.insert("cost_estimated".into(), Value::Bool(est));
        row.insert("cost_partial".into(), Value::Bool(partial));
    }
    Ok(())
}

fn key_cost(
    key: &str,
    provided: Option<f64>,
    parts: &[Part],
    prices: &super::cost::Prices,
) -> (Option<f64>, bool, bool) {
    if key.contains('\0') {
        return (provided, false, true);
    }
    group_lower_bound(provided, parts, prices)
}

pub async fn list_traces(
    State(state): State<AppState>,
    q: Result<Query<RawQuery>, QueryRejection>,
) -> ListResult {
    let f = raw(q)?.traces(now())?;
    let batches = state.read.query(&sql::traces(&f)?).await?;
    let (mut rows, next) = paginate(&f.range, rows(&batches), "start_time", "trace_id", None)?;
    for r in &mut rows {
        let rank = r.remove("level_rank").and_then(|v| v.as_i64()).unwrap_or(0);
        r.insert("level".into(), Level::from_rank(rank).as_str().into());
    }
    estimate(&state, &f.range, Group::Trace, "trace_id", &mut rows).await?;
    Ok(page(&f.range, rows, next))
}

pub async fn list_observations(
    State(state): State<AppState>,
    q: Result<Query<RawQuery>, QueryRejection>,
) -> ListResult {
    let f = raw(q)?.observations(now())?;
    let batches = state.read.query(&sql::observations(&f)?).await?;
    let (mut rows, next) = paginate(
        &f.range,
        rows(&batches),
        "start_time",
        "trace_id",
        Some("span_id"),
    )?;
    for r in &mut rows {
        let (c, est) = cost(
            f64_of(r, "cost_total"),
            r.get("model").and_then(Value::as_str),
            f64_of(r, "usage_input"),
            f64_of(r, "usage_output"),
            &state.prices,
        );
        r.insert("cost_total".into(), c.map_or(Value::Null, Value::from));
        r.insert("cost_estimated".into(), Value::Bool(est));
    }
    Ok(page(&f.range, rows, next))
}

async fn list_groups(
    state: AppState,
    q: Result<Query<RawQuery>, QueryRejection>,
    g: Group,
) -> ListResult {
    let f = raw(q)?.groups(now())?;
    let (sql, key) = match g {
        Group::Session => (sql::sessions(&f)?, "session_id"),
        _ => (sql::users(&f)?, "user_id"),
    };
    let batches = state.read.query(&sql).await?;
    let (mut rows, next) = paginate(&f.range, rows(&batches), "last_seen", key, None)?;
    estimate(&state, &f.range, g, key, &mut rows).await?;
    Ok(page(&f.range, rows, next))
}

pub async fn list_sessions(
    State(state): State<AppState>,
    q: Result<Query<RawQuery>, QueryRejection>,
) -> ListResult {
    list_groups(state, q, Group::Session).await
}

pub async fn list_users(
    State(state): State<AppState>,
    q: Result<Query<RawQuery>, QueryRejection>,
) -> ListResult {
    list_groups(state, q, Group::User).await
}

fn one<T>(p: Result<Path<T>, PathRejection>) -> Result<T, UiError> {
    p.map(|Path(v)| v)
        .map_err(|_| UiError::BadRequest("invalid id".into()))
}

pub async fn get_trace(
    State(state): State<AppState>,
    id: Result<Path<String>, PathRejection>,
    q: Result<Query<RawQuery>, QueryRejection>,
) -> Result<Response, UiError> {
    let id = one(id)?;
    let range = raw(q)?.detail_range(now())?;
    let header = state.read.query(&sql::trace_header(&id, &range)?).await?;
    let mut header = rows(&header).into_iter().next().ok_or(UiError::NotFound)?;
    let (u, sp) = (
        sql::trace_usage(&id, &range)?,
        sql::trace_spans(&id, &range)?,
    );
    let (usage, spans) = tokio::try_join!(state.read.query(&u), state.read.query(&sp),)?;
    let parts: Vec<Part> = rows(&usage).iter().map(part_of).collect();
    let (c, est, partial) = group_lower_bound(f64_of(&header, "cost_total"), &parts, &state.prices);
    let mut spans = rows(&spans);
    let truncated = spans.len() > sql::MAX_TRACE_SPANS;
    spans.truncate(sql::MAX_TRACE_SPANS);
    let mut take = |k: &str| header.remove(k).unwrap_or(Value::Null);
    let trace = json!({
        "trace_id": take("trace_id"),
        "name": take("name"),
        "start": take("start_time"),
        "duration_ms": take("duration_ms"),
        "spans": take("spans"),
        "user_id": take("user_id"),
        "session_id": take("session_id"),
        "usage_total": take("usage_total"),
        "cost": c,
        "cost_estimated": est,
        "cost_partial": partial,
    });
    let tree = super::tree::to_json(&super::tree::build(spans, &state.prices));
    let body = format!(r#"{{"trace":{trace},"spans":{tree},"truncated":{truncated}}}"#);
    Ok(([(CONTENT_TYPE, "application/json")], body).into_response())
}

fn metadata(row: &mut Row) -> Value {
    match row.remove("metadata") {
        Some(Value::Object(map)) => Value::Object(map),
        _ => serde_json::json!({}),
    }
}

pub async fn get_span(
    State(state): State<AppState>,
    ids: Result<Path<(String, String)>, PathRejection>,
    q: Result<Query<RawQuery>, QueryRejection>,
) -> ListResult {
    let (trace_id, span_id) = one(ids)?;
    let range = raw(q)?.detail_range(now())?;
    let batches = state
        .read
        .query(&sql::span_payload(&trace_id, &span_id, &range)?)
        .await?;
    let mut row = rows(&batches).into_iter().next().ok_or(UiError::NotFound)?;
    let metadata = metadata(&mut row);
    let mut out = Map::new();
    for k in ["input", "output"] {
        out.insert(k.into(), row.remove(k).unwrap_or(Value::Null));
        let flag = format!("{k}_truncated");
        out.insert(flag.clone(), Value::Bool(row.contains_key(&flag)));
        row.remove(&flag);
    }
    out.insert("metadata".into(), metadata);
    // The raw OTLP data, as sent; `attributes` below stays the column summary.
    for (from, to) in [
        ("attributes", "span_attributes"),
        ("resource_attributes", "resource_attributes"),
        ("scope_attributes", "scope_attributes"),
    ] {
        let map = match row.remove(from) {
            Some(Value::Object(map)) => Value::Object(map),
            _ => json!({}),
        };
        out.insert(to.into(), map);
    }
    let events = match row.remove("events") {
        Some(Value::String(s)) => serde_json::from_str(&s).unwrap_or(Value::Array(Vec::new())),
        _ => Value::Array(Vec::new()),
    };
    out.insert("events".into(), events);
    row.retain(|_, v| !v.is_null());
    out.insert("attributes".into(), Value::Object(row));
    Ok(Json(Value::Object(out)))
}

fn item(r: Result<Value, UiError>) -> Value {
    match r {
        Ok(data) => json!({ "data": data }),
        Err(e) => json!({ "error": e.message() }),
    }
}

fn table(rows: Vec<Row>) -> Value {
    Value::Array(rows.into_iter().map(Value::Object).collect())
}

fn cell(row: Option<&Row>, col: &str) -> Value {
    row.and_then(|r| r.get(col)).cloned().unwrap_or(Value::Null)
}

/// A lower bound: provided plus priced estimates; `partial` when unpriced usage was dropped.
fn lower_bound(
    provided: Option<f64>,
    m: &Part,
    prices: &super::cost::Prices,
) -> (Option<f64>, bool, bool) {
    if m.input.is_none() && m.output.is_none() {
        return (provided, false, false);
    }
    match cost(None, m.model.as_deref(), m.input, m.output, prices) {
        (Some(c), _) => (Some(provided.unwrap_or(0.0) + c), true, false),
        _ => (provided, false, true),
    }
}

fn part_of(m: &Row) -> Part {
    Part {
        model: m.get("model").and_then(Value::as_str).map(str::to_string),
        input: f64_of(m, "usage_input"),
        output: f64_of(m, "usage_output"),
    }
}

fn group_lower_bound(
    provided: Option<f64>,
    parts: &[Part],
    prices: &super::cost::Prices,
) -> (Option<f64>, bool, bool) {
    let (mut total, mut est, mut partial) = (provided, false, false);
    for m in parts {
        let (c, e, p) = lower_bound(None, m, prices);
        if let Some(c) = c {
            total = Some(total.unwrap_or(0.0) + c);
        }
        est |= e;
        partial |= p;
    }
    (total, est, partial)
}

pub(super) fn cost_tile(
    provided: Option<f64>,
    models: &[Row],
    prices: &super::cost::Prices,
) -> Value {
    let parts: Vec<Part> = models.iter().map(part_of).collect();
    let (total, est, partial) = group_lower_bound(provided, &parts, prices);
    json!({ "cost_total": total, "cost_estimated": est, "cost_partial": partial })
}

fn cost_chart(models: &[Row], prices: &super::cost::Prices) -> Value {
    let mut out: Vec<(Option<f64>, bool, bool, String)> = models
        .iter()
        .filter_map(|m| {
            let provided = f64_of(m, "cost_provided");
            let has_usage =
                f64_of(m, "usage_input").is_some() || f64_of(m, "usage_output").is_some();
            if provided.is_none() && !has_usage {
                return None;
            }
            let (c, est, partial) = lower_bound(provided, &part_of(m), prices);
            let name = m
                .get("model")
                .and_then(Value::as_str)
                .filter(|n| !n.is_empty());
            Some((c, est, partial, name.unwrap_or("unknown").to_string()))
        })
        .collect();
    out.sort_by(|a, b| {
        b.0.unwrap_or(-1.0)
            .total_cmp(&a.0.unwrap_or(-1.0))
            .then_with(|| a.3.cmp(&b.3))
    });
    out.truncate(10);
    Value::Array(
        out.into_iter()
            .map(|(c, est, partial, model)| {
                json!({ "model": model, "cost_total": c, "cost_estimated": est, "cost_partial": partial })
            })
            .collect(),
    )
}

/// One failing query costs only its own items.
async fn dashboard_body(state: &AppState, range: &TimeRange) -> Result<Value, UiError> {
    let run = |sql: String| async move { state.read.query(&sql).await.map(|b| rows(&b)) };
    let (tiles, per_hour, names, models, errors, costs) = tokio::join!(
        run(sql::dash_tiles(range)),
        run(sql::dash_traces_per_hour(range)),
        run(sql::dash_top_names(range)),
        run(sql::dash_latency_by_model(range)),
        run(sql::dash_errors_per_hour(range)),
        run(sql::dash_cost_by_model(range)),
    );
    let scalar = |col: &'static str| {
        item(
            tiles
                .as_ref()
                .map(|t| cell(t.first(), col))
                .map_err(Clone::clone),
        )
    };
    let cost = item(match (&tiles, &costs) {
        (Ok(t), Ok(c)) => Ok(cost_tile(
            t.first().and_then(|r| f64_of(r, "cost_total")),
            c,
            &state.prices,
        )),
        (Err(e), _) | (_, Err(e)) => Err(e.clone()),
    });
    let list = |r: Result<Vec<Row>, UiError>| item(r.map(table));
    Ok(json!({
        "range": { "from": rfc3339(range.from), "to": rfc3339(range.to) },
        "tiles": {
            "traces": scalar("traces"),
            "observations": scalar("observations"),
            "p95_trace_duration_ms": scalar("p95_duration_ms"),
            "trace_error_pct": scalar("error_pct"),
            "cost": cost,
        },
        "charts": {
            "traces_per_hour": list(per_hour),
            "top_names": list(names),
            "latency_by_model": list(models),
            "errors_per_hour": list(errors),
            "cost_by_model": item(costs.map(|c| cost_chart(&c, &state.prices))),
        },
    }))
}

pub async fn dashboard(
    State(state): State<AppState>,
    q: Result<Query<RawQuery>, QueryRejection>,
) -> ListResult {
    let q = raw(q)?;
    let range = TimeRange::parse(q.from.as_deref(), q.to.as_deref(), now())?;
    Ok(Json(dashboard_body(&state, &range).await?))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::dashboard::{Prices, Reader};
    use arrow::record_batch::RecordBatch;
    use chrono::{DateTime, Utc};
    use std::sync::{Arc, Mutex};

    type Failer = Box<dyn Fn(&str) -> Option<UiError> + Send + Sync>;

    struct Fake {
        fail: Failer,
        seen: Mutex<Vec<String>>,
    }

    #[async_trait::async_trait]
    impl Reader for Fake {
        async fn query(&self, sql: &str) -> Result<Vec<RecordBatch>, UiError> {
            self.seen.lock().unwrap().push(sql.to_string());
            (self.fail)(sql).map_or(Ok(vec![]), Err)
        }
    }

    fn range() -> TimeRange {
        let t = |s| DateTime::parse_from_rfc3339(s).unwrap().with_timezone(&Utc);
        TimeRange {
            from: t("2026-09-28T12:00:00Z"),
            to: t("2026-09-29T12:00:00Z"),
        }
    }

    async fn run(
        fail: impl Fn(&str) -> Option<UiError> + Send + Sync + 'static,
    ) -> (Result<Value, UiError>, usize) {
        let fake = Arc::new(Fake {
            fail: Box::new(fail),
            seen: Mutex::default(),
        });
        let state = AppState::new(fake.clone(), Arc::new(Prices::default()));
        let r = dashboard_body(&state, &range()).await;
        let n = fake.seen.lock().unwrap().len();
        (r, n)
    }

    const TILES: [&str; 5] = [
        "traces",
        "observations",
        "p95_trace_duration_ms",
        "trace_error_pct",
        "cost",
    ];
    const CHARTS: [&str; 5] = [
        "traces_per_hour",
        "top_names",
        "latency_by_model",
        "errors_per_hour",
        "cost_by_model",
    ];

    #[tokio::test]
    async fn one_failing_query_takes_down_only_its_own_items() {
        let r = range();
        let cases: Vec<(String, Vec<&str>)> = vec![
            (sql::dash_tiles(&r), TILES.to_vec()),
            (sql::dash_traces_per_hour(&r), vec!["traces_per_hour"]),
            (sql::dash_top_names(&r), vec!["top_names"]),
            (sql::dash_latency_by_model(&r), vec!["latency_by_model"]),
            (sql::dash_errors_per_hour(&r), vec!["errors_per_hour"]),
            (sql::dash_cost_by_model(&r), vec!["cost", "cost_by_model"]),
        ];
        for (failing, broken) in cases {
            let f = failing.clone();
            let (body, ran) = run(move |sql| (sql == f).then_some(UiError::TimedOut)).await;
            let body = body.unwrap();
            assert_eq!(ran, 6, "every query runs even when one fails");
            for (group, names) in [("tiles", TILES), ("charts", CHARTS)] {
                for n in names {
                    let it = &body[group][n];
                    if broken.contains(&n) && (n != "cost" || group == "tiles") {
                        assert_eq!(it["error"], UiError::TimedOut.message(), "{n}: {body}");
                        assert!(it.get("data").is_none(), "{n}");
                    } else {
                        assert!(it.get("data").is_some(), "{n} should survive: {body}");
                        assert!(it.get("error").is_none(), "{n}");
                    }
                }
            }
        }
    }

    #[tokio::test]
    async fn an_internal_failure_names_neither_engine_nor_path() {
        let (body, _) = run(|_| {
            Some(UiError::Internal(
                "DuckDB error at /var/lib/iceberg/x.parquet".into(),
            ))
        })
        .await;
        let text = body.unwrap().to_string();
        assert!(text.contains("query failed"), "{text}");
        for leak in ["DuckDB", "duckdb", "/var/lib", "parquet"] {
            assert!(!text.contains(leak), "{leak}: {text}");
        }
    }

    fn model(name: &str, provided: Option<f64>, i: Option<f64>, o: Option<f64>) -> Row {
        let mut m = Row::new();
        m.insert("model".into(), name.into());
        for (k, v) in [
            ("cost_provided", provided),
            ("usage_input", i),
            ("usage_output", o),
        ] {
            m.insert(k.into(), v.map_or(Value::Null, Value::from));
        }
        m
    }

    #[test]
    fn cost_adds_the_estimate_to_the_provided_total() {
        let p = Prices::default();
        let (pi, po) = p.lookup("gpt-4o").unwrap();
        let rows = [
            model("gpt-4o", Some(0.5), Some(1000.0), Some(500.0)),
            model("mystery", None, Some(10.0), None),
            model("", Some(0.25), None, None),
        ];
        let t = cost_tile(Some(0.75), &rows, &p);
        let want = 0.75 + 1000.0 * pi + 500.0 * po;
        assert!(
            (t["cost_total"].as_f64().unwrap() - want).abs() < 1e-12,
            "{t}"
        );
        assert_eq!(t["cost_estimated"], true);
        assert_eq!(t["cost_partial"], true, "an unpriced model is flagged");
        let plain = cost_tile(Some(1.0), &[model("m", Some(1.0), None, None)], &p);
        assert_eq!(plain["cost_estimated"], false);
        assert_eq!(plain["cost_partial"], false);
        assert_eq!(cost_tile(None, &[], &p)["cost_total"], Value::Null);

        let chart = cost_chart(&rows, &p);
        let names: Vec<&str> = chart
            .as_array()
            .unwrap()
            .iter()
            .map(|r| r["model"].as_str().unwrap())
            .collect();
        assert_eq!(names, ["gpt-4o", "unknown", "mystery"], "{chart}");
        assert_eq!(chart[2]["cost_total"], Value::Null);
    }

    #[test]
    fn a_mixed_model_is_a_lower_bound_in_tile_and_chart_alike() {
        let p = Prices::default();
        let mixed = [model("mystery", Some(0.3), Some(10.0), None)];
        let t = cost_tile(Some(0.3), &mixed, &p);
        let c = &cost_chart(&mixed, &p)[0];
        assert_eq!(t["cost_total"], 0.3);
        assert_eq!(c["cost_total"], 0.3, "not null: provided cost survives");
        assert_eq!(
            (&t["cost_partial"], &c["cost_partial"]),
            (&true.into(), &true.into())
        );
        let only = cost_chart(&[model("mystery", None, Some(10.0), None)], &p);
        assert_eq!(
            (&only[0]["cost_total"], &only[0]["cost_partial"]),
            (&Value::Null, &true.into())
        );
        let priced = cost_chart(&[model("gpt-4o", Some(1.0), Some(10.0), None)], &p);
        assert_eq!(priced[0]["cost_partial"], false);
    }

    #[test]
    fn a_group_with_unpriced_usage_is_a_lower_bound_not_null() {
        let p = Prices::default();
        let part = |m: &str| part_of(&model(m, None, Some(1000.0), None));
        let (c, est, partial) = group_lower_bound(None, &[part("gpt-4o"), part("mystery")], &p);
        let (pi, _) = p.lookup("gpt-4o").unwrap();
        assert!((c.unwrap() - 1000.0 * pi).abs() < 1e-12);
        assert!(est && partial);
        assert_eq!(
            group_lower_bound(None, &[part("mystery")], &p),
            (None, false, true)
        );
        assert_eq!(group_lower_bound(None, &[], &p), (None, false, false));
        let (c, est, partial) = group_lower_bound(Some(0.3), &[part("mystery")], &p);
        assert_eq!((c, est, partial), (Some(0.3), false, true));
        assert_eq!(
            group_lower_bound(Some(1.0), &[], &p),
            (Some(1.0), false, false)
        );
    }

    #[test]
    fn a_nul_key_keeps_its_provided_cost_as_a_lower_bound() {
        let p = Prices::default();
        assert_eq!(
            key_cost("a\0b", Some(0.4), &[], &p),
            (Some(0.4), false, true)
        );
        assert_eq!(key_cost("a\0b", None, &[], &p), (None, false, true));
    }
}
