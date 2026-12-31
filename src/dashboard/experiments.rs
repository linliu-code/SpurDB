// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

//! Experiment summary and comparison over the eval relations (ENG-54836 design §16).

use std::collections::{BTreeMap, HashMap, HashSet};

use axum::extract::{Path, RawQuery, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::{Json, Router};
use base64::Engine as _;
use serde_json::{json, Map, Value};

use super::api::cost_tile;
use super::errors::UiError;
use super::evals::{decode_cursor, encode_cursor, limit, select, version_of, RESULT_JSON};
use super::json::Row;
use super::params::sql_value;
use super::{tracked, AppState};

const MAX_CANDIDATES: usize = 5;
const SCORE_JSON: &[&str] = &["metadata"];
const KEY_COLS: [&str; 5] = [
    "name",
    "value_type",
    "source",
    "evaluator_name",
    "evaluator_version",
];

pub fn routes() -> Router<AppState> {
    Router::new()
        .route(
            "/api/v1/experiments/runs/{run_id}/summary",
            tracked("experiment_summary", get(summary)),
        )
        .route(
            "/api/v1/experiments/compare",
            tracked("experiment_compare", get(compare)),
        )
        .route(
            "/api/v1/experiments/compare/examples",
            tracked("experiment_compare_examples", get(examples)),
        )
}

/// Provided cost, per-model usage rows and the count of traces with any cost, per (run, side).
type CostParts = (Option<f64>, Vec<Row>, i64);

/// A score group: (name, value_type, source, evaluator_name, evaluator_version).
type Key = [Option<String>; 5];

fn key_of(row: &Row) -> Key {
    KEY_COLS.map(|c| row.get(c).and_then(Value::as_str).map(str::to_string))
}

fn group_id(k: &Key) -> String {
    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(json!(k).to_string())
}

fn parse_group(id: &str) -> Result<Key, UiError> {
    let unknown = || {
        UiError::BadRequest(format!(
            "unknown group {id}: use a group_id from a summary's groups"
        ))
    };
    let raw = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(id)
        .map_err(|_| unknown())?;
    let k: Key = serde_json::from_slice(&raw).map_err(|_| unknown())?;
    match (&k[0], k[1].as_deref(), &k[2]) {
        (Some(_), Some("NUMERIC" | "BOOLEAN" | "CATEGORICAL"), Some(_)) => Ok(k),
        _ => Err(unknown()),
    }
}

fn allowed(value_type: &str) -> &'static [&'static str] {
    match value_type {
        "NUMERIC" => &["exclude", "mean", "median", "min", "max"],
        "BOOLEAN" => &["exclude", "any", "all"],
        _ => &["exclude"],
    }
}

#[derive(Debug, Default)]
struct Rules {
    multi: Vec<(Key, String)>,
    direction: HashMap<Key, String>,
}

impl Rules {
    fn policy(&self, k: &Key) -> &str {
        self.multi
            .iter()
            .find(|(g, _)| g == k)
            .map_or("exclude", |(_, p)| p.as_str())
    }
}

/// The query string as (key, value) pairs; repeated keys stay repeated.
fn params(raw: Option<String>, known: &[&str]) -> Result<Vec<(String, String)>, UiError> {
    let pairs: Vec<(String, String)> =
        url::form_urlencoded::parse(raw.unwrap_or_default().as_bytes())
            .map(|(k, v)| (k.into_owned(), v.into_owned()))
            .collect();
    if let Some((k, _)) = pairs.iter().find(|(k, _)| !known.contains(&k.as_str())) {
        return Err(UiError::BadRequest(format!("unknown parameter {k}")));
    }
    Ok(pairs)
}

fn all<'a>(pairs: &'a [(String, String)], key: &str) -> Vec<&'a str> {
    pairs
        .iter()
        .filter(|(k, _)| k == key)
        .map(|(_, v)| v.as_str())
        .collect()
}

fn single<'a>(pairs: &'a [(String, String)], key: &str) -> Result<Option<&'a str>, UiError> {
    match all(pairs, key).as_slice() {
        [] => Ok(None),
        [v] => Ok(Some(v)),
        _ => Err(UiError::BadRequest(format!("{key} given more than once"))),
    }
}

fn split_group(v: &str, param: &str) -> Result<(Key, String), UiError> {
    let (id, value) = v
        .rsplit_once(':')
        .ok_or_else(|| UiError::BadRequest(format!("{param} takes <group_id>:<value>")))?;
    Ok((parse_group(id)?, value.to_string()))
}

fn rules(pairs: &[(String, String)]) -> Result<Rules, UiError> {
    let mut r = Rules::default();
    for v in all(pairs, "multi") {
        let (k, policy) = split_group(v, "multi")?;
        let vt = k[1].as_deref().unwrap_or_default();
        if !allowed(vt).contains(&policy.as_str()) {
            return Err(UiError::BadRequest(format!(
                "group {} ({vt}) allows {}, not {policy}",
                k[0].as_deref().unwrap_or_default(),
                allowed(vt).join(", ")
            )));
        }
        if r.multi.iter().any(|(g, _)| g == &k) {
            return Err(UiError::BadRequest("multi names a group twice".into()));
        }
        r.multi.push((k, policy));
    }
    for v in all(pairs, "direction") {
        let (k, d) = split_group(v, "direction")?;
        if !matches!(d.as_str(), "higher" | "lower") {
            return Err(UiError::BadRequest(format!(
                "direction is higher or lower, not {d}"
            )));
        }
        r.direction.insert(k, d);
    }
    Ok(r)
}

fn key_cond(alias: &str, k: &Key) -> Result<String, UiError> {
    let mut parts = Vec::new();
    for (col, v) in KEY_COLS.iter().zip(k) {
        parts.push(match v {
            Some(v) => format!("{alias}{col} = {}", sql_value(v)?),
            None => format!("{alias}{col} IS NULL"),
        });
    }
    Ok(parts.join(" AND "))
}

fn same_key(a: &str, b: &str) -> String {
    KEY_COLS
        .iter()
        .map(|c| format!("{a}.{c} IS NOT DISTINCT FROM {b}.{c}"))
        .collect::<Vec<_>>()
        .join(" AND ")
}

fn in_list(ids: &[String]) -> Result<String, UiError> {
    Ok(ids
        .iter()
        .map(|i| sql_value(i))
        .collect::<Result<Vec<_>, _>>()?
        .join(", "))
}

/// The selection every endpoint shares: each member's highest attempt (§15.5), the current
/// scores on it, and one policy-resolved value per (run, item, group).
fn ctes(runs: &[String], r: &Rules) -> Result<String, UiError> {
    let mut num = Vec::new();
    let mut boolean = Vec::new();
    for (k, p) in &r.multi {
        let cond = key_cond("", k)?;
        match p.as_str() {
            "mean" | "median" | "min" | "max" => num.push(format!("WHEN {cond} THEN n_{p}")),
            "any" | "all" => boolean.push(format!("WHEN {cond} THEN b_{p}")),
            _ => {}
        }
    }
    let (num, boolean) = (num.join(" "), boolean.join(" "));
    Ok(format!(
        "sel AS (SELECT * FROM (SELECT *, row_number() OVER (PARTITION BY run_id, item_id ORDER BY attempt DESC) AS top \
         FROM experiment_results WHERE run_id IN ({runs})) AS a WHERE top = 1), \
         sc AS (SELECT s.*, sel.run_id, sel.item_id, sel.trace_id AS app_trace FROM scores AS s JOIN sel \
         ON s.subject_type = 'EXPERIMENT_RESULT' AND s.subject_id = sel.result_id), \
         ex AS (SELECT run_id, item_id, name, value_type, source, evaluator_name, evaluator_version, count(*) AS k, \
         avg(numeric_value) AS n_mean, percentile_cont(0.5) WITHIN GROUP (ORDER BY numeric_value) AS n_median, \
         min(numeric_value) AS n_min, max(numeric_value) AS n_max, \
         max(CASE WHEN boolean_value THEN 1 ELSE 0 END) AS b_any, min(CASE WHEN boolean_value THEN 1 ELSE 0 END) AS b_all, \
         min(categorical_value) AS c_one \
         FROM sc GROUP BY run_id, item_id, name, value_type, source, evaluator_name, evaluator_version), \
         res AS (SELECT *, \
         CASE WHEN value_type <> 'NUMERIC' THEN NULL {num} WHEN k = 1 THEN n_mean END AS num, \
         CASE WHEN value_type <> 'BOOLEAN' THEN NULL {boolean} WHEN k = 1 THEN b_any END AS bool, \
         CASE WHEN value_type = 'CATEGORICAL' AND k = 1 THEN c_one END AS cat FROM ex), \
         evt AS (SELECT DISTINCT run_id, trace_id FROM sc WHERE trace_id IS NOT NULL AND trace_id IS DISTINCT FROM app_trace), \
         win AS (SELECT min(ts) - INTERVAL '1 day' AS lo, max(ts) + INTERVAL '1 day' AS hi FROM (\
         SELECT started_at AS ts FROM sel UNION ALL SELECT finished_at FROM sel UNION ALL SELECT created_at FROM sel \
         UNION ALL SELECT created_at FROM sc WHERE trace_id IS NOT NULL) AS w)",
        runs = in_list(runs)?,
    ))
}

const IN_WINDOW: &str = "start_time >= (SELECT lo FROM win) AND start_time <= (SELECT hi FROM win)";

/// Spans of the selected traces: a time-bounded scan, plus an unbounded one for ids with no span
/// in the window. A trace with spans on both sides of the window keeps only its inside spans.
fn trace_source(missing: &[String]) -> Result<String, UiError> {
    let mut tl = format!("tl AS (SELECT * FROM traces_latest WHERE {IN_WINDOW}");
    if !missing.is_empty() {
        tl.push_str(&format!(
            " UNION ALL SELECT * FROM traces_latest WHERE trace_id IN ({}) AND NOT ({IN_WINDOW})",
            in_list(missing)?
        ));
    }
    tl.push(')');
    Ok(tl)
}

/// Selected application and evaluator trace ids with no span in the window.
async fn missing_traces(s: &AppState, with: &str) -> Result<Vec<String>, UiError> {
    let sql = format!(
        "WITH {with}, ids AS (SELECT trace_id FROM sel WHERE trace_id IS NOT NULL UNION SELECT trace_id FROM evt) \
         SELECT trace_id FROM ids EXCEPT SELECT trace_id FROM traces_latest \
         WHERE {IN_WINDOW} AND trace_id IN (SELECT trace_id FROM ids)"
    );
    let rows = select(s, &sql, &[]).await?;
    Ok(rows
        .iter()
        .map(|r| str_of(r, "trace_id").to_string())
        .collect())
}

const METRICS: [(&str, &str); 5] = [
    (
        "task_duration",
        "experiment_results: finished_at - started_at, ms",
    ),
    (
        "application_latency",
        "traces_latest: the result's span, else its trace's extent, ms",
    ),
    (
        "evaluator_duration",
        "traces_latest: extent of each score trace that is not the result's trace, ms",
    ),
    (
        "application_cost",
        "traces_latest: the results' traces, provided cost plus model prices",
    ),
    (
        "evaluator_cost",
        "traces_latest: the score traces, provided cost plus model prices",
    ),
];

fn str_of<'a>(row: &'a Row, col: &str) -> &'a str {
    row.get(col).and_then(Value::as_str).unwrap_or_default()
}

fn i64_of(row: &Row, col: &str) -> i64 {
    row.get(col).and_then(Value::as_i64).unwrap_or(0)
}

fn take(row: &mut Row, col: &str) -> Value {
    row.remove(col).unwrap_or(Value::Null)
}

/// One run's summary, as `/runs/{id}/summary` and each entry of `/compare` return it.
async fn summaries(
    s: &AppState,
    runs: &[Row],
    r: &Rules,
) -> Result<BTreeMap<String, Map<String, Value>>, UiError> {
    let ids: Vec<String> = runs
        .iter()
        .map(|r| str_of(r, "run_id").to_string())
        .collect();
    let with = ctes(&ids, r)?;
    let list = in_list(&ids)?;
    let tl = trace_source(&missing_traces(s, &with).await?)?;
    let groups_sql = format!(
        "WITH {with} SELECT run_id, name, value_type, source, evaluator_name, evaluator_version, \
         count(num) + count(bool) + count(cat) AS scored, \
         count(CASE WHEN k > 1 AND num IS NULL AND bool IS NULL AND cat IS NULL THEN 1 END) AS conflicting, \
         avg(num) AS mean, percentile_cont(0.5) WITHIN GROUP (ORDER BY num) AS median, avg(bool) AS true_rate \
         FROM res GROUP BY run_id, name, value_type, source, evaluator_name, evaluator_version"
    );
    let labels_sql = format!(
        "WITH {with} SELECT run_id, name, value_type, source, evaluator_name, evaluator_version, cat AS label, \
         count(*) AS count FROM res WHERE cat IS NOT NULL \
         GROUP BY run_id, name, value_type, source, evaluator_name, evaluator_version, cat ORDER BY cat"
    );
    let metrics_sql = format!(
        "WITH {with}, {tl}, \
         dur AS (SELECT run_id, CAST(epoch_ms(finished_at) - epoch_ms(started_at) AS DOUBLE) AS ms FROM sel \
         WHERE started_at IS NOT NULL AND finished_at IS NOT NULL), \
         app AS (SELECT sel.run_id, CAST(CASE WHEN sel.span_id IS NOT NULL \
         THEN max(CASE WHEN t.span_id = sel.span_id THEN epoch_ms(t.end_time) - epoch_ms(t.start_time) END) \
         ELSE max(epoch_ms(t.end_time)) - min(epoch_ms(t.start_time)) END AS DOUBLE) AS ms \
         FROM sel JOIN tl AS t ON t.trace_id = sel.trace_id GROUP BY sel.run_id, sel.result_id, sel.span_id), \
         ev AS (SELECT evt.run_id, CAST(max(epoch_ms(t.end_time)) - min(epoch_ms(t.start_time)) AS DOUBLE) AS ms \
         FROM evt JOIN tl AS t ON t.trace_id = evt.trace_id GROUP BY evt.run_id, evt.trace_id) \
         SELECT 'task_duration' AS metric, run_id, count(ms) AS n, avg(ms) AS mean, \
         percentile_cont(0.5) WITHIN GROUP (ORDER BY ms) AS median FROM dur GROUP BY run_id \
         UNION ALL SELECT 'application_latency', run_id, count(ms), avg(ms), \
         percentile_cont(0.5) WITHIN GROUP (ORDER BY ms) FROM app GROUP BY run_id \
         UNION ALL SELECT 'evaluator_duration', run_id, count(ms), avg(ms), \
         percentile_cont(0.5) WITHIN GROUP (ORDER BY ms) FROM ev GROUP BY run_id"
    );
    let cost_sql = format!(
        "WITH {with}, {tl}, \
         tr AS (SELECT DISTINCT run_id, 'application_cost' AS side, trace_id FROM sel WHERE trace_id IS NOT NULL \
         UNION ALL SELECT run_id, 'evaluator_cost', trace_id FROM evt) \
         SELECT 'model' AS kind, tr.run_id, tr.side, t.provided_model_name AS model, \
         CAST(sum(t.cost_total) AS DOUBLE) AS provided, \
         CAST(sum(CASE WHEN t.cost_total IS NULL THEN t.usage_input END) AS DOUBLE) AS usage_input, \
         CAST(sum(CASE WHEN t.cost_total IS NULL THEN t.usage_output END) AS DOUBLE) AS usage_output, \
         CAST(NULL AS BIGINT) AS n \
         FROM tr JOIN tl AS t ON t.trace_id = tr.trace_id GROUP BY tr.run_id, tr.side, t.provided_model_name \
         UNION ALL SELECT 'n', tr.run_id, tr.side, NULL, NULL, NULL, NULL, \
         count(DISTINCT CASE WHEN t.cost_total IS NOT NULL OR t.usage_input IS NOT NULL \
         OR t.usage_output IS NOT NULL THEN t.trace_id END) \
         FROM tr JOIN tl AS t ON t.trace_id = tr.trace_id GROUP BY tr.run_id, tr.side"
    );
    let run_scores_sql = format!(
        "SELECT * FROM scores WHERE subject_type = 'EXPERIMENT_RUN' AND subject_id IN ({list}) ORDER BY score_id"
    );
    let (groups, labels, metrics, costs, run_scores) = tokio::try_join!(
        select(s, &groups_sql, &[]),
        select(s, &labels_sql, &[]),
        select(s, &metrics_sql, &[]),
        select(s, &cost_sql, &[]),
        select(s, &run_scores_sql, SCORE_JSON),
    )?;

    let mut out = BTreeMap::new();
    for run in runs {
        let mut m = Map::new();
        for c in ["run_id", "dataset_id", "dataset_version", "status"] {
            m.insert(c.into(), run.get(c).cloned().unwrap_or(Value::Null));
        }
        m.insert(
            "counts".into(),
            run.get("counts").cloned().unwrap_or(json!({})),
        );
        m.insert("groups".into(), json!([]));
        m.insert("run_scores".into(), json!([]));
        let mut ms = Map::new();
        for (name, source) in METRICS {
            let empty = if name.ends_with("_cost") {
                json!({ "source": source, "n": 0, "total": null, "estimated": false, "partial": false })
            } else {
                json!({ "source": source, "n": 0, "mean": null, "median": null })
            };
            ms.insert(name.into(), empty);
        }
        m.insert("metrics".into(), Value::Object(ms));
        out.insert(str_of(run, "run_id").to_string(), m);
    }
    let members: HashMap<String, i64> = runs
        .iter()
        .map(|r| {
            let n = r
                .get("counts")
                .and_then(|c| c.get("members"))
                .and_then(Value::as_i64);
            (str_of(r, "run_id").to_string(), n.unwrap_or(0))
        })
        .collect();

    let mut label_map: HashMap<(String, Key), Vec<(String, i64)>> = HashMap::new();
    for l in &labels {
        label_map
            .entry((str_of(l, "run_id").to_string(), key_of(l)))
            .or_default()
            .push((str_of(l, "label").to_string(), i64_of(l, "count")));
    }
    let mut by_run: HashMap<String, Vec<(Key, Value)>> = HashMap::new();
    for mut g in groups {
        let run_id = str_of(&g, "run_id").to_string();
        let k = key_of(&g);
        let (scored, conflicting) = (i64_of(&g, "scored"), i64_of(&g, "conflicting"));
        let vt = k[1].clone().unwrap_or_default();
        let mut o = json!({
            "group_id": group_id(&k),
            "name": k[0], "value_type": k[1], "source": k[2],
            "evaluator_name": k[3], "evaluator_version": k[4],
            "policy": r.policy(&k),
            "scored": scored,
            "missing": members.get(&run_id).copied().unwrap_or(0) - scored - conflicting,
            "conflicting": conflicting,
        });
        match vt.as_str() {
            "NUMERIC" => {
                o["mean"] = take(&mut g, "mean");
                o["median"] = take(&mut g, "median");
            }
            "BOOLEAN" => o["true_rate"] = take(&mut g, "true_rate"),
            _ => {
                let ls = label_map
                    .remove(&(run_id.clone(), k.clone()))
                    .unwrap_or_default();
                o["labels"] = ls
                    .into_iter()
                    .map(|(label, count)| {
                        let p = if scored > 0 {
                            count as f64 / scored as f64
                        } else {
                            0.0
                        };
                        json!({ "label": label, "count": count, "proportion": p })
                    })
                    .collect();
            }
        }
        by_run.entry(run_id).or_default().push((k, o));
    }
    for (run_id, mut gs) in by_run {
        gs.sort_by(|a, b| a.0.cmp(&b.0));
        if let Some(m) = out.get_mut(&run_id) {
            m.insert("groups".into(), gs.into_iter().map(|(_, o)| o).collect());
        }
    }
    for mut row in metrics {
        let (run_id, metric) = (
            str_of(&row, "run_id").to_string(),
            str_of(&row, "metric").to_string(),
        );
        if let Some(Value::Object(ms)) = out.get_mut(&run_id).and_then(|m| m.get_mut("metrics")) {
            if let Some(Value::Object(e)) = ms.get_mut(&metric) {
                for c in ["n", "mean", "median"] {
                    e.insert(c.into(), take(&mut row, c));
                }
            }
        }
    }
    let mut parts: HashMap<(String, String), CostParts> = HashMap::new();
    for row in costs {
        let key = (
            str_of(&row, "run_id").to_string(),
            str_of(&row, "side").to_string(),
        );
        let e = parts.entry(key).or_default();
        if str_of(&row, "kind") == "n" {
            e.2 = i64_of(&row, "n");
        } else {
            if let Some(p) = row.get("provided").and_then(Value::as_f64) {
                e.0 = Some(e.0.unwrap_or(0.0) + p);
            }
            e.1.push(row);
        }
    }
    for ((run_id, side), (provided, models, n)) in parts {
        let tile = cost_tile(provided, &models, &s.prices);
        if let Some(Value::Object(ms)) = out.get_mut(&run_id).and_then(|m| m.get_mut("metrics")) {
            if let Some(Value::Object(e)) = ms.get_mut(&side) {
                e.insert("n".into(), n.into());
                e.insert("total".into(), tile["cost_total"].clone());
                e.insert("estimated".into(), tile["cost_estimated"].clone());
                e.insert("partial".into(), tile["cost_partial"].clone());
            }
        }
    }
    for sc in run_scores {
        let run_id = str_of(&sc, "subject_id").to_string();
        if let Some(Value::Array(a)) = out.get_mut(&run_id).and_then(|m| m.get_mut("run_scores")) {
            a.push(Value::Object(sc));
        }
    }
    Ok(out)
}

/// Runs with their counts, in the order asked; a run that does not exist is a 404.
async fn load_runs(s: &AppState, ids: &[String]) -> Result<Vec<Row>, UiError> {
    let sql = format!(
        "SELECT r.run_id, r.dataset_id, r.dataset_version, r.status, c.members, c.succeeded, c.failed, \
         c.skipped, c.running, c.missing FROM experiment_runs AS r \
         JOIN experiment_run_counts AS c ON c.run_id = r.run_id WHERE r.run_id IN ({})",
        in_list(ids)?
    );
    let mut found: HashMap<String, Row> = HashMap::new();
    for mut row in select(s, &sql, &[]).await? {
        let mut counts = Map::new();
        for c in [
            "members",
            "succeeded",
            "failed",
            "skipped",
            "running",
            "missing",
        ] {
            counts.insert(c.into(), take(&mut row, c));
        }
        row.insert("counts".into(), Value::Object(counts));
        found.insert(str_of(&row, "run_id").to_string(), row);
    }
    ids.iter()
        .map(|id| found.get(id).cloned().ok_or(UiError::NotFound))
        .collect()
}

async fn summary(
    State(s): State<AppState>,
    Path(id): Path<String>,
    RawQuery(raw): RawQuery,
) -> Result<Json<Value>, UiError> {
    let pairs = params(raw, &["multi"])?;
    let r = rules(&pairs)?;
    let runs = load_runs(&s, std::slice::from_ref(&id)).await?;
    let mut out = summaries(&s, &runs, &r).await?;
    Ok(Json(Value::Object(out.remove(&id).unwrap_or_default())))
}

struct Comparison {
    baseline: String,
    candidates: Vec<String>,
    runs: Vec<Row>,
    rules: Rules,
}

/// The runs of a comparison, validated: `min` to 5 distinct candidates on the baseline's version.
async fn comparison(
    s: &AppState,
    pairs: &[(String, String)],
    min: usize,
) -> Result<Result<Comparison, Response>, UiError> {
    let baseline = single(pairs, "baseline")?
        .ok_or_else(|| UiError::BadRequest("baseline is required".into()))?
        .to_string();
    let candidates: Vec<String> = all(pairs, "candidate")
        .into_iter()
        .map(str::to_string)
        .collect();
    if candidates.len() < min || candidates.len() > MAX_CANDIDATES {
        return Err(UiError::BadRequest(format!(
            "give {min} to {MAX_CANDIDATES} candidates"
        )));
    }
    let mut seen = HashSet::from([baseline.as_str()]);
    if !candidates.iter().all(|c| seen.insert(c)) {
        return Err(UiError::BadRequest(
            "each run appears once in a comparison".into(),
        ));
    }
    let rules = rules(pairs)?;
    let mut ids = vec![baseline.clone()];
    ids.extend(candidates.iter().cloned());
    let runs = load_runs(s, &ids).await?;
    let version = |r: &Row| {
        (
            r.get("dataset_id").cloned(),
            r.get("dataset_version").cloned(),
        )
    };
    if runs.iter().any(|r| version(r) != version(&runs[0])) {
        let named: Vec<Value> = runs
            .iter()
            .map(|r| {
                json!({ "run_id": r["run_id"], "dataset_id": r["dataset_id"], "dataset_version": r["dataset_version"] })
            })
            .collect();
        let body = json!({
            "error": "runs compare only on the same dataset version",
            "runs": named,
        });
        return Ok(Err(
            (StatusCode::UNPROCESSABLE_ENTITY, Json(body)).into_response()
        ));
    }
    Ok(Ok(Comparison {
        baseline,
        candidates,
        runs,
        rules,
    }))
}

fn resolved(alias: &str) -> String {
    format!("({alias}.num IS NOT NULL OR {alias}.bool IS NOT NULL OR {alias}.cat IS NOT NULL)")
}

async fn compare(State(s): State<AppState>, RawQuery(raw): RawQuery) -> Result<Response, UiError> {
    let pairs = params(raw, &["baseline", "candidate", "multi", "direction"])?;
    let c = match comparison(&s, &pairs, 1).await? {
        Ok(c) => c,
        Err(resp) => return Ok(resp),
    };
    let ids: Vec<String> = c
        .runs
        .iter()
        .map(|r| str_of(r, "run_id").to_string())
        .collect();
    let with = ctes(&ids, &c.rules)?;
    let paired_sql = format!(
        "WITH {with} SELECT c.run_id AS candidate, b.name, b.value_type, b.source, b.evaluator_name, \
         b.evaluator_version, count(*) AS n_paired, avg(c.num - b.num) AS delta_mean, \
         percentile_cont(0.5) WITHIN GROUP (ORDER BY c.num - b.num) AS delta_median, \
         count(CASE WHEN c.num > b.num OR c.bool > b.bool THEN 1 END) AS up, \
         count(CASE WHEN c.num < b.num OR c.bool < b.bool THEN 1 END) AS down, \
         count(CASE WHEN c.num = b.num OR c.bool = b.bool OR c.cat = b.cat THEN 1 END) AS same, \
         count(CASE WHEN c.cat <> b.cat THEN 1 END) AS changed \
         FROM res AS b JOIN res AS c ON c.item_id = b.item_id AND {same} \
         WHERE b.run_id = {base} AND c.run_id IN ({cands}) AND {rb} AND {rc} \
         GROUP BY c.run_id, b.name, b.value_type, b.source, b.evaluator_name, b.evaluator_version",
        same = same_key("b", "c"),
        base = sql_value(&c.baseline)?,
        cands = in_list(&c.candidates)?,
        rb = resolved("b"),
        rc = resolved("c"),
    );
    let (mut sums, paired_rows) = tokio::try_join!(
        summaries(&s, &c.runs, &c.rules),
        select(&s, &paired_sql, &[]),
    )?;
    let mut paired_by: HashMap<(String, Key), Row> = paired_rows
        .into_iter()
        .map(|r| ((str_of(&r, "candidate").to_string(), key_of(&r)), r))
        .collect();
    let keys_of = |m: &Map<String, Value>| -> Vec<Key> {
        m.get("groups")
            .and_then(Value::as_array)
            .map(|gs| gs.iter().filter_map(Value::as_object).map(key_of).collect())
            .unwrap_or_default()
    };
    let base_keys = sums.get(&c.baseline).map(keys_of).unwrap_or_default();
    let mut paired = Vec::new();
    for cand in &c.candidates {
        let mut keys: Vec<Key> = base_keys.clone();
        keys.extend(sums.get(cand).map(keys_of).unwrap_or_default());
        keys.sort();
        keys.dedup();
        let groups: Vec<Value> = keys
            .iter()
            .map(|k| paired_group(k, paired_by.remove(&(cand.clone(), k.clone())), &c.rules))
            .collect();
        paired.push(json!({ "candidate": cand, "groups": groups }));
    }
    let runs: Vec<Value> = ids
        .iter()
        .enumerate()
        .map(|(i, id)| {
            let mut m = sums.remove(id).unwrap_or_default();
            m.insert(
                "role".into(),
                json!(if i == 0 { "baseline" } else { "candidate" }),
            );
            Value::Object(m)
        })
        .collect();
    let body = json!({
        "dataset_id": c.runs[0]["dataset_id"],
        "dataset_version": c.runs[0]["dataset_version"],
        "runs": runs,
        "paired": paired,
    });
    Ok(Json(body).into_response())
}

fn paired_group(k: &Key, row: Option<Row>, r: &Rules) -> Value {
    let row = row.unwrap_or_default();
    let n = i64_of(&row, "n_paired");
    let vt = k[1].as_deref().unwrap_or_default();
    let direction = r.direction.get(k).cloned();
    let mut o = json!({
        "group_id": group_id(k),
        "name": k[0], "value_type": k[1], "source": k[2],
        "evaluator_name": k[3], "evaluator_version": k[4],
        "policy": r.policy(k),
        "n_paired": n,
        "direction": direction,
        "delta_mean": null, "delta_median": null,
        "improved": null, "regressed": null, "unchanged": null,
    });
    let (up, down, same) = (
        i64_of(&row, "up"),
        i64_of(&row, "down"),
        i64_of(&row, "same"),
    );
    let labelled = |o: &mut Value, lower: bool| {
        let (imp, reg) = if lower { (down, up) } else { (up, down) };
        o["improved"] = imp.into();
        o["regressed"] = reg.into();
        o["unchanged"] = same.into();
    };
    match vt {
        "NUMERIC" => {
            o["delta_mean"] = row.get("delta_mean").cloned().unwrap_or(Value::Null);
            o["delta_median"] = row.get("delta_median").cloned().unwrap_or(Value::Null);
            if let Some(d) = &direction {
                labelled(&mut o, d == "lower");
            }
        }
        "BOOLEAN" => labelled(&mut o, direction.as_deref() == Some("lower")),
        _ => {
            o["changed"] = i64_of(&row, "changed").into();
            o["unchanged"] = same.into();
        }
    }
    o
}

/// The group a filter names, joined to the baseline (`rb`) and one candidate (`rc`).
fn group_join(k: &Key, base: &str, cand: &str) -> Result<String, UiError> {
    Ok(format!(
        "LEFT JOIN res AS rb ON rb.run_id = {base} AND rb.item_id = m.item_id AND {kb} \
         LEFT JOIN res AS rc ON rc.run_id = {cand} AND rc.item_id = m.item_id AND {kc}",
        kb = key_cond("rb.", k)?,
        kc = key_cond("rc.", k)?,
    ))
}

async fn examples(State(s): State<AppState>, RawQuery(raw): RawQuery) -> Result<Response, UiError> {
    let pairs = params(
        raw,
        &[
            "baseline",
            "candidate",
            "multi",
            "direction",
            "limit",
            "cursor",
            "status_change",
            "improved",
            "regressed",
            "missing",
            "changed_output",
            "baseline_status",
            "candidate_status",
            "baseline_min",
            "baseline_max",
            "candidate_min",
            "candidate_max",
        ],
    )?;
    let c = match comparison(&s, &pairs, 0).await? {
        Ok(c) => c,
        Err(resp) => return Ok(resp),
    };
    let n = limit(&single(&pairs, "limit")?.map(str::to_string))?;
    let after = decode_cursor(&single(&pairs, "cursor")?.map(str::to_string), false)?;
    let ids: Vec<String> = c
        .runs
        .iter()
        .map(|r| str_of(r, "run_id").to_string())
        .collect();
    let with = ctes(&ids, &c.rules)?;
    let base = sql_value(&c.baseline)?;
    let filtered = [
        "status_change",
        "improved",
        "regressed",
        "missing",
        "changed_output",
    ]
    .iter()
    .try_fold(false, |any, f| {
        Ok::<_, UiError>(any || single(&pairs, f)?.is_some())
    })?;
    if filtered && c.candidates.len() != 1 {
        return Err(UiError::BadRequest(
            "example filters compare one candidate with the baseline".into(),
        ));
    }
    let cand = match c.candidates.first() {
        Some(id) => sql_value(id)?,
        None => "NULL".to_string(),
    };
    let sides = [
        ("baseline", "b", base.clone()),
        ("candidate", "c", cand.clone()),
    ];
    let mut side_conds = Vec::new();
    let mut side_joins = Vec::new();
    for (side, alias, run) in &sides {
        let keys = [
            (format!("{side}_status"), None),
            (format!("{side}_min"), Some(">=")),
            (format!("{side}_max"), Some("<=")),
        ];
        for (param, op) in keys {
            let Some(v) = single(&pairs, &param)? else {
                continue;
            };
            if c.candidates.len() > 1 || (*side == "candidate" && c.candidates.is_empty()) {
                return Err(UiError::BadRequest(format!(
                    "{param} needs exactly one candidate, or none for baseline filters"
                )));
            }
            let Some(op) = op else {
                side_conds.push(match v {
                    "MISSING" => format!("{alias}.result_id IS NULL"),
                    "SUCCEEDED" | "FAILED" | "SKIPPED" | "RUNNING" => {
                        format!("{alias}.status = '{v}'")
                    }
                    _ => {
                        return Err(UiError::BadRequest(format!(
                            "{param} is SUCCEEDED, FAILED, SKIPPED, RUNNING or MISSING, not {v}"
                        )))
                    }
                });
                continue;
            };
            let (k, bound) = split_group(v, &param)?;
            if k[1].as_deref() != Some("NUMERIC") {
                return Err(UiError::BadRequest(format!(
                    "{param} needs a NUMERIC group"
                )));
            }
            let bound: f64 = bound
                .parse()
                .ok()
                .filter(|b: &f64| b.is_finite())
                .ok_or_else(|| {
                    UiError::BadRequest(format!("{param} bound {bound} is not a number"))
                })?;
            let r = format!("r{}", side_joins.len());
            side_joins.push(format!(
                "LEFT JOIN res AS {r} ON {r}.run_id = {run} AND {r}.item_id = m.item_id AND {}",
                key_cond(&format!("{r}."), &k)?
            ));
            side_conds.push(format!("{r}.num {op} {bound:?}"));
        }
    }
    let mut joins = vec![format!(
        "LEFT JOIN sel AS b ON b.run_id = {base} AND b.item_id = m.item_id \
         LEFT JOIN sel AS c ON c.run_id = {cand} AND c.item_id = m.item_id"
    )];
    let mut conds = Vec::new();
    joins.extend(side_joins);
    conds.extend(side_conds);
    if let Some(after) = after {
        conds.push(format!("m.item_id > {after}"));
    }
    match single(&pairs, "status_change")? {
        None => {}
        Some("failed_to_succeeded") => {
            conds.push("b.status = 'FAILED' AND c.status = 'SUCCEEDED'".into())
        }
        Some("succeeded_to_failed") => {
            conds.push("b.status = 'SUCCEEDED' AND c.status = 'FAILED'".into())
        }
        Some(v) => {
            return Err(UiError::BadRequest(format!(
                "status_change is failed_to_succeeded or succeeded_to_failed, not {v}"
            )))
        }
    }
    if single(&pairs, "changed_output")? == Some("true") {
        conds.push("b.actual_output IS DISTINCT FROM c.actual_output".into());
    }
    let mut group_filters: Vec<(&str, &str)> = Vec::new();
    for f in ["improved", "regressed", "missing"] {
        if let Some(v) = single(&pairs, f)? {
            group_filters.push((f, v));
        }
    }
    if group_filters.len() > 1 {
        return Err(UiError::BadRequest(
            "use one of improved, regressed and missing at a time".into(),
        ));
    }
    if let Some((f, id)) = group_filters.first() {
        let k = parse_group(id)?;
        joins.push(group_join(&k, &base, &cand)?);
        let vt = k[1].as_deref().unwrap_or_default();
        let lower = c.rules.direction.get(&k).map(String::as_str) == Some("lower");
        let cond = match (*f, vt) {
            ("missing", _) => format!("(NOT {} OR NOT {})", resolved("rb"), resolved("rc")),
            (_, "CATEGORICAL") => {
                return Err(UiError::BadRequest(format!(
                    "{f} needs a NUMERIC or BOOLEAN group"
                )))
            }
            (_, "NUMERIC") if !c.rules.direction.contains_key(&k) => {
                return Err(UiError::BadRequest(format!(
                    "{f} on a NUMERIC group needs direction=<group_id>:higher|lower"
                )))
            }
            _ => {
                let col = if vt == "NUMERIC" { "num" } else { "bool" };
                let up = (*f == "improved") != lower;
                format!("rc.{col} {} rb.{col}", if up { ">" } else { "<" })
            }
        };
        conds.push(cond);
    }
    let filter = if conds.is_empty() {
        String::new()
    } else {
        format!("WHERE {}", conds.join(" AND "))
    };
    let page_sql = format!(
        "WITH {with}, m AS (SELECT item_id, item_revision_id FROM dataset_version_items \
         WHERE dataset_id = {ds} AND version = {v}) \
         SELECT m.item_id, m.item_revision_id FROM m {joins} {filter} ORDER BY m.item_id LIMIT {lim}",
        ds = sql_value(str_of(&c.runs[0], "dataset_id"))?,
        v = version_of(&c.runs[0]["dataset_version"].to_string())?,
        joins = joins.join(" "),
        lim = n + 1,
    );
    let mut items = select(&s, &page_sql, &[]).await?;
    let next = if items.len() > n {
        items.truncate(n);
        items
            .last()
            .and_then(|r| r.get("item_id"))
            .map(encode_cursor)
    } else {
        None
    };
    if items.is_empty() {
        return Ok(Json(json!({ "rows": [], "next_cursor": next })).into_response());
    }
    let page_ids: Vec<String> = items
        .iter()
        .map(|r| str_of(r, "item_id").to_string())
        .collect();
    let (runs_in, items_in) = (in_list(&ids)?, in_list(&page_ids)?);
    let results_sql = format!(
        "SELECT * FROM (SELECT run_id, item_id, result_id, attempt, status, actual_output, error, skip_reason, \
         trace_id, span_id, started_at, finished_at, count(*) OVER (PARTITION BY run_id, item_id) AS attempts, \
         row_number() OVER (PARTITION BY run_id, item_id ORDER BY attempt DESC) AS top \
         FROM experiment_results WHERE run_id IN ({runs_in}) AND item_id IN ({items_in})) AS a WHERE top = 1"
    );
    let scores_sql =
        format!("WITH {with} SELECT * FROM sc WHERE item_id IN ({items_in}) ORDER BY score_id");
    let (results, scores) = tokio::try_join!(
        select(&s, &results_sql, RESULT_JSON),
        select(&s, &scores_sql, SCORE_JSON),
    )?;
    let mut by: HashMap<(String, String), Map<String, Value>> = HashMap::new();
    for mut r in results {
        r.remove("top");
        r.insert("scores".into(), json!([]));
        by.insert(
            (
                str_of(&r, "run_id").to_string(),
                str_of(&r, "item_id").to_string(),
            ),
            r,
        );
    }
    for mut sc in scores {
        let key = (
            str_of(&sc, "run_id").to_string(),
            str_of(&sc, "item_id").to_string(),
        );
        sc.remove("app_trace");
        if let Some(Value::Array(a)) = by.get_mut(&key).and_then(|r| r.get_mut("scores")) {
            a.push(Value::Object(sc));
        }
    }
    let rows: Vec<Value> = items
        .into_iter()
        .map(|mut item| {
            let item_id = str_of(&item, "item_id").to_string();
            let runs: Map<String, Value> = ids
                .iter()
                .map(|id| {
                    let r = by
                        .remove(&(id.clone(), item_id.clone()))
                        .map(Value::Object)
                        .unwrap_or_else(|| json!({ "status": "MISSING", "scores": [] }));
                    (id.clone(), r)
                })
                .collect();
            item.insert("runs".into(), Value::Object(runs));
            Value::Object(item)
        })
        .collect();
    Ok(Json(json!({ "rows": rows, "next_cursor": next })).into_response())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn traces_are_read_in_the_run_window_plus_only_the_missing_ids() {
        let window = "start_time >= (SELECT lo FROM win) AND start_time <= (SELECT hi FROM win)";
        let none = trace_source(&[]).unwrap();
        assert!(none.contains(window), "{none}");
        assert!(!none.contains("trace_id IN"), "{none}");
        let some = trace_source(&["t'1".into(), "t2".into()]).unwrap();
        assert!(some.starts_with(&none[..none.len() - 1]), "{some}");
        assert!(
            some.contains(&format!("UNION ALL SELECT * FROM traces_latest WHERE trace_id IN ('t''1', 't2') AND NOT ({window})")),
            "{some}"
        );
    }
}
