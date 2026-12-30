// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

//! Experiment runs and their per-example results, both rows of the one `experiments` table, so a
//! result write and a run's finalize CAS the same snapshot. Rules: ENG-55110 design (ENG-54836
//! design page §15), summarised in docs/storage-and-data-models.md#eval-tables.

use crate::common::evals::{self, Column};
use crate::writer::evals::datasets::id;
use crate::writer::evals::rows::{self, Cas, Cell, Outcome, Row};
use crate::writer::evals::scores::{
    invalid, one_of, opt_str, req_str, uuid7, EvalError, EvalStore,
};
use serde_json::{json, Map, Value};
use std::collections::{BTreeMap, HashMap, HashSet};

pub(crate) const MAX_RESULTS: usize = 1000;
/// Finalize lists at most this many ids of each kind; the counts are always exact.
const MAX_LISTED: usize = 1000;

const RUN_STATUSES: &[&str] = &["PENDING", "RUNNING", "COMPLETED", "FAILED", "CANCELLED"];
const RESULT_STATUSES: &[&str] = &["RUNNING", "SUCCEEDED", "FAILED", "SKIPPED"];

fn terminal_run(status: &str) -> bool {
    matches!(status, "COMPLETED" | "FAILED" | "CANCELLED")
}

fn final_result(status: &str) -> bool {
    status != "RUNNING"
}

fn columns() -> &'static [Column] {
    evals::experiments_columns()
}

fn at(name: &str) -> usize {
    columns()
        .iter()
        .position(|c| c.0 == name)
        .expect("an experiments column")
}

fn object(value: &Value) -> Result<&Map<String, Value>, EvalError> {
    value
        .as_object()
        .ok_or_else(|| invalid("the body must be an object"))
}

fn check_keys(obj: &Map<String, Value>, allowed: &[&str]) -> Result<(), EvalError> {
    match obj.keys().find(|k| !allowed.contains(&k.as_str())) {
        Some(k) => Err(invalid(format!("unknown field `{k}`"))),
        None => Ok(()),
    }
}

fn opt_json(obj: &Map<String, Value>, key: &str) -> Option<String> {
    match obj.get(key) {
        None | Some(Value::Null) => None,
        Some(v) => Some(evals::canonical_json(v)),
    }
}

fn opt_id(obj: &Map<String, Value>, key: &str) -> Result<Option<String>, EvalError> {
    opt_str(obj, key)?.map(|v| id(key, &v)).transpose()
}

fn opt_time(obj: &Map<String, Value>, key: &str) -> Result<Option<i64>, EvalError> {
    opt_str(obj, key)?
        .map(|t| {
            chrono::DateTime::parse_from_rfc3339(&t)
                .map(|d| d.timestamp_micros())
                .map_err(|e| invalid(format!("`{key}` must be RFC 3339: {e}")))
        })
        .transpose()
}

fn positive(obj: &Map<String, Value>, key: &str) -> Result<i64, EvalError> {
    match obj.get(key).and_then(Value::as_i64) {
        Some(n) if (1..i64::MAX).contains(&n) => Ok(n),
        _ => Err(invalid(format!("`{key}` is required: an integer >= 1"))),
    }
}

fn opt_positive(obj: &Map<String, Value>, key: &str) -> Result<Option<i64>, EvalError> {
    match obj.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(_) => positive(obj, key).map(Some),
    }
}

fn conflict(message: String, current_revision: Option<i64>) -> EvalError {
    EvalError::Conflict {
        message,
        current_revision,
    }
}

/// Every client-written run field. `dataset_id`, `dataset_version` and `configuration` never
/// change after create; a PATCH replaces the rest.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct RunContent {
    name: String,
    description: Option<String>,
    dataset_id: String,
    dataset_version: i64,
    configuration: Option<String>,
    metadata: Option<String>,
    status: String,
    error: Option<String>,
    started_at: Option<i64>,
    finished_at: Option<i64>,
}

const RUN_FIELDS: &[&str] = &[
    "name",
    "description",
    "dataset_id",
    "dataset_version",
    "configuration",
    "metadata",
    "status",
    "error",
    "started_at",
    "finished_at",
];

impl RunContent {
    fn hash(&self, run_id: &str) -> String {
        evals::content_hash(&json!({
            "run_id": run_id,
            "name": self.name,
            "description": self.description,
            "dataset_id": self.dataset_id,
            "dataset_version": self.dataset_version,
            "configuration": self.configuration,
            "metadata": self.metadata,
            "status": self.status,
            "error": self.error,
            "started_at": self.started_at,
            "finished_at": self.finished_at,
        }))
    }
}

/// A `POST /api/v1/experiments/runs` body: the content plus an optional client `run_id`.
pub(crate) fn parse_run_create(value: &Value) -> Result<(Option<String>, RunContent), EvalError> {
    let obj = object(value)?;
    check_keys(obj, &[RUN_FIELDS, &["run_id"]].concat())?;
    let status = match opt_str(obj, "status")? {
        None => "PENDING".to_string(),
        Some(s) => one_of("status", s, &["PENDING", "RUNNING"])?,
    };
    let content = RunContent {
        name: id("name", &req_str(obj, "name")?)?,
        description: opt_str(obj, "description")?,
        dataset_id: id("dataset_id", &req_str(obj, "dataset_id")?)?,
        dataset_version: positive(obj, "dataset_version")?,
        configuration: opt_json(obj, "configuration"),
        metadata: opt_json(obj, "metadata"),
        status,
        error: opt_json(obj, "error"),
        started_at: opt_time(obj, "started_at")?,
        finished_at: opt_time(obj, "finished_at")?,
    };
    Ok((opt_id(obj, "run_id")?, content))
}

/// A run `PATCH`: `if_revision`, `status`, and the full replacement of the mutable fields. The
/// immutable ones may be repeated; a different value is refused when the current run is read.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct RunUpdate {
    if_revision: i64,
    name: String,
    description: Option<String>,
    metadata: Option<String>,
    status: String,
    error: Option<String>,
    started_at: Option<i64>,
    finished_at: Option<i64>,
    dataset_id: Option<String>,
    dataset_version: Option<i64>,
    configuration: Option<Option<String>>,
}

pub(crate) fn parse_run_update(value: &Value) -> Result<RunUpdate, EvalError> {
    let obj = object(value)?;
    check_keys(obj, &[RUN_FIELDS, &["if_revision"]].concat())?;
    Ok(RunUpdate {
        if_revision: positive(obj, "if_revision")?,
        name: id("name", &req_str(obj, "name")?)?,
        description: opt_str(obj, "description")?,
        metadata: opt_json(obj, "metadata"),
        status: one_of("status", req_str(obj, "status")?, RUN_STATUSES)?,
        error: opt_json(obj, "error"),
        started_at: opt_time(obj, "started_at")?,
        finished_at: opt_time(obj, "finished_at")?,
        dataset_id: opt_str(obj, "dataset_id")?,
        dataset_version: opt_positive(obj, "dataset_version")?,
        configuration: obj
            .contains_key("configuration")
            .then(|| opt_json(obj, "configuration")),
    })
}

/// Every client-written result field, keyed by (`item_id`, `attempt`) within the run.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct ResultContent {
    item_id: String,
    attempt: i64,
    status: String,
    actual_output: Option<String>,
    error: Option<String>,
    skip_reason: Option<String>,
    trace_id: Option<String>,
    span_id: Option<String>,
    started_at: Option<i64>,
    finished_at: Option<i64>,
    metadata: Option<String>,
}

/// One entry of a result batch: the content, plus the optional checks and ids around it.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct ResultWrite {
    result_id: Option<String>,
    if_revision: Option<i64>,
    item_revision: Option<i64>,
    item_revision_id: Option<String>,
    content: ResultContent,
}

const RESULT_FIELDS: &[&str] = &[
    "result_id",
    "if_revision",
    "item_id",
    "item_revision",
    "item_revision_id",
    "attempt",
    "status",
    "actual_output",
    "error",
    "skip_reason",
    "trace_id",
    "span_id",
    "started_at",
    "finished_at",
    "metadata",
];

pub(crate) fn parse_result(value: &Value) -> Result<ResultWrite, EvalError> {
    let obj = object(value)?;
    check_keys(obj, RESULT_FIELDS)?;
    let status = one_of("status", req_str(obj, "status")?, RESULT_STATUSES)?;
    let skip_reason = opt_str(obj, "skip_reason")?;
    if status == "SKIPPED" && skip_reason.is_none() {
        return Err(invalid("`skip_reason` is required for a SKIPPED result"));
    }
    let trace_id = opt_id(obj, "trace_id")?;
    let span_id = opt_id(obj, "span_id")?;
    if span_id.is_some() && trace_id.is_none() {
        return Err(invalid("`span_id` requires `trace_id`"));
    }
    let result_id = opt_id(obj, "result_id")?;
    // A derived id is a hash no client id may equal, so derived ids need no table scan.
    if result_id.as_deref().is_some_and(derived_form) {
        return Err(invalid(
            "`result_id` may not be 64 lowercase hex characters",
        ));
    }
    Ok(ResultWrite {
        result_id,
        if_revision: opt_positive(obj, "if_revision")?,
        item_revision: opt_positive(obj, "item_revision")?,
        item_revision_id: opt_str(obj, "item_revision_id")?,
        content: ResultContent {
            item_id: id("item_id", &req_str(obj, "item_id")?)?,
            attempt: positive(obj, "attempt")?,
            status,
            actual_output: opt_json(obj, "actual_output"),
            error: opt_json(obj, "error"),
            skip_reason,
            trace_id,
            span_id,
            started_at: opt_time(obj, "started_at")?,
            finished_at: opt_time(obj, "finished_at")?,
            metadata: opt_json(obj, "metadata"),
        },
    })
}

fn result_hash(run_id: &str, result_id: &str, item_revision_id: &str, c: &ResultContent) -> String {
    evals::content_hash(&json!({
        "run_id": run_id,
        "result_id": result_id,
        "item_id": c.item_id,
        "item_revision_id": item_revision_id,
        "attempt": c.attempt,
        "status": c.status,
        "actual_output": c.actual_output,
        "error": c.error,
        "skip_reason": c.skip_reason,
        "trace_id": c.trace_id,
        "span_id": c.span_id,
        "started_at": c.started_at,
        "finished_at": c.finished_at,
        "metadata": c.metadata,
    }))
}

/// iceberg 0.11 stops pruning files on an IN list over 200 values; tests use 2 to reach a 2nd chunk.
const IN_LIST_MAX: usize = if cfg!(test) { 2 } else { 200 };

fn derived_form(id: &str) -> bool {
    id.len() == 64 && id.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

fn derived_result_id(run_id: &str, item_id: &str, attempt: i64) -> String {
    evals::content_hash(&json!([run_id, item_id, attempt]))
}

/// The reply for one result entry: (`result_id`, `item_id`, `attempt`, `revision`).
pub(crate) type Written = (String, String, i64, i64);

/// A version member: (`item_revision`, `item_revision_id`), by `item_id`.
type Members = HashMap<String, (i64, String)>;

#[derive(Clone, Debug)]
struct RunRev {
    content: RunContent,
    hash: String,
}

#[derive(Clone, Debug)]
struct ResultRev {
    result_id: String,
    status: String,
    hash: String,
}

/// One run's rows at a snapshot: its revisions, and every result revision by (item, attempt).
#[derive(Default)]
struct RunState {
    run: BTreeMap<i64, RunRev>,
    results: HashMap<(String, i64), BTreeMap<i64, ResultRev>>,
}

fn run_state(rows_in: Vec<Row>) -> Result<RunState, EvalError> {
    let s = |r: &Row, n| rows::text(r, at(n));
    let n = |r: &Row, name| rows::int(r, at(name));
    let mut out = RunState::default();
    for r in rows_in {
        let revision = n(&r, "revision").unwrap_or(0);
        let hash = s(&r, "content_hash").unwrap_or_default();
        let status = s(&r, "status").unwrap_or_default();
        let duplicate = match s(&r, "row_kind").as_deref() {
            Some("run") => {
                let content = RunContent {
                    name: s(&r, "name").unwrap_or_default(),
                    description: s(&r, "description"),
                    dataset_id: s(&r, "dataset_id").unwrap_or_default(),
                    dataset_version: n(&r, "dataset_version").unwrap_or(0),
                    configuration: s(&r, "configuration"),
                    metadata: s(&r, "metadata"),
                    status,
                    error: s(&r, "error"),
                    started_at: n(&r, "started_at"),
                    finished_at: n(&r, "finished_at"),
                };
                out.run.insert(revision, RunRev { content, hash }).is_some()
            }
            Some("result") => {
                let key = (
                    s(&r, "item_id").unwrap_or_default(),
                    n(&r, "attempt").unwrap_or(0),
                );
                let rev = ResultRev {
                    result_id: s(&r, "result_id").unwrap_or_default(),
                    status,
                    hash,
                };
                out.results
                    .entry(key)
                    .or_default()
                    .insert(revision, rev)
                    .is_some()
            }
            other => return Err(EvalError::Internal(format!("unknown row_kind {other:?}"))),
        };
        if duplicate {
            return Err(EvalError::Internal(format!(
                "two experiments rows share a key at revision {revision}"
            )));
        }
    }
    Ok(out)
}

fn latest<T>(revs: &BTreeMap<i64, T>) -> (i64, &T) {
    let (r, v) = revs.last_key_value().expect("a recorded revision");
    (*r, v)
}

fn run_row(run_id: &str, revision: i64, c: &RunContent, hash: &str, written_at: i64) -> Row {
    rows::row(columns(), |name| match name {
        "row_kind" => Cell::Str(Some("run".into())),
        "run_id" => Cell::Str(Some(run_id.into())),
        "revision" => Cell::I64(Some(revision)),
        "content_hash" => Cell::Str(Some(hash.into())),
        "written_at" => Cell::Ts(Some(written_at)),
        "name" => Cell::Str(Some(c.name.clone())),
        "description" => Cell::Str(c.description.clone()),
        "dataset_id" => Cell::Str(Some(c.dataset_id.clone())),
        "dataset_version" => Cell::I64(Some(c.dataset_version)),
        "configuration" => Cell::Str(c.configuration.clone()),
        "metadata" => Cell::Str(c.metadata.clone()),
        "status" => Cell::Str(Some(c.status.clone())),
        "error" => Cell::Str(c.error.clone()),
        "started_at" => Cell::Ts(c.started_at),
        "finished_at" => Cell::Ts(c.finished_at),
        _ => match columns()[at(name)].1 {
            evals::ColumnType::Timestamptz => Cell::Ts(None),
            evals::ColumnType::I64 => Cell::I64(None),
            _ => Cell::Str(None),
        },
    })
}

struct ResultRow<'a> {
    run_id: &'a str,
    result_id: &'a str,
    revision: i64,
    member: &'a (i64, String),
    content: &'a ResultContent,
    hash: &'a str,
    written_at: i64,
}

fn result_row(r: &ResultRow) -> Row {
    let c = r.content;
    rows::row(columns(), |name| match name {
        "row_kind" => Cell::Str(Some("result".into())),
        "run_id" => Cell::Str(Some(r.run_id.into())),
        "result_id" => Cell::Str(Some(r.result_id.into())),
        "revision" => Cell::I64(Some(r.revision)),
        "content_hash" => Cell::Str(Some(r.hash.into())),
        "written_at" => Cell::Ts(Some(r.written_at)),
        "item_id" => Cell::Str(Some(c.item_id.clone())),
        "item_revision" => Cell::I64(Some(r.member.0)),
        "item_revision_id" => Cell::Str(Some(r.member.1.clone())),
        "attempt" => Cell::I64(Some(c.attempt)),
        "status" => Cell::Str(Some(c.status.clone())),
        "actual_output" => Cell::Str(c.actual_output.clone()),
        "error" => Cell::Str(c.error.clone()),
        "skip_reason" => Cell::Str(c.skip_reason.clone()),
        "trace_id" => Cell::Str(c.trace_id.clone()),
        "span_id" => Cell::Str(c.span_id.clone()),
        "started_at" => Cell::Ts(c.started_at),
        "finished_at" => Cell::Ts(c.finished_at),
        "metadata" => Cell::Str(c.metadata.clone()),
        _ => match columns()[at(name)].1 {
            evals::ColumnType::Timestamptz => Cell::Ts(None),
            evals::ColumnType::I64 => Cell::I64(None),
            _ => Cell::Str(None),
        },
    })
}

/// Allowed run status moves; COMPLETED additionally needs every member finished.
fn transition_allowed(from: &str, to: &str) -> bool {
    match (from, to) {
        (f, t) if f == t => !terminal_run(f),
        ("PENDING", "RUNNING" | "FAILED" | "CANCELLED") => true,
        ("RUNNING", "COMPLETED" | "FAILED" | "CANCELLED") => true,
        _ => false,
    }
}

impl EvalStore {
    /// A published version's members. Versions never change once written, so this read needs
    /// no fence against the experiments commit that uses it.
    async fn version_members(&self, dataset_id: &str, version: i64) -> Result<Members, EvalError> {
        let c = evals::dataset_versions_columns();
        let col = |n: &str| c.iter().position(|x| x.0 == n).expect("a column");
        let table = self.load_table(&self.versions).await?;
        let mut found = false;
        let mut members = Members::new();
        for r in rows::scan(&table, c, Some(("dataset_id", dataset_id))).await? {
            if rows::int(&r, col("version")) != Some(version) {
                continue;
            }
            match rows::text(&r, col("row_kind")).as_deref() {
                Some("header") => found = true,
                Some("member") => {
                    members.insert(
                        rows::text(&r, col("item_id")).unwrap_or_default(),
                        (
                            rows::int(&r, col("item_revision")).unwrap_or(0),
                            rows::text(&r, col("item_revision_id")).unwrap_or_default(),
                        ),
                    );
                }
                _ => {}
            }
        }
        if !found {
            return Err(EvalError::NotFound(format!(
                "dataset {dataset_id} has no version {version}"
            )));
        }
        Ok(members)
    }

    async fn run_rows(
        &self,
        table: &iceberg::table::Table,
        run_id: &str,
    ) -> Result<RunState, EvalError> {
        run_state(rows::scan(table, columns(), Some(("run_id", run_id))).await?)
    }

    /// Creates revision 1 of a run; a retry with the same `run_id` and content writes nothing.
    pub(crate) async fn create_run(
        &self,
        run_id: Option<String>,
        content: RunContent,
    ) -> Result<(String, i64), EvalError> {
        let run_id = run_id.unwrap_or_else(uuid7);
        let hash = content.hash(&run_id);
        let written_at = (self.clock)();
        let _serial = self.experiments_lock.lock().await;
        let mut cas = Cas::new(self, &self.experiments, columns());
        loop {
            let table = cas.load().await?;
            let state = self.run_rows(&table, &run_id).await?;
            if let Some(first) = state.run.get(&1) {
                if first.hash == hash {
                    return Ok((run_id, 1));
                }
                return Err(conflict(
                    format!("run {run_id} already exists"),
                    Some(latest(&state.run).0),
                ));
            }
            self.active_dataset(&content.dataset_id).await?;
            self.version_members(&content.dataset_id, content.dataset_version)
                .await?;
            let row = run_row(&run_id, 1, &content, &hash, written_at);
            if let Outcome::Committed = cas.commit(&table, vec![row]).await? {
                return Ok((run_id, 1));
            }
        }
    }

    /// Writes revision `if_revision + 1` of a run. Moving to COMPLETED checks, in the same
    /// snapshot, that every member's highest attempt is final.
    pub(crate) async fn update_run(&self, run_id: &str, u: RunUpdate) -> Result<i64, EvalError> {
        let written_at = (self.clock)();
        let _serial = self.experiments_lock.lock().await;
        let mut cas = Cas::new(self, &self.experiments, columns());
        let mut members: Option<Members> = None;
        loop {
            let table = cas.load().await?;
            let state = self.run_rows(&table, run_id).await?;
            if state.run.is_empty() {
                return Err(EvalError::NotFound(format!("no run {run_id}")));
            }
            let (revision, current) = latest(&state.run);
            let cur = &current.content;
            let fixed_differs = u.dataset_id.as_ref().is_some_and(|d| *d != cur.dataset_id)
                || u.dataset_version.is_some_and(|v| v != cur.dataset_version)
                || u.configuration
                    .as_ref()
                    .is_some_and(|c| *c != cur.configuration);
            if fixed_differs {
                return Err(invalid(
                    "`dataset_id`, `dataset_version` and `configuration` cannot change",
                ));
            }
            let content = RunContent {
                name: u.name.clone(),
                description: u.description.clone(),
                dataset_id: cur.dataset_id.clone(),
                dataset_version: cur.dataset_version,
                configuration: cur.configuration.clone(),
                metadata: u.metadata.clone(),
                status: u.status.clone(),
                error: u.error.clone(),
                started_at: u.started_at,
                finished_at: u.finished_at,
            };
            let hash = content.hash(run_id);
            // Before the terminal check: the retry of a finalize whose ack was lost succeeds.
            if revision == u.if_revision + 1 && current.hash == hash {
                return Ok(revision);
            }
            if terminal_run(&cur.status) {
                return Err(conflict(
                    format!("run {run_id} is {}", cur.status),
                    Some(revision),
                ));
            }
            if revision != u.if_revision {
                return Err(conflict(
                    format!("run {run_id} is at revision {revision}"),
                    Some(revision),
                ));
            }
            if !transition_allowed(&cur.status, &content.status) {
                return Err(conflict(
                    format!(
                        "run {run_id} cannot go from {} to {}",
                        cur.status, content.status
                    ),
                    Some(revision),
                ));
            }
            if content.status == "COMPLETED" {
                if members.is_none() {
                    members = Some(
                        self.version_members(&cur.dataset_id, cur.dataset_version)
                            .await?,
                    );
                }
                unfinished(members.as_ref().expect("loaded"), &state)?;
            }
            let row = run_row(run_id, revision + 1, &content, &hash, written_at);
            if let Outcome::Committed = cas.commit(&table, vec![row]).await? {
                return Ok(revision + 1);
            }
        }
    }

    /// Writes a batch of results, all or none (ENG-55110 design §4.3).
    pub(crate) async fn write_results(
        &self,
        run_id: &str,
        batch: Vec<ResultWrite>,
    ) -> Result<Vec<Written>, EvalError> {
        let mut seen: HashMap<(String, i64), &ResultWrite> = HashMap::new();
        for (i, w) in batch.iter().enumerate() {
            let key = (w.content.item_id.clone(), w.content.attempt);
            if let Some(prev) = seen.insert(key, w) {
                if (&prev.content, &prev.result_id) != (&w.content, &w.result_id) {
                    return Err(invalid(format!(
                        "results[{i}]: item {} attempt {} appears twice with different content",
                        w.content.item_id, w.content.attempt
                    )));
                }
            }
        }
        let written_at = (self.clock)();
        let _serial = self.experiments_lock.lock().await;
        let mut cas = Cas::new(self, &self.experiments, columns());
        let mut members: Option<Members> = None;
        loop {
            let table = cas.load().await?;
            let state = self.run_rows(&table, run_id).await?;
            if state.run.is_empty() {
                return Err(EvalError::NotFound(format!("no run {run_id}")));
            }
            let (_, run) = latest(&state.run);
            if members.is_none() {
                members = Some(
                    self.version_members(&run.content.dataset_id, run.content.dataset_version)
                        .await?,
                );
            }
            let members = members.as_ref().expect("loaded");
            // One scan per IN_LIST_MAX ids, not one per entry: a batch may carry 1000 client ids.
            let client_ids: Vec<&str> = batch
                .iter()
                .filter_map(|w| w.result_id.as_deref())
                .collect();
            let mut taken_ids: HashSet<String> = HashSet::new();
            for ids in client_ids.chunks(IN_LIST_MAX) {
                taken_ids.extend(
                    rows::scan_in(&table, columns(), Some(("result_id", ids)))
                        .await?
                        .iter()
                        .filter(|r| rows::text(r, at("row_kind")).as_deref() == Some("result"))
                        .filter_map(|r| rows::text(r, at("result_id"))),
                );
            }
            let mut out = Vec::with_capacity(batch.len());
            let mut new_rows: Vec<Row> = Vec::new();
            let mut planned: HashMap<(String, i64), Written> = HashMap::new();
            let mut planned_ids: HashMap<String, (String, i64)> = HashMap::new();
            for (i, w) in batch.iter().enumerate() {
                let c = &w.content;
                let key = (c.item_id.clone(), c.attempt);
                let fail = |e: EvalError| match e {
                    EvalError::Invalid(m) => EvalError::Invalid(format!("results[{i}]: {m}")),
                    EvalError::Conflict {
                        message,
                        current_revision,
                    } => conflict(format!("results[{i}]: {message}"), current_revision),
                    other => other,
                };
                let existing = state.results.get(&key);
                let member = members.get(&c.item_id);
                // Before the retry check, so a retry gets the answer the first write got.
                if let Some(member) = member {
                    if w.item_revision.is_some_and(|r| r != member.0)
                        || w.item_revision_id.as_ref().is_some_and(|r| *r != member.1)
                    {
                        return Err(fail(invalid(format!(
                            "item {} is at revision {} ({}) in the pinned version",
                            c.item_id, member.0, member.1
                        ))));
                    }
                }
                if let Some(done) = planned.get(&key) {
                    out.push(done.clone());
                    continue;
                }
                // 1. Same-content retry, before the run's status (design §4.3).
                if let (Some(revs), Some(member)) = (existing, member) {
                    let (revision, cur) = latest(revs);
                    if cur.hash == result_hash(run_id, &cur.result_id, &member.1, c)
                        && w.result_id.as_ref().is_none_or(|r| *r == cur.result_id)
                    {
                        let done = (
                            cur.result_id.clone(),
                            c.item_id.clone(),
                            c.attempt,
                            revision,
                        );
                        planned.insert(key, done.clone());
                        out.push(done);
                        continue;
                    }
                }
                // 2. The run must still take results.
                if terminal_run(&run.content.status) {
                    return Err(fail(conflict(
                        format!("run {run_id} is {}", run.content.status),
                        None,
                    )));
                }
                // 3. The item must be a member of the pinned version.
                let Some(member) = member else {
                    return Err(fail(invalid(format!(
                        "item {} is not in dataset {} version {}",
                        c.item_id, run.content.dataset_id, run.content.dataset_version
                    ))));
                };
                let (result_id, revision) = match existing {
                    None => {
                        let result_id = w
                            .result_id
                            .clone()
                            .unwrap_or_else(|| derived_result_id(run_id, &c.item_id, c.attempt));
                        // 4. A client result_id names one result in the whole table. parse_result
                        // keeps client ids out of the derived form; the map also guards other callers.
                        let taken = planned_ids.get(&result_id).is_some_and(|k| *k != key)
                            || (w.result_id.is_some() && taken_ids.contains(&result_id));
                        if taken {
                            return Err(fail(conflict(
                                format!("result_id {result_id} names another result"),
                                None,
                            )));
                        }
                        planned_ids.insert(result_id.clone(), key.clone());
                        (result_id, 1)
                    }
                    Some(revs) => {
                        let (revision, cur) = latest(revs);
                        if w.result_id.as_ref().is_some_and(|r| *r != cur.result_id) {
                            return Err(fail(conflict(
                                format!(
                                    "item {} attempt {} is result {}",
                                    c.item_id, c.attempt, cur.result_id
                                ),
                                Some(revision),
                            )));
                        }
                        // 6. A final attempt never changes; a RUNNING one needs if_revision.
                        if final_result(&cur.status) {
                            return Err(fail(conflict(
                                format!(
                                    "result {} is {}; write attempt {} instead",
                                    cur.result_id,
                                    cur.status,
                                    c.attempt + 1
                                ),
                                Some(revision),
                            )));
                        }
                        if w.if_revision != Some(revision) {
                            return Err(fail(conflict(
                                format!("result {} is at revision {revision}", cur.result_id),
                                Some(revision),
                            )));
                        }
                        (cur.result_id.clone(), revision + 1)
                    }
                };
                let hash = result_hash(run_id, &result_id, &member.1, c);
                new_rows.push(result_row(&ResultRow {
                    run_id,
                    result_id: &result_id,
                    revision,
                    member,
                    content: c,
                    hash: &hash,
                    written_at,
                }));
                let done = (result_id, c.item_id.clone(), c.attempt, revision);
                planned.insert(key, done.clone());
                out.push(done);
            }
            if new_rows.is_empty() {
                return Ok(out);
            }
            if let Outcome::Committed = cas.commit(&table, new_rows).await? {
                return Ok(out);
            }
        }
    }
}

/// Fails with the members that lack a final result at their highest attempt.
fn unfinished(members: &Members, state: &RunState) -> Result<(), EvalError> {
    let mut highest: HashMap<&str, (i64, &str)> = HashMap::new();
    for ((item, attempt), revs) in &state.results {
        let (_, cur) = latest(revs);
        let slot = highest.entry(item.as_str()).or_insert((0, "RUNNING"));
        if *attempt > slot.0 {
            *slot = (*attempt, cur.status.as_str());
        }
    }
    let mut missing: Vec<String> = Vec::new();
    let mut running: Vec<String> = Vec::new();
    for item in members.keys() {
        match highest.get(item.as_str()) {
            None => missing.push(item.clone()),
            Some((_, status)) if !final_result(status) => running.push(item.clone()),
            Some(_) => {}
        }
    }
    if missing.is_empty() && running.is_empty() {
        return Ok(());
    }
    missing.sort();
    running.sort();
    let (missing_count, unfinished_count) = (missing.len(), running.len());
    missing.truncate(MAX_LISTED);
    running.truncate(MAX_LISTED);
    Err(EvalError::Unfinished {
        missing,
        unfinished: running,
        missing_count,
        unfinished_count,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::writer::evals::datasets::{
        parse_dataset_create, parse_item_create, parse_item_update,
    };
    use crate::writer::evals::table::tests::{scratch, sql_config};
    use std::sync::Arc;

    struct Fixture {
        dir: std::path::PathBuf,
        cfg: crate::common::config::IcebergConfig,
        a: Arc<EvalStore>,
    }

    impl Drop for Fixture {
        fn drop(&mut self) {
            std::fs::remove_dir_all(&self.dir).ok();
        }
    }

    /// Dataset `d` with items a, b, c published as version 1, and run `r` on it, RUNNING.
    async fn fixture(tag: &str) -> Fixture {
        let dir = scratch(tag);
        let cfg = sql_config(&dir, "db");
        let a = crate::writer::evals::table::open_all(&cfg).await.unwrap();
        let ds = parse_dataset_create(&json!({ "name": "golden" }))
            .unwrap()
            .1;
        a.create_dataset(Some("d".into()), ds).await.unwrap();
        let items = ["a", "b", "c"]
            .iter()
            .map(|i| {
                parse_item_create(&json!({ "item_id": i, "input": format!("q-{i}") })).unwrap()
            })
            .collect();
        a.add_items("d", items).await.unwrap();
        assert_eq!(a.publish("d", None, None).await.unwrap(), (1, true));
        let f = Fixture { dir, cfg, a };
        assert_eq!(
            f.a.create_run(Some("r".into()), run(1, "RUNNING"))
                .await
                .unwrap(),
            ("r".into(), 1)
        );
        f
    }

    impl Fixture {
        /// A second writer process: its own catalog connection and its own locks.
        async fn other(&self) -> Arc<EvalStore> {
            let catalog = crate::common::catalog::catalog_from_config(&self.cfg)
                .await
                .unwrap();
            Arc::new(EvalStore::new(
                catalog,
                iceberg::NamespaceIdent::new("db".into()),
            ))
        }

        async fn rows(&self) -> Vec<Row> {
            let t = self.a.load_table(&self.a.experiments).await.unwrap();
            rows::scan(&t, columns(), None).await.unwrap()
        }

        async fn status(&self) -> (i64, String) {
            let t = self.a.load_table(&self.a.experiments).await.unwrap();
            let state = self.a.run_rows(&t, "r").await.unwrap();
            let (r, cur) = latest(&state.run);
            (r, cur.content.status.clone())
        }
    }

    fn run(version: i64, status: &str) -> RunContent {
        parse_run_create(&json!({
            "name": "prompt-v3", "dataset_id": "d", "dataset_version": version,
            "configuration": {"model": "m", "prompt": "v3"}, "status": status,
        }))
        .unwrap()
        .1
    }

    fn patch(if_revision: i64, status: &str) -> RunUpdate {
        parse_run_update(
            &json!({ "if_revision": if_revision, "name": "prompt-v3", "status": status }),
        )
        .unwrap()
    }

    fn result(item: &str, attempt: i64, status: &str) -> ResultWrite {
        let mut v = json!({ "item_id": item, "attempt": attempt, "status": status, "actual_output": {"text": format!("out-{item}")} });
        if status == "SKIPPED" {
            v["skip_reason"] = json!("no tool");
        }
        if status == "FAILED" {
            v["error"] = json!({"type": "Timeout"});
        }
        parse_result(&v).unwrap()
    }

    fn with(mut w: ResultWrite, edit: impl FnOnce(&mut ResultWrite)) -> ResultWrite {
        edit(&mut w);
        w
    }

    #[tokio::test]
    async fn a_run_create_is_retry_safe_and_needs_a_published_version() {
        let f = fixture("exp-run-create").await;
        assert_eq!(
            f.a.create_run(Some("r".into()), run(1, "RUNNING")).await,
            Ok(("r".into(), 1))
        );
        assert!(matches!(
            f.a.create_run(Some("r".into()), run(1, "PENDING")).await,
            Err(EvalError::Conflict {
                current_revision: Some(1),
                ..
            })
        ));
        assert!(matches!(
            f.a.create_run(None, run(9, "PENDING")).await,
            Err(EvalError::NotFound(_))
        ));
        let rows = f.rows().await;
        assert_eq!(rows.len(), 1, "one run row: {rows:?}");
    }

    #[tokio::test]
    async fn results_record_outcomes_and_a_retried_batch_writes_nothing() {
        let f = fixture("exp-results").await;
        let batch = vec![
            result("a", 1, "SUCCEEDED"),
            result("b", 1, "FAILED"),
            result("c", 1, "SKIPPED"),
        ];
        let first = f.a.write_results("r", batch.clone()).await.unwrap();
        assert_eq!(first.iter().map(|w| w.3).collect::<Vec<_>>(), [1, 1, 1]);
        assert_eq!(first[0].0, derived_result_id("r", "a", 1));
        let before = f.rows().await.len();
        assert_eq!(f.a.write_results("r", batch).await.unwrap(), first);
        assert_eq!(
            f.rows().await.len(),
            before,
            "a retry is one logical result"
        );
        assert_eq!(before, 4);
    }

    #[tokio::test]
    async fn an_item_outside_the_pinned_version_rejects_the_whole_batch() {
        let f = fixture("exp-members").await;
        let wrong_rev = with(result("b", 1, "SUCCEEDED"), |w| {
            w.item_revision_id = Some("x".into())
        });
        for bad in [result("zz", 1, "SUCCEEDED"), wrong_rev] {
            let out =
                f.a.write_results("r", vec![result("a", 1, "SUCCEEDED"), bad])
                    .await;
            assert!(
                matches!(&out, Err(EvalError::Invalid(m)) if m.starts_with("results[1]")),
                "{out:?}"
            );
        }
        assert_eq!(f.rows().await.len(), 1, "all or none");
    }

    #[tokio::test]
    async fn dataset_edits_after_the_run_do_not_change_its_examples() {
        let f = fixture("exp-pinned").await;
        let edit =
            parse_item_update(&json!({ "if_revision": 1, "input": "changed", "status": "active" }))
                .unwrap()
                .1;
        let (_, rev2, rev2_id) = f.a.update_item("d", "a", 1, edit).await.unwrap();
        assert_eq!(rev2, 2);
        let d = parse_item_create(&json!({ "item_id": "d", "input": "q-d" })).unwrap();
        f.a.add_items("d", vec![d]).await.unwrap();
        assert_eq!(f.a.publish("d", None, None).await.unwrap(), (2, true));
        f.a.write_results("r", vec![result("a", 1, "SUCCEEDED")])
            .await
            .unwrap();
        let row = f
            .rows()
            .await
            .into_iter()
            .find(|r| rows::text(r, at("item_id")).as_deref() == Some("a"))
            .unwrap();
        assert_eq!(rows::int(&row, at("item_revision")), Some(1));
        assert_ne!(rows::text(&row, at("item_revision_id")), Some(rev2_id));
        assert!(matches!(
            f.a.write_results("r", vec![result("d", 1, "SUCCEEDED")])
                .await,
            Err(EvalError::Invalid(_))
        ));
    }

    #[tokio::test]
    async fn a_running_result_takes_if_revision_and_a_final_one_never_changes() {
        let f = fixture("exp-attempts").await;
        assert_eq!(
            f.a.write_results("r", vec![result("a", 1, "RUNNING")])
                .await
                .unwrap()[0]
                .3,
            1
        );
        let done = result("a", 1, "SUCCEEDED");
        assert!(matches!(
            f.a.write_results("r", vec![done.clone()]).await,
            Err(EvalError::Conflict {
                current_revision: Some(1),
                ..
            })
        ));
        let done = with(done, |w| w.if_revision = Some(1));
        assert_eq!(
            f.a.write_results("r", vec![done.clone()]).await.unwrap()[0].3,
            2
        );
        assert_eq!(
            f.a.write_results("r", vec![done]).await.unwrap()[0].3,
            2,
            "retry of the update"
        );
        let rewrite = with(result("a", 1, "FAILED"), |w| w.if_revision = Some(2));
        assert!(matches!(
            f.a.write_results("r", vec![rewrite]).await,
            Err(EvalError::Conflict {
                current_revision: Some(2),
                ..
            })
        ));
        let again =
            f.a.write_results("r", vec![result("a", 2, "FAILED")])
                .await
                .unwrap();
        assert_eq!((again[0].2, again[0].3), (2, 1));
        assert_eq!(f.rows().await.len(), 4, "run + a#1 r1 + a#1 r2 + a#2 r1");
    }

    #[tokio::test]
    async fn finalize_lists_missing_and_unfinished_and_then_the_run_is_closed() {
        let f = fixture("exp-finalize").await;
        f.a.write_results(
            "r",
            vec![result("a", 1, "SUCCEEDED"), result("b", 1, "RUNNING")],
        )
        .await
        .unwrap();
        let out = f.a.update_run("r", patch(1, "COMPLETED")).await;
        assert_eq!(
            out,
            Err(EvalError::Unfinished {
                missing: vec!["c".into()],
                unfinished: vec!["b".into()],
                missing_count: 1,
                unfinished_count: 1,
            })
        );
        assert_eq!(f.status().await, (1, "RUNNING".into()), "nothing written");
        let b = with(result("b", 1, "FAILED"), |w| w.if_revision = Some(1));
        f.a.write_results("r", vec![b, result("c", 1, "SKIPPED")])
            .await
            .unwrap();
        assert_eq!(f.a.update_run("r", patch(1, "COMPLETED")).await, Ok(2));
        assert_eq!(
            f.a.update_run("r", patch(1, "COMPLETED")).await,
            Ok(2),
            "retry after a lost ack"
        );
        // A lost ack of a final result, retried after finalize, still succeeds (design §4.3).
        assert_eq!(
            f.a.write_results("r", vec![result("a", 1, "SUCCEEDED")])
                .await
                .unwrap()[0]
                .3,
            1
        );
        assert!(matches!(
            f.a.write_results("r", vec![result("a", 2, "SUCCEEDED")])
                .await,
            Err(EvalError::Conflict { .. })
        ));
        assert!(matches!(
            f.a.update_run("r", patch(2, "CANCELLED")).await,
            Err(EvalError::Conflict { .. })
        ));
    }

    #[tokio::test]
    async fn stale_or_invalid_run_updates_are_refused() {
        let f = fixture("exp-transitions").await;
        assert_eq!(
            f.a.create_run(Some("p".into()), run(1, "PENDING")).await,
            Ok(("p".into(), 1))
        );
        assert!(matches!(
            f.a.update_run("p", patch(1, "COMPLETED")).await,
            Err(EvalError::Conflict { .. })
        ));
        assert_eq!(f.a.update_run("p", patch(1, "RUNNING")).await, Ok(2));
        assert!(matches!(
            f.a.update_run("p", patch(1, "FAILED")).await,
            Err(EvalError::Conflict {
                current_revision: Some(2),
                ..
            })
        ));
        let moved = parse_run_update(&json!({ "if_revision": 2, "name": "prompt-v3", "status": "RUNNING", "dataset_version": 2 })).unwrap();
        assert!(matches!(
            f.a.update_run("p", moved).await,
            Err(EvalError::Invalid(_))
        ));
        assert_eq!(f.a.update_run("p", patch(2, "FAILED")).await, Ok(3));
        assert!(matches!(
            f.a.update_run("p", patch(3, "RUNNING")).await,
            Err(EvalError::Conflict { .. })
        ));
        assert!(matches!(
            f.a.update_run("nope", patch(1, "RUNNING")).await,
            Err(EvalError::NotFound(_))
        ));
    }

    /// Finalize reads a snapshot where every member is final; another writer then adds a
    /// RUNNING attempt. The pinned commit must lose and the re-check must refuse.
    #[tokio::test]
    async fn a_result_landing_during_finalize_stops_it() {
        let f = fixture("exp-race-result").await;
        f.a.write_results(
            "r",
            vec![
                result("a", 1, "SUCCEEDED"),
                result("b", 1, "SUCCEEDED"),
                result("c", 1, "SUCCEEDED"),
            ],
        )
        .await
        .unwrap();
        let rival = f.other().await;
        f.a.before_next_commit(Box::new(move || {
            Box::pin(async move {
                rival
                    .write_results("r", vec![result("b", 2, "RUNNING")])
                    .await
                    .unwrap();
            })
        }));
        let out = f.a.update_run("r", patch(1, "COMPLETED")).await;
        assert!(
            matches!(&out, Err(EvalError::Unfinished { unfinished, .. }) if unfinished == &["b".to_string()]),
            "{out:?}"
        );
        assert_eq!(f.status().await, (1, "RUNNING".into()));
    }

    /// A result write reads a RUNNING run; another writer then finalizes it. The pinned commit
    /// must lose and the re-check must see the run is COMPLETED.
    #[tokio::test]
    async fn a_finalize_landing_during_a_result_write_stops_it() {
        let f = fixture("exp-race-finalize").await;
        f.a.write_results(
            "r",
            vec![
                result("a", 1, "SUCCEEDED"),
                result("b", 1, "SUCCEEDED"),
                result("c", 1, "SUCCEEDED"),
            ],
        )
        .await
        .unwrap();
        let rival = f.other().await;
        f.a.before_next_commit(Box::new(move || {
            Box::pin(async move {
                assert_eq!(rival.update_run("r", patch(1, "COMPLETED")).await, Ok(2));
            })
        }));
        let out =
            f.a.write_results("r", vec![result("a", 2, "RUNNING")])
                .await;
        assert!(
            matches!(&out, Err(EvalError::Conflict { message, .. }) if message.contains("COMPLETED")),
            "{out:?}"
        );
        let late = f
            .rows()
            .await
            .into_iter()
            .filter(|r| rows::int(r, at("attempt")) == Some(2))
            .count();
        assert_eq!(late, 0, "no result after COMPLETED");
    }

    #[tokio::test]
    async fn a_batch_repeating_one_key_with_different_content_is_invalid() {
        let f = fixture("exp-dup").await;
        let out =
            f.a.write_results(
                "r",
                vec![result("a", 1, "SUCCEEDED"), result("a", 1, "FAILED")],
            )
            .await;
        assert!(matches!(out, Err(EvalError::Invalid(_))), "{out:?}");
        let same =
            f.a.write_results(
                "r",
                vec![result("a", 1, "SUCCEEDED"), result("a", 1, "SUCCEEDED")],
            )
            .await
            .unwrap();
        assert_eq!(same[0], same[1]);
        assert_eq!(f.rows().await.len(), 2);
    }

    fn named(w: ResultWrite, id: &str) -> ResultWrite {
        with(w, |w| w.result_id = Some(id.into()))
    }

    #[tokio::test]
    async fn a_client_result_id_names_one_result_in_the_whole_table() {
        let f = fixture("exp-result-id").await;
        f.a.create_run(Some("r2".into()), run(1, "RUNNING"))
            .await
            .unwrap();
        let a1 = result("a", 1, "SUCCEEDED");
        let b1 = result("b", 1, "SUCCEEDED");
        let got = f.a.write_results("r", vec![named(a1.clone(), "x")]).await;
        assert_eq!(got.unwrap()[0].0, "x");
        let refused = [
            ("r2", vec![named(a1.clone(), "x")], "another run"),
            (
                "r",
                vec![named(b1.clone(), "x")],
                "another item in this run",
            ),
            ("r", vec![named(a1.clone(), "z")], "this key is already x"),
            (
                "r2",
                vec![named(a1.clone(), "y"), named(b1.clone(), "y")],
                "two keys in one batch",
            ),
            (
                "r2",
                vec![
                    named(result("c", 1, "SUCCEEDED"), "w"),
                    named(a1.clone(), "u"),
                    named(b1.clone(), "x"),
                ],
                "a taken id in the second scan chunk",
            ),
            (
                "r2",
                vec![named(a1.clone(), &derived_result_id("r2", "b", 1)), b1],
                "a derived id planned earlier as a client id",
            ),
        ];
        for (run_id, batch, why) in refused {
            let out = f.a.write_results(run_id, batch).await;
            assert!(
                matches!(out, Err(EvalError::Conflict { .. })),
                "{why}: {out:?}"
            );
        }
        assert_eq!(f.rows().await.len(), 3, "runs r and r2, result x");
        let running = named(result("b", 1, "RUNNING"), "v");
        f.a.write_results("r", vec![running]).await.unwrap();
        let done = with(named(result("b", 1, "SUCCEEDED"), "v"), |w| {
            w.if_revision = Some(1)
        });
        let out = f.a.write_results("r", vec![done]).await;
        assert_eq!(
            out.unwrap()[0].3,
            2,
            "an update may repeat its own result_id"
        );
    }

    async fn lands_late(f: &Fixture) -> EvalStore {
        let inner = crate::common::catalog::catalog_from_config(&f.cfg)
            .await
            .unwrap();
        EvalStore::new(
            crate::writer::evals::scores::tests::LandsLate::new(inner),
            iceberg::NamespaceIdent::new("db".into()),
        )
    }

    /// The commit lands but reports a timeout and the next load is stale: the re-read must
    /// find the write and ack it, without writing it twice.
    #[tokio::test]
    async fn a_batch_and_a_finalize_that_land_after_a_failed_commit_are_acked_once() {
        let f = fixture("exp-late").await;
        let batch = vec![
            named(result("a", 1, "SUCCEEDED"), "x"),
            result("b", 1, "FAILED"),
            result("c", 1, "SKIPPED"),
        ];
        let got = lands_late(&f).await.write_results("r", batch).await;
        assert_eq!(
            got.unwrap().iter().map(|w| w.3).collect::<Vec<_>>(),
            [1, 1, 1]
        );
        assert_eq!(f.rows().await.len(), 4);
        let done = lands_late(&f)
            .await
            .update_run("r", patch(1, "COMPLETED"))
            .await;
        assert_eq!(done, Ok(2));
        assert_eq!(f.status().await, (2, "COMPLETED".into()));
        assert_eq!(f.rows().await.len(), 5);
    }

    #[tokio::test]
    async fn finalize_judges_each_item_by_its_highest_attempt() {
        let f = fixture("exp-highest").await;
        let batch = vec![
            result("a", 1, "RUNNING"),
            result("a", 2, "SUCCEEDED"),
            result("b", 1, "SUCCEEDED"),
            result("c", 1, "SUCCEEDED"),
        ];
        f.a.write_results("r", batch).await.unwrap();
        assert_eq!(f.a.update_run("r", patch(1, "COMPLETED")).await, Ok(2));
    }

    #[tokio::test]
    async fn a_run_patch_replaces_mutable_fields_and_refuses_a_new_configuration() {
        let f = fixture("exp-patch").await;
        let content = parse_run_create(&json!({
            "name": "m", "dataset_id": "d", "dataset_version": 1, "description": "first",
            "configuration": {"model": "m"}, "metadata": {"k": 1},
        }))
        .unwrap()
        .1;
        f.a.create_run(Some("m".into()), content).await.unwrap();
        let body = |config: Value| {
            parse_run_update(&json!({ "if_revision": 1, "name": "m", "status": "RUNNING",
                "configuration": config }))
            .unwrap()
        };
        for changed in [json!({"model": "other"}), Value::Null] {
            let out = f.a.update_run("m", body(changed)).await;
            assert!(matches!(out, Err(EvalError::Invalid(_))), "{out:?}");
        }
        assert_eq!(
            f.a.update_run("m", body(json!({"model": "m"}))).await,
            Ok(2)
        );
        let t = f.a.load_table(&f.a.experiments).await.unwrap();
        let state = f.a.run_rows(&t, "m").await.unwrap();
        let cur = &latest(&state.run).1.content;
        assert_eq!(
            (cur.metadata.as_deref(), cur.description.as_deref()),
            (None, None)
        );
        assert_eq!(cur.configuration.as_deref(), Some(r#"{"model":"m"}"#));
    }

    #[tokio::test]
    async fn a_run_on_an_archived_dataset_is_refused() {
        let f = fixture("exp-archived").await;
        let (_, archived) = crate::writer::evals::datasets::parse_dataset_update(
            &json!({"if_revision": 1, "name": "golden", "status": "archived"}),
        )
        .unwrap();
        f.a.update_dataset("d", 1, archived).await.unwrap();
        let out = f.a.create_run(None, run(1, "PENDING")).await;
        assert!(matches!(out, Err(EvalError::Conflict { .. })), "{out:?}");
    }

    #[tokio::test]
    async fn a_wrong_item_revision_is_invalid_on_the_first_write_and_on_a_retry() {
        let f = fixture("exp-item-rev").await;
        let wrong = |w: ResultWrite| with(w, |w| w.item_revision = Some(2));
        for batch in [
            vec![wrong(result("b", 1, "SUCCEEDED"))],
            vec![result("a", 1, "SUCCEEDED")],
            vec![wrong(result("a", 1, "SUCCEEDED"))],
        ] {
            let bad = batch[0].item_revision.is_some();
            let out = f.a.write_results("r", batch).await;
            assert_eq!(matches!(out, Err(EvalError::Invalid(_))), bad, "{out:?}");
        }
    }

    #[tokio::test]
    async fn a_batch_repeating_a_key_compares_content_not_its_checks() {
        let f = fixture("exp-dup-checks").await;
        let a1 = result("a", 1, "RUNNING");
        let checked = with(a1.clone(), |w| w.item_revision = Some(1));
        let out = f.a.write_results("r", vec![a1.clone(), checked]).await;
        assert_eq!(out.unwrap().len(), 2);
        let wrong = with(a1.clone(), |w| w.item_revision = Some(99));
        let out = f.a.write_results("r", vec![a1.clone(), wrong]).await;
        assert!(matches!(out, Err(EvalError::Invalid(_))), "{out:?}");
        let renamed =
            f.a.write_results("r", vec![a1.clone(), named(a1, "q")])
                .await;
        assert!(matches!(renamed, Err(EvalError::Invalid(_))), "{renamed:?}");
    }

    #[test]
    fn finalize_lists_at_most_max_listed_ids_and_counts_all() {
        let members: Members = (0..=MAX_LISTED)
            .map(|i| (format!("i{i:05}"), (1, format!("rev{i}"))))
            .collect();
        let Err(EvalError::Unfinished {
            missing,
            missing_count,
            ..
        }) = unfinished(&members, &RunState::default())
        else {
            panic!("expected Unfinished");
        };
        assert_eq!((missing.len(), missing_count), (MAX_LISTED, MAX_LISTED + 1));
    }

    #[test]
    fn result_parsing_enforces_skip_reason_span_trace_and_id_form() {
        let skip = parse_result(&json!({ "item_id": "a", "attempt": 1, "status": "SKIPPED" }));
        assert!(matches!(skip, Err(EvalError::Invalid(_))));
        let with_id = |id: &str| {
            parse_result(&json!({
                "item_id": "a", "attempt": 1, "status": "SUCCEEDED", "result_id": id
            }))
        };
        let derived = derived_result_id("r", "b", 1);
        assert!(matches!(with_id(&derived), Err(EvalError::Invalid(_))));
        assert!(
            with_id(&derived.to_uppercase()).is_ok(),
            "only the derived form"
        );
        assert!(with_id(&derived[..63]).is_ok(), "only 64 characters");
        let span = parse_result(
            &json!({ "item_id": "a", "attempt": 1, "status": "RUNNING", "span_id": "s" }),
        );
        assert!(matches!(span, Err(EvalError::Invalid(_))));
        let zero = parse_result(&json!({ "item_id": "a", "attempt": 0, "status": "RUNNING" }));
        assert!(matches!(zero, Err(EvalError::Invalid(_))));
    }

    #[test]
    fn scores_can_name_an_experiment_result_or_run_without_a_trace() {
        use crate::writer::evals::scores::parse_create;
        for subject in ["EXPERIMENT_RESULT", "EXPERIMENT_RUN"] {
            let v = json!({ "name": "correct", "value_type": "BOOLEAN", "boolean_value": true,
                "subject_type": subject, "subject_id": "x", "source": "EVALUATOR" });
            assert!(parse_create(&v).is_ok(), "{subject}");
        }
        let span = json!({ "name": "correct", "value_type": "BOOLEAN", "boolean_value": true,
            "subject_type": "SPAN", "subject_id": "s", "source": "EVALUATOR" });
        assert!(matches!(parse_create(&span), Err(EvalError::Invalid(_))));
    }
}
