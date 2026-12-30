// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

//! Score writes: create-only appends, CAS updates on `if_revision`, terminal deletes.
//! Rules: design §4.4 (ENG-54836), summarised in docs/storage-and-data-models.md#eval-tables.

use crate::common::evals;
use crate::writer::evals::cas::{self, Failure};
use arrow::array::{
    Array, ArrayRef, BooleanArray, Float64Array, Int64Array, RecordBatch, StringArray,
    TimestampMicrosecondArray,
};
use arrow::datatypes::DataType;
use iceberg::expr::Reference;
use iceberg::spec::{DataContentType, DataFile, Datum, Struct};
use iceberg::table::Table;
use iceberg::writer::file_writer::location_generator::{
    DefaultLocationGenerator, LocationGenerator,
};
use iceberg::writer::file_writer::{FileWriter, FileWriterBuilder, ParquetWriterBuilder};
use iceberg::{Catalog, NamespaceIdent, TableIdent};
use serde_json::{Map, Value};
use std::sync::Arc;
use std::time::{Duration, Instant};

/// Microseconds since the Unix epoch; stamps `written_at`.
pub(crate) type Clock = Arc<dyn Fn() -> i64 + Send + Sync>;

const ATTEMPTS: usize = 3;
/// Conflicts whose re-check still passes are other scores' commits, so they retry until this.
const CONFLICT_BUDGET: Duration = Duration::from_secs(5);
pub(crate) const MAX_BATCH: usize = 1000;
const MAX_ID_LEN: usize = 256;

#[derive(Debug, PartialEq)]
pub(crate) enum EvalError {
    Invalid(String),
    NotFound(String),
    Conflict {
        message: String,
        current_revision: Option<i64>,
    },
    Busy(String),
    Internal(String),
    TooLarge(String),
    /// The table format has no eval tables (Parquet mode).
    Unsupported(String),
    /// A finalize found members without a final result; nothing was written.
    Unfinished {
        missing: Vec<String>,
        unfinished: Vec<String>,
        missing_count: usize,
        unfinished_count: usize,
    },
}

/// Every client-written field; a PATCH replaces all of them.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Content {
    name: String,
    value_type: String,
    numeric_value: Option<f64>,
    boolean_value: Option<bool>,
    categorical_value: Option<String>,
    explanation: Option<String>,
    metadata: Option<String>,
    subject_type: String,
    subject_id: String,
    trace_id: Option<String>,
    source: String,
    evaluator_name: Option<String>,
    evaluator_version: Option<String>,
}

const FIELDS: &[&str] = &[
    "name",
    "value_type",
    "numeric_value",
    "boolean_value",
    "categorical_value",
    "explanation",
    "metadata",
    "subject_type",
    "subject_id",
    "trace_id",
    "source",
    "evaluator_name",
    "evaluator_version",
];

pub(super) fn invalid(message: impl Into<String>) -> EvalError {
    EvalError::Invalid(message.into())
}

fn check_keys(obj: &Map<String, Value>, extra: &str) -> Result<(), EvalError> {
    match obj
        .keys()
        .find(|k| k.as_str() != extra && !FIELDS.contains(&k.as_str()))
    {
        Some(k) => Err(invalid(format!("unknown field `{k}`"))),
        None => Ok(()),
    }
}

pub(super) fn opt_str(obj: &Map<String, Value>, key: &str) -> Result<Option<String>, EvalError> {
    match obj.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(s)) => Ok(Some(s.clone())),
        Some(_) => Err(invalid(format!("`{key}` must be a string"))),
    }
}

pub(super) fn req_str(obj: &Map<String, Value>, key: &str) -> Result<String, EvalError> {
    match opt_str(obj, key)? {
        Some(s) if !s.is_empty() => Ok(s),
        _ => Err(invalid(format!("`{key}` is required"))),
    }
}

pub(super) fn one_of(key: &str, value: String, allowed: &[&str]) -> Result<String, EvalError> {
    if allowed.contains(&value.as_str()) {
        Ok(value)
    } else {
        Err(invalid(format!(
            "`{key}` must be one of {}",
            allowed.join(", ")
        )))
    }
}

pub(crate) fn score_id(id: &str) -> Result<String, EvalError> {
    if id.is_empty() || id.len() > MAX_ID_LEN || id.chars().any(char::is_control) {
        return Err(invalid(format!(
            "`score_id` must be 1-{MAX_ID_LEN} bytes without control characters"
        )));
    }
    Ok(id.to_string())
}

impl Content {
    fn parse(obj: &Map<String, Value>) -> Result<Self, EvalError> {
        let value_type = one_of(
            "value_type",
            req_str(obj, "value_type")?,
            &["NUMERIC", "BOOLEAN", "CATEGORICAL"],
        )?;
        let numeric_value = match obj.get("numeric_value") {
            None | Some(Value::Null) => None,
            Some(Value::Number(n)) => match n.as_f64() {
                Some(f) if f.is_finite() => Some(f),
                _ => return Err(invalid("`numeric_value` must be a finite number")),
            },
            Some(_) => return Err(invalid("`numeric_value` must be a number")),
        };
        let boolean_value = match obj.get("boolean_value") {
            None | Some(Value::Null) => None,
            Some(Value::Bool(b)) => Some(*b),
            Some(_) => return Err(invalid("`boolean_value` must be a boolean")),
        };
        let categorical_value = opt_str(obj, "categorical_value")?;
        let set = [
            ("NUMERIC", numeric_value.is_some()),
            ("BOOLEAN", boolean_value.is_some()),
            ("CATEGORICAL", categorical_value.is_some()),
        ];
        if set.iter().any(|&(t, present)| present != (t == value_type)) {
            return Err(invalid(format!(
                "value_type {value_type} needs exactly its own value field set"
            )));
        }
        let subject_type = one_of(
            "subject_type",
            req_str(obj, "subject_type")?,
            &["TRACE", "SPAN", "EXPERIMENT_RESULT", "EXPERIMENT_RUN"],
        )?;
        let subject_id = req_str(obj, "subject_id")?;
        let trace_id = match (subject_type.as_str(), opt_str(obj, "trace_id")?) {
            ("TRACE", None) => Some(subject_id.clone()),
            ("TRACE", Some(t)) if t == subject_id => Some(t),
            ("TRACE", Some(_)) => {
                return Err(invalid("`trace_id` must equal `subject_id` for a TRACE"))
            }
            (_, Some(t)) if !t.is_empty() => Some(t),
            ("EXPERIMENT_RESULT" | "EXPERIMENT_RUN", None) => None,
            ("SPAN", _) => return Err(invalid("`trace_id` is required for a SPAN")),
            _ => return Err(invalid("`trace_id` must not be empty")),
        };
        Ok(Self {
            name: req_str(obj, "name")?,
            value_type,
            numeric_value,
            boolean_value,
            categorical_value,
            explanation: opt_str(obj, "explanation")?,
            metadata: match obj.get("metadata") {
                None | Some(Value::Null) => None,
                Some(v) => Some(evals::canonical_json(v)),
            },
            subject_type,
            subject_id,
            trace_id,
            source: one_of(
                "source",
                req_str(obj, "source")?,
                &["APPLICATION", "HUMAN", "EVALUATOR"],
            )?,
            evaluator_name: opt_str(obj, "evaluator_name")?,
            evaluator_version: opt_str(obj, "evaluator_version")?,
        })
    }

    fn hash(&self) -> String {
        evals::content_hash(&serde_json::json!({
            "name": self.name,
            "value_type": self.value_type,
            "numeric_value": self.numeric_value,
            "boolean_value": self.boolean_value,
            "categorical_value": self.categorical_value,
            "explanation": self.explanation,
            "metadata": self.metadata,
            "subject_type": self.subject_type,
            "subject_id": self.subject_id,
            "trace_id": self.trace_id,
            "source": self.source,
            "evaluator_name": self.evaluator_name,
            "evaluator_version": self.evaluator_version,
        }))
    }
}

/// A `POST /api/v1/scores` item: the content plus an optional client `score_id`.
pub(crate) fn parse_create(value: &Value) -> Result<(Option<String>, Content), EvalError> {
    let obj = value
        .as_object()
        .ok_or_else(|| invalid("each score must be an object"))?;
    check_keys(obj, "score_id")?;
    let id = match opt_str(obj, "score_id")? {
        Some(id) => Some(score_id(&id)?),
        None => None,
    };
    Ok((id, Content::parse(obj)?))
}

/// A `PATCH` body: `if_revision` plus the full replacement content.
pub(crate) fn parse_update(value: &Value) -> Result<(i64, Content), EvalError> {
    let obj = value
        .as_object()
        .ok_or_else(|| invalid("the body must be an object"))?;
    check_keys(obj, "if_revision")?;
    let if_revision = match obj.get("if_revision").and_then(Value::as_i64) {
        Some(r) if (1..i64::MAX).contains(&r) => r,
        _ => return Err(invalid("`if_revision` is required: a revision >= 1")),
    };
    Ok((if_revision, Content::parse(obj)?))
}

struct Row {
    score_id: String,
    /// None on a DELETE, which has no read and so no content; its content columns are null.
    content: Option<Content>,
    op: &'static str,
    revision: i64,
    written_at: i64,
}

#[cfg(test)]
pub(super) type BeforeCommit = Box<dyn FnOnce() -> futures::future::BoxFuture<'static, ()> + Send>;

pub(crate) struct EvalStore {
    pub(super) catalog: Arc<dyn Catalog>,
    scores: TableIdent,
    pub(super) datasets: TableIdent,
    pub(super) items: TableIdent,
    pub(super) versions: TableIdent,
    pub(super) experiments: TableIdent,
    /// One per table: serialises this process's commits to it, so it does not spend its
    /// retries conflicting with itself.
    lock: tokio::sync::Mutex<()>,
    pub(super) datasets_lock: tokio::sync::Mutex<()>,
    pub(super) items_lock: tokio::sync::Mutex<()>,
    pub(super) versions_lock: tokio::sync::Mutex<()>,
    pub(super) experiments_lock: tokio::sync::Mutex<()>,
    pub(super) clock: Clock,
    /// The tables that opened at start; a write to another one gets `503`.
    available: Vec<&'static str>,
    #[cfg(test)]
    pub(super) before_commit: std::sync::Mutex<Option<BeforeCommit>>,
}

pub(super) fn system_clock() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_micros() as i64)
        .unwrap_or(0)
}

impl EvalStore {
    pub(crate) fn new(catalog: Arc<dyn Catalog>, namespace: NamespaceIdent) -> Self {
        let ident = |name: &str| TableIdent::new(namespace.clone(), name.to_string());
        Self {
            catalog,
            scores: ident(evals::SCORES),
            datasets: ident(evals::DATASETS),
            items: ident(evals::DATASET_ITEMS),
            versions: ident(evals::DATASET_VERSIONS),
            experiments: ident(evals::EXPERIMENTS),
            lock: tokio::sync::Mutex::new(()),
            datasets_lock: tokio::sync::Mutex::new(()),
            items_lock: tokio::sync::Mutex::new(()),
            versions_lock: tokio::sync::Mutex::new(()),
            experiments_lock: tokio::sync::Mutex::new(()),
            clock: Arc::new(system_clock),
            available: evals::EVAL_TABLES.iter().map(|(t, _)| *t).collect(),
            #[cfg(test)]
            before_commit: std::sync::Mutex::new(None),
        }
    }

    pub(crate) fn with_available(mut self, available: Vec<&'static str>) -> Self {
        self.available = available;
        self
    }

    /// Loads one of this store's tables, if it opened at start.
    pub(super) async fn load_table(&self, ident: &TableIdent) -> Result<Table, EvalError> {
        if !self.available.contains(&ident.name()) {
            return Err(EvalError::Busy(format!(
                "eval table {} is unavailable; see the writer's start-up log",
                ident.name()
            )));
        }
        self.catalog
            .load_table(ident)
            .await
            .map_err(|e| EvalError::Busy(format!("load {ident}: {e}")))
    }

    #[cfg(test)]
    pub(crate) fn with_clock(mut self, clock: Clock) -> Self {
        self.clock = clock;
        self
    }

    /// Runs `hook` once, after the next update's precondition check and before its commit.
    #[cfg(test)]
    pub(crate) fn before_next_commit(&self, hook: BeforeCommit) {
        *self.before_commit.lock().unwrap() = Some(hook);
    }

    async fn load(&self) -> Result<Table, EvalError> {
        self.load_table(&self.scores).await
    }

    /// The writer's resolution of one score: its revision, `None` if deleted or never created.
    #[cfg(test)]
    pub(crate) async fn resolved(&self, score_id: &str) -> Result<Option<i64>, EvalError> {
        let state = current(&self.load().await?, score_id).await?;
        Ok(state.revision.filter(|_| !state.deleted))
    }

    /// Appends one `CREATE` row per item with no read; returns the score ids in request order.
    pub(crate) async fn create(
        &self,
        items: Vec<(Option<String>, Content)>,
    ) -> Result<Vec<String>, EvalError> {
        let written_at = (self.clock)();
        let mut seen = std::collections::HashSet::new();
        let mut rows = Vec::with_capacity(items.len());
        for (id, content) in items {
            let score_id = id.unwrap_or_else(uuid7);
            if !seen.insert(score_id.clone()) {
                return Err(invalid(format!("score_id {score_id} appears twice")));
            }
            rows.push(Row {
                score_id,
                content: Some(content),
                op: "CREATE",
                revision: 1,
                written_at,
            });
        }
        let ids = rows.iter().map(|r| r.score_id.clone()).collect();
        self.append_unconditional(&rows).await?;
        Ok(ids)
    }

    /// Appends a `DELETE` row with no read; a delete is terminal, so it needs no precondition.
    pub(crate) async fn delete(&self, score_id: &str) -> Result<(), EvalError> {
        let row = Row {
            score_id: score_id.to_string(),
            content: None,
            op: "DELETE",
            revision: 0,
            written_at: (self.clock)(),
        };
        self.append_unconditional(std::slice::from_ref(&row)).await
    }

    async fn append_unconditional(&self, rows: &[Row]) -> Result<(), EvalError> {
        let first = self.load().await?;
        let file = write_file(&first, rows).await?;
        let _serial = self.lock.lock().await;
        let mut table = first.clone();
        let mut last = String::new();
        for _ in 0..ATTEMPTS {
            match cas::append(&self.catalog, &table, file.clone(), false).await {
                Ok(_) => return Ok(()),
                Err(Failure::Conflict) => last = "conflict".into(),
                Err(Failure::Absent(e) | Failure::Unknown(e)) => last = e,
            }
            // An earlier attempt may have landed after its own check; a retry would then
            // fail as a duplicate file and report a committed write as 503.
            if cas::landed_since(&self.catalog, &first, &file).await {
                return Ok(());
            }
            table = self.load().await?;
        }
        Err(EvalError::Busy(format!("commit did not land: {last}")))
    }

    /// Appends an `UPDATE` at `if_revision + 1` if the score's current revision is `if_revision`.
    pub(crate) async fn update(
        &self,
        score_id: &str,
        if_revision: i64,
        content: Content,
    ) -> Result<i64, EvalError> {
        let revision = if_revision + 1;
        let hash = content.hash();
        let row = Row {
            score_id: score_id.to_string(),
            content: Some(content),
            op: "UPDATE",
            revision,
            written_at: (self.clock)(),
        };
        let _serial = self.lock.lock().await;
        let deadline = Instant::now() + CONFLICT_BUDGET;
        let mut file: Option<DataFile> = None;
        let mut failures = 0;
        loop {
            let table = self.load().await?;
            let current = current(&table, score_id).await?;
            if current.deleted {
                return Err(EvalError::Conflict {
                    message: format!("score {score_id} is deleted"),
                    current_revision: current.revision,
                });
            }
            let Some(at) = current.revision else {
                return Err(EvalError::NotFound(format!("no score {score_id}")));
            };
            if at == revision && current.hash.as_deref() == Some(hash.as_str()) {
                return Ok(revision);
            }
            if at != if_revision {
                return Err(EvalError::Conflict {
                    message: format!("score {score_id} is at revision {at}, not {if_revision}"),
                    current_revision: Some(at),
                });
            }
            // Rows unchanged across retries, so one file serves every attempt (design §11).
            let data = match &file {
                Some(f) => f.clone(),
                None => file
                    .insert(write_file(&table, std::slice::from_ref(&row)).await?)
                    .clone(),
            };
            #[cfg(test)]
            {
                let hook = self.before_commit.lock().unwrap().take();
                if let Some(hook) = hook {
                    hook().await;
                }
            }
            match cas::append(&self.catalog, &table, data, true).await {
                Ok(_) => return Ok(revision),
                Err(Failure::Conflict) if Instant::now() < deadline => continue,
                Err(Failure::Conflict) => {
                    return Err(EvalError::Busy(format!(
                        "score {score_id}: the table kept moving for {CONFLICT_BUDGET:?}"
                    )))
                }
                Err(Failure::Absent(e) | Failure::Unknown(e)) => {
                    failures += 1;
                    if failures >= ATTEMPTS {
                        return Err(EvalError::Busy(format!("commit did not land: {e}")));
                    }
                }
            }
        }
    }
}

#[derive(Debug, Default)]
struct Current {
    deleted: bool,
    /// None when no `CREATE` is visible.
    revision: Option<i64>,
    /// `content_hash` of the highest-revision `UPDATE`.
    hash: Option<String>,
}

/// One score's state at the table's snapshot: deleted, else highest `UPDATE`, else revision 1.
async fn current(table: &Table, score_id: &str) -> Result<Current, EvalError> {
    use futures::TryStreamExt;
    let read = |e: iceberg::Error| EvalError::Busy(format!("read score {score_id}: {e}"));
    let scan = table
        .scan()
        .select(["score_id", "op", "revision", "content_hash"])
        .with_filter(Reference::new("score_id").equal_to(Datum::string(score_id)))
        .build()
        .map_err(read)?;
    let mut batches = scan.to_arrow().await.map_err(read)?;
    let mut created = false;
    let mut state = Current::default();
    let mut top: Option<(i64, String)> = None;
    while let Some(batch) = batches.try_next().await.map_err(read)? {
        let ids = strings(&batch, "score_id")?;
        let ops = strings(&batch, "op")?;
        let hashes = strings(&batch, "content_hash")?;
        let revisions = batch
            .column_by_name("revision")
            .and_then(|c| c.as_any().downcast_ref::<Int64Array>().cloned())
            .ok_or_else(|| EvalError::Internal("revision column is not int64".into()))?;
        for i in 0..batch.num_rows() {
            // The scan filter may only prune files; rows are filtered here.
            if ids.value(i) != score_id {
                continue;
            }
            match ops.value(i) {
                "CREATE" => created = true,
                "DELETE" => state.deleted = true,
                "UPDATE" => {
                    let r = revisions.value(i);
                    if top.as_ref().is_none_or(|(t, _)| r > *t) {
                        top = Some((r, hashes.value(i).to_string()));
                    }
                }
                other => {
                    return Err(EvalError::Internal(format!(
                        "score {score_id} has a row with op {other}"
                    )))
                }
            }
        }
    }
    if created {
        state.revision = Some(top.as_ref().map_or(1, |(r, _)| *r));
        state.hash = top.map(|(_, h)| h);
    } else if state.deleted {
        state.revision = None;
    }
    Ok(state)
}

pub(super) fn strings(batch: &RecordBatch, name: &str) -> Result<StringArray, EvalError> {
    let column = batch
        .column_by_name(name)
        .ok_or_else(|| EvalError::Internal(format!("scan returned no {name}")))?;
    let column = arrow::compute::cast(column, &DataType::Utf8)
        .map_err(|e| EvalError::Internal(format!("{name}: {e}")))?;
    Ok(column
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("cast to Utf8")
        .clone())
}

fn batch(table: &Table, rows: &[Row]) -> Result<RecordBatch, EvalError> {
    let schema = Arc::new(
        iceberg::arrow::schema_to_arrow_schema(table.metadata().current_schema())
            .map_err(|e| EvalError::Internal(format!("arrow schema: {e}")))?,
    );
    let text = |f: &dyn Fn(&Row) -> Option<String>| -> ArrayRef {
        Arc::new(rows.iter().map(f).collect::<StringArray>())
    };
    let req = |f: fn(&Content) -> &String| move |r: &Row| r.content.as_ref().map(|c| f(c).clone());
    let opt = |f: fn(&Content) -> &Option<String>| {
        move |r: &Row| r.content.as_ref().and_then(|c| f(c).clone())
    };
    let mut columns: Vec<ArrayRef> = Vec::new();
    for (field, &(name, ty, _)) in schema.fields().iter().zip(evals::scores_columns()) {
        let column: ArrayRef = match name {
            "score_id" => text(&|r| Some(r.score_id.clone())),
            "name" => text(&req(|c| &c.name)),
            "value_type" => text(&req(|c| &c.value_type)),
            "numeric_value" => Arc::new(
                rows.iter()
                    .map(|r| r.content.as_ref().and_then(|c| c.numeric_value))
                    .collect::<Float64Array>(),
            ),
            "boolean_value" => Arc::new(
                rows.iter()
                    .map(|r| r.content.as_ref().and_then(|c| c.boolean_value))
                    .collect::<BooleanArray>(),
            ),
            "categorical_value" => text(&opt(|c| &c.categorical_value)),
            "explanation" => text(&opt(|c| &c.explanation)),
            "metadata" => text(&opt(|c| &c.metadata)),
            "subject_type" => text(&req(|c| &c.subject_type)),
            "subject_id" => text(&req(|c| &c.subject_id)),
            "trace_id" => text(&opt(|c| &c.trace_id)),
            "source" => text(&req(|c| &c.source)),
            "evaluator_name" => text(&opt(|c| &c.evaluator_name)),
            "evaluator_version" => text(&opt(|c| &c.evaluator_version)),
            "op" => text(&|r| Some(r.op.to_string())),
            "revision" => Arc::new(rows.iter().map(|r| r.revision).collect::<Int64Array>()),
            "content_hash" => text(&|r| {
                Some(
                    r.content
                        .as_ref()
                        .map_or_else(|| evals::content_hash(&Value::Null), Content::hash),
                )
            }),
            "written_at" => {
                let DataType::Timestamp(_, tz) = field.data_type() else {
                    return Err(EvalError::Internal("written_at is not a timestamp".into()));
                };
                Arc::new(
                    TimestampMicrosecondArray::from(
                        rows.iter().map(|r| r.written_at).collect::<Vec<_>>(),
                    )
                    .with_timezone_opt(tz.clone()),
                )
            }
            other => {
                return Err(EvalError::Internal(format!(
                    "no writer for column {other} ({ty:?})"
                )))
            }
        };
        columns.push(column);
    }
    RecordBatch::try_new(schema, columns)
        .map_err(|e| EvalError::Internal(format!("score batch: {e}")))
}

/// Writes the rows as one Parquet file under the table's data path; not yet committed.
async fn write_file(table: &Table, rows: &[Row]) -> Result<DataFile, EvalError> {
    let batch = batch(table, rows)?;
    let fail = |e: iceberg::Error| EvalError::Busy(format!("write score file: {e}"));
    let location = DefaultLocationGenerator::new(table.metadata()).map_err(fail)?;
    let path = location.generate_location(None, &format!("{}.parquet", uuid7()));
    let output = table.file_io().new_output(&path).map_err(fail)?;
    let mut writer = ParquetWriterBuilder::new(
        parquet::file::properties::WriterProperties::default(),
        table.metadata().current_schema().clone(),
    )
    .build(output)
    .await
    .map_err(fail)?;
    writer.write(&batch).await.map_err(fail)?;
    let mut files = writer.close().await.map_err(fail)?;
    let mut file = files
        .pop()
        .filter(|_| files.is_empty())
        .ok_or_else(|| EvalError::Internal("expected one score file".into()))?;
    file.content(DataContentType::Data)
        .partition(Struct::empty())
        .partition_spec_id(table.metadata().default_partition_spec().spec_id());
    file.build()
        .map_err(|e| EvalError::Internal(format!("score data file: {e}")))
}

/// A UUIDv7: millisecond time, then random bits; ids sort by creation time.
pub(crate) fn uuid7() -> String {
    use std::hash::{BuildHasher, Hasher};
    static SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let random = |salt: u64| {
        let mut h = std::collections::hash_map::RandomState::new().build_hasher();
        h.write_u64(SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed) ^ salt);
        h.finish()
    };
    let ms = (system_clock() / 1000) as u64;
    let hi = (ms << 16) | 0x7000 | (random(0) & 0x0fff);
    let lo = (random(1) & 0x3fff_ffff_ffff_ffff) | 0x8000_0000_0000_0000;
    format!(
        "{:08x}-{:04x}-{:04x}-{:04x}-{:012x}",
        hi >> 32,
        (hi >> 16) & 0xffff,
        hi & 0xffff,
        lo >> 48,
        lo & 0xffff_ffff_ffff
    )
}

#[cfg(test)]
pub(super) mod tests {
    use super::*;
    use crate::writer::evals::table::tests::{scratch, sql_config};
    use serde_json::json;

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

    async fn fixture(tag: &str) -> Fixture {
        let dir = scratch(tag);
        let cfg = sql_config(&dir, "db");
        let a = crate::writer::evals::table::open_all(&cfg).await.unwrap();
        Fixture { dir, cfg, a }
    }

    impl Fixture {
        /// A second writer process: its own catalog connection and its own lock.
        async fn other(&self, clock: Option<Clock>) -> Arc<EvalStore> {
            let catalog = crate::common::catalog::catalog_from_config(&self.cfg)
                .await
                .unwrap();
            let store = EvalStore::new(catalog, self.a.scores.namespace().clone());
            Arc::new(match clock {
                Some(c) => store.with_clock(c),
                None => store,
            })
        }

        /// (score_id, op, revision, content_hash, written_at) for every row, sorted.
        async fn rows(&self) -> Vec<(String, String, i64, String, i64)> {
            use futures::TryStreamExt;
            let table = self.a.load().await.unwrap();
            let mut out = Vec::new();
            let batches: Vec<RecordBatch> = table
                .scan()
                .build()
                .unwrap()
                .to_arrow()
                .await
                .unwrap()
                .try_collect()
                .await
                .unwrap();
            for b in batches {
                let ids = strings(&b, "score_id").unwrap();
                let ops = strings(&b, "op").unwrap();
                let hashes = strings(&b, "content_hash").unwrap();
                let revs = b.column_by_name("revision").unwrap();
                let revs = revs.as_any().downcast_ref::<Int64Array>().unwrap();
                let at = b.column_by_name("written_at").unwrap();
                let at = at
                    .as_any()
                    .downcast_ref::<TimestampMicrosecondArray>()
                    .unwrap();
                for i in 0..b.num_rows() {
                    out.push((
                        ids.value(i).to_string(),
                        ops.value(i).to_string(),
                        revs.value(i),
                        hashes.value(i).to_string(),
                        at.value(i),
                    ));
                }
            }
            out.sort();
            out
        }
    }

    fn score(value: f64) -> Content {
        let v = json!({
            "name": "helpfulness", "value_type": "NUMERIC", "numeric_value": value,
            "subject_type": "SPAN", "subject_id": "s1", "trace_id": "t1",
            "source": "EVALUATOR", "metadata": {"b": 1, "a": [1, 2]},
        });
        parse_create(&v).unwrap().1
    }

    async fn created(store: &EvalStore, id: &str) {
        store
            .create(vec![(Some(id.to_string()), score(0.5))])
            .await
            .unwrap();
    }

    fn fixed(at: i64) -> Clock {
        Arc::new(move || at)
    }

    #[tokio::test]
    async fn creates_append_one_row_each_without_a_read() {
        let f = fixture("scores-create").await;
        let ids =
            f.a.create(vec![
                (Some("x".into()), score(0.1)),
                (None, score(0.2)),
                (Some("z".into()), score(0.3)),
            ])
            .await
            .unwrap();
        assert_eq!(ids[0], "x");
        assert_eq!(ids[1].len(), 36, "{}", ids[1]);
        let rows = f.rows().await;
        assert_eq!(rows.len(), 3);
        assert!(rows.iter().all(|r| r.1 == "CREATE" && r.2 == 1));
        let dup =
            f.a.create(vec![
                (Some("x".into()), score(1.0)),
                (Some("x".into()), score(1.0)),
            ])
            .await;
        assert!(matches!(dup, Err(EvalError::Invalid(_))), "{dup:?}");
    }

    /// Commits the first append but reports a timeout, and serves the pre-commit table to
    /// the next load, as a lagging catalog would.
    #[derive(Debug)]
    pub(in crate::writer::evals) struct LandsLate {
        inner: Arc<dyn Catalog>,
        stale: std::sync::Mutex<Option<Table>>,
        failed: std::sync::atomic::AtomicBool,
    }

    impl LandsLate {
        pub(in crate::writer::evals) fn new(inner: Arc<dyn Catalog>) -> Arc<Self> {
            Arc::new(Self {
                inner,
                stale: std::sync::Mutex::new(None),
                failed: false.into(),
            })
        }
    }

    #[async_trait::async_trait]
    impl Catalog for LandsLate {
        async fn load_table(&self, t: &TableIdent) -> iceberg::Result<Table> {
            if let Some(stale) = self.stale.lock().unwrap().take() {
                return Ok(stale);
            }
            self.inner.load_table(t).await
        }
        async fn update_table(&self, commit: iceberg::TableCommit) -> iceberg::Result<Table> {
            if self.failed.swap(true, std::sync::atomic::Ordering::SeqCst) {
                return self.inner.update_table(commit).await;
            }
            let before = self.inner.load_table(commit.identifier()).await?;
            self.inner.update_table(commit).await?;
            *self.stale.lock().unwrap() = Some(before);
            Err(iceberg::Error::new(
                iceberg::ErrorKind::Unexpected,
                "commit timed out",
            ))
        }
        async fn list_namespaces(
            &self,
            p: Option<&iceberg::NamespaceIdent>,
        ) -> iceberg::Result<Vec<iceberg::NamespaceIdent>> {
            self.inner.list_namespaces(p).await
        }
        async fn create_namespace(
            &self,
            n: &iceberg::NamespaceIdent,
            p: std::collections::HashMap<String, String>,
        ) -> iceberg::Result<iceberg::Namespace> {
            self.inner.create_namespace(n, p).await
        }
        async fn get_namespace(
            &self,
            n: &iceberg::NamespaceIdent,
        ) -> iceberg::Result<iceberg::Namespace> {
            self.inner.get_namespace(n).await
        }
        async fn namespace_exists(&self, n: &iceberg::NamespaceIdent) -> iceberg::Result<bool> {
            self.inner.namespace_exists(n).await
        }
        async fn update_namespace(
            &self,
            n: &iceberg::NamespaceIdent,
            p: std::collections::HashMap<String, String>,
        ) -> iceberg::Result<()> {
            self.inner.update_namespace(n, p).await
        }
        async fn drop_namespace(&self, n: &iceberg::NamespaceIdent) -> iceberg::Result<()> {
            self.inner.drop_namespace(n).await
        }
        async fn list_tables(
            &self,
            n: &iceberg::NamespaceIdent,
        ) -> iceberg::Result<Vec<TableIdent>> {
            self.inner.list_tables(n).await
        }
        async fn create_table(
            &self,
            n: &iceberg::NamespaceIdent,
            c: iceberg::TableCreation,
        ) -> iceberg::Result<Table> {
            self.inner.create_table(n, c).await
        }
        async fn drop_table(&self, t: &TableIdent) -> iceberg::Result<()> {
            self.inner.drop_table(t).await
        }
        async fn purge_table(&self, t: &TableIdent) -> iceberg::Result<()> {
            self.inner.purge_table(t).await
        }
        async fn table_exists(&self, t: &TableIdent) -> iceberg::Result<bool> {
            self.inner.table_exists(t).await
        }
        async fn rename_table(&self, s: &TableIdent, d: &TableIdent) -> iceberg::Result<()> {
            self.inner.rename_table(s, d).await
        }
        async fn register_table(&self, t: &TableIdent, m: String) -> iceberg::Result<Table> {
            self.inner.register_table(t, m).await
        }
    }

    #[tokio::test]
    async fn a_create_that_lands_after_its_own_check_is_acked_once() {
        let f = fixture("scores-late").await;
        let inner = crate::common::catalog::catalog_from_config(&f.cfg)
            .await
            .unwrap();
        let late = EvalStore::new(LandsLate::new(inner), f.a.scores.namespace().clone());
        let got = late.create(vec![(Some("x".into()), score(0.1))]).await;
        assert!(matches!(&got, Ok(ids) if ids == &["x"]), "{got:?}");
        let rows = f.rows().await;
        assert_eq!(rows.len(), 1, "{rows:?}");
    }

    #[tokio::test]
    async fn an_update_on_the_current_revision_appends_the_next_one() {
        let f = fixture("scores-update").await;
        created(&f.a, "s").await;
        assert_eq!(f.a.update("s", 1, score(0.9)).await, Ok(2));
        assert_eq!(f.a.update("s", 2, score(0.8)).await, Ok(3));
        let revs: Vec<_> = f.rows().await.into_iter().map(|r| (r.1, r.2)).collect();
        assert_eq!(
            revs,
            [
                ("CREATE".into(), 1),
                ("UPDATE".into(), 2),
                ("UPDATE".into(), 3)
            ]
        );
    }

    #[tokio::test]
    async fn a_stale_if_revision_gets_409_with_the_current_revision() {
        let f = fixture("scores-stale").await;
        created(&f.a, "s").await;
        f.a.update("s", 1, score(0.9)).await.unwrap();
        f.a.update("s", 2, score(0.8)).await.unwrap();
        let stale = f.a.update("s", 1, score(0.7)).await;
        assert!(
            matches!(
                stale,
                Err(EvalError::Conflict {
                    current_revision: Some(3),
                    ..
                })
            ),
            "{stale:?}"
        );
        assert_eq!(f.rows().await.len(), 3);
    }

    #[tokio::test]
    async fn a_retry_of_the_update_that_made_the_current_revision_writes_nothing() {
        let f = fixture("scores-retry").await;
        created(&f.a, "s").await;
        assert_eq!(f.a.update("s", 1, score(0.9)).await, Ok(2));
        assert_eq!(f.a.update("s", 1, score(0.9)).await, Ok(2));
        assert_eq!(f.rows().await.len(), 2);
        // Same if_revision, other content: not a retry.
        let other = f.a.update("s", 1, score(0.4)).await;
        assert!(
            matches!(other, Err(EvalError::Conflict { .. })),
            "{other:?}"
        );
    }

    #[tokio::test]
    async fn of_two_different_updates_from_one_base_exactly_one_gets_409() {
        let f = fixture("scores-race").await;
        let b = f.other(None).await;
        created(&f.a, "s").await;
        let rival = b.clone();
        f.a.before_next_commit(Box::new(move || {
            Box::pin(async move {
                assert_eq!(rival.update("s", 1, score(0.2)).await, Ok(2));
            })
        }));
        let lost = f.a.update("s", 1, score(0.9)).await;
        assert!(
            matches!(
                lost,
                Err(EvalError::Conflict {
                    current_revision: Some(2),
                    ..
                })
            ),
            "{lost:?}"
        );
        let updates: Vec<_> = f
            .rows()
            .await
            .into_iter()
            .filter(|r| r.1 == "UPDATE")
            .collect();
        assert_eq!(updates.len(), 1);
        assert_eq!(updates[0].3, score(0.2).hash());
    }

    #[tokio::test]
    async fn two_identical_racing_updates_both_succeed_with_one_row() {
        let f = fixture("scores-same").await;
        let b = f.other(None).await;
        created(&f.a, "s").await;
        let rival = b.clone();
        f.a.before_next_commit(Box::new(move || {
            Box::pin(async move {
                assert_eq!(rival.update("s", 1, score(0.9)).await, Ok(2));
            })
        }));
        assert_eq!(f.a.update("s", 1, score(0.9)).await, Ok(2));
        let updates = f
            .rows()
            .await
            .into_iter()
            .filter(|r| r.1 == "UPDATE")
            .count();
        assert_eq!(updates, 1);
    }

    #[tokio::test]
    async fn a_commit_by_another_score_between_read_and_commit_is_retried() {
        let f = fixture("scores-other").await;
        let b = f.other(None).await;
        created(&f.a, "s").await;
        let rival = b.clone();
        f.a.before_next_commit(Box::new(move || {
            Box::pin(async move { created(&rival, "unrelated").await })
        }));
        assert_eq!(f.a.update("s", 1, score(0.9)).await, Ok(2));
        assert_eq!(f.rows().await.len(), 3);
    }

    #[tokio::test]
    async fn a_patch_with_no_visible_create_gets_404() {
        let f = fixture("scores-404").await;
        let r = f.a.update("missing", 1, score(0.9)).await;
        assert!(matches!(r, Err(EvalError::NotFound(_))), "{r:?}");
        assert!(f.rows().await.is_empty());
    }

    #[tokio::test]
    async fn a_delete_needs_no_create_and_stays_terminal() {
        let f = fixture("scores-delete").await;
        f.a.delete("never").await.unwrap();
        created(&f.a, "s").await;
        f.a.delete("s").await.unwrap();
        f.a.delete("s").await.unwrap();
        let r = f.a.update("s", 1, score(0.9)).await;
        assert!(matches!(r, Err(EvalError::Conflict { .. })), "{r:?}");
        let table = f.a.load().await.unwrap();
        let batches: Vec<RecordBatch> = futures::TryStreamExt::try_collect(
            table.scan().build().unwrap().to_arrow().await.unwrap(),
        )
        .await
        .unwrap();
        for b in &batches {
            let ops = strings(b, "op").unwrap();
            for col in ["name", "value_type", "subject_type", "subject_id", "source"] {
                let c = b.column_by_name(col).unwrap();
                for i in 0..b.num_rows() {
                    assert_eq!(c.is_null(i), ops.value(i) == "DELETE", "{col} row {i}");
                }
            }
        }
        let ops: Vec<_> = f.rows().await.into_iter().map(|r| (r.0, r.1)).collect();
        assert_eq!(
            ops,
            [
                ("never".into(), "DELETE".into()),
                ("s".into(), "CREATE".into()),
                ("s".into(), "DELETE".into()),
                ("s".into(), "DELETE".into()),
            ]
        );
    }

    #[tokio::test]
    async fn a_delete_committed_before_the_patch_commit_makes_it_409() {
        let f = fixture("scores-del-race").await;
        let b = f.other(None).await;
        created(&f.a, "s").await;
        let rival = b.clone();
        f.a.before_next_commit(Box::new(move || {
            Box::pin(async move { rival.delete("s").await.unwrap() })
        }));
        let r = f.a.update("s", 1, score(0.9)).await;
        assert!(matches!(r, Err(EvalError::Conflict { .. })), "{r:?}");
        assert!(f.rows().await.iter().all(|r| r.1 != "UPDATE"));
    }

    #[tokio::test]
    async fn revisions_come_from_the_cas_whatever_the_writer_clocks_say() {
        let f = fixture("scores-clock").await;
        let ahead = f.other(Some(fixed(2_000_000))).await;
        let behind = f.other(Some(fixed(1_000_000))).await;
        created(&ahead, "s").await;
        ahead.update("s", 1, score(0.9)).await.unwrap();
        assert_eq!(behind.update("s", 2, score(0.1)).await, Ok(3));
        let rows = f.rows().await;
        let top = rows.iter().max_by_key(|r| r.2).unwrap();
        assert_eq!(
            (top.2, top.4, top.3.clone()),
            (3, 1_000_000, score(0.1).hash())
        );
        // Revision 3 is current although revision 2 carries the later clock.
        assert_eq!(ahead.update("s", 3, score(0.2)).await, Ok(4));
    }

    #[test]
    fn validation_rejects_malformed_scores() {
        let base = json!({
            "name": "n", "value_type": "BOOLEAN", "boolean_value": true,
            "subject_type": "TRACE", "subject_id": "t", "source": "HUMAN",
        });
        let (_, ok) = parse_create(&base).unwrap();
        assert_eq!(ok.trace_id.as_deref(), Some("t"));
        let bad = |patch: Value| {
            let mut v = base.clone();
            for (k, x) in patch.as_object().unwrap() {
                v[k] = x.clone();
            }
            parse_create(&v).unwrap_err()
        };
        bad(json!({"numeric_value": 1.0}));
        bad(json!({"boolean_value": null}));
        bad(json!({"value_type": "TEXT"}));
        bad(json!({"source": "BOT"}));
        bad(json!({"subject_type": "SPAN"}));
        bad(json!({"trace_id": "other"}));
        bad(json!({"op": "UPDATE"}));
        bad(json!({"score_id": ""}));
        assert!(parse_update(&json!({"if_revision": 0})).is_err());
        assert_eq!(
            Content::parse(base.as_object().unwrap()).unwrap().hash(),
            parse_create(&json!({
                "source": "HUMAN", "subject_id": "t", "subject_type": "TRACE",
                "boolean_value": true, "value_type": "BOOLEAN", "name": "n",
            }))
            .unwrap()
            .1
            .hash()
        );
    }

    #[test]
    fn uuid7_has_version_and_variant_bits_and_differs() {
        let (a, b) = (uuid7(), uuid7());
        assert_ne!(a, b);
        assert_eq!(&a[14..15], "7");
        assert!("89ab".contains(&a[19..20]), "{a}");
    }
}
