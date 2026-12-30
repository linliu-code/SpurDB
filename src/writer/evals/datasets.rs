// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

//! Dataset writes: datasets, their items, and published versions, each a CAS on one table.
//! Rules: design §3.1-3.3 and §4.2-4.3 (ENG-54836), summarised in
//! docs/storage-and-data-models.md#eval-tables.

use crate::common::evals::{self, Column};
use crate::writer::evals::rows::{self, Cas, Cell, Outcome, Row};
use crate::writer::evals::scores::{
    invalid, one_of, opt_str, req_str, uuid7, EvalError, EvalStore,
};
use serde_json::{json, Map, Value};
use std::collections::{BTreeMap, HashMap};

const MAX_ID_LEN: usize = 256;
pub(crate) const MAX_ITEMS: usize = 1000;

pub(crate) fn id(what: &str, id: &str) -> Result<String, EvalError> {
    if id.is_empty() || id.len() > MAX_ID_LEN || id.chars().any(char::is_control) {
        return Err(invalid(format!(
            "`{what}` must be 1-{MAX_ID_LEN} bytes without control characters"
        )));
    }
    Ok(id.to_string())
}

fn opt_id(obj: &Map<String, Value>, key: &str) -> Result<Option<String>, EvalError> {
    opt_str(obj, key)?.map(|v| id(key, &v)).transpose()
}

fn check_keys(obj: &Map<String, Value>, allowed: &[&str]) -> Result<(), EvalError> {
    match obj.keys().find(|k| !allowed.contains(&k.as_str())) {
        Some(k) => Err(invalid(format!("unknown field `{k}`"))),
        None => Ok(()),
    }
}

/// Omitted or `null` is None; any other value is kept as canonical JSON.
fn opt_json(obj: &Map<String, Value>, key: &str) -> Option<String> {
    match obj.get(key) {
        None | Some(Value::Null) => None,
        Some(v) => Some(evals::canonical_json(v)),
    }
}

/// Omitted is None; JSON `null` is the text `null` (design §3).
fn json_or_null(obj: &Map<String, Value>, key: &str) -> Option<String> {
    obj.get(key).map(evals::canonical_json)
}

fn if_revision(obj: &Map<String, Value>) -> Result<i64, EvalError> {
    match obj.get("if_revision").and_then(Value::as_i64) {
        Some(r) if (1..i64::MAX).contains(&r) => Ok(r),
        _ => Err(invalid("`if_revision` is required: a revision >= 1")),
    }
}

fn object(value: &Value) -> Result<&Map<String, Value>, EvalError> {
    value
        .as_object()
        .ok_or_else(|| invalid("the body must be an object"))
}

/// Every client-written dataset field; a PATCH replaces all of them.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct DatasetContent {
    name: String,
    description: Option<String>,
    metadata: Option<String>,
    input_schema: Option<String>,
    expected_output_schema: Option<String>,
    status: String,
}

const DATASET_FIELDS: &[&str] = &[
    "name",
    "description",
    "metadata",
    "input_schema",
    "expected_output_schema",
];

impl DatasetContent {
    fn parse(obj: &Map<String, Value>, status: String) -> Result<Self, EvalError> {
        let name = req_str(obj, "name")?;
        if name.len() > MAX_ID_LEN || name.chars().any(char::is_control) {
            return Err(invalid(format!(
                "`name` must be 1-{MAX_ID_LEN} bytes without control characters"
            )));
        }
        Ok(Self {
            name,
            description: opt_str(obj, "description")?,
            metadata: opt_json(obj, "metadata"),
            input_schema: opt_json(obj, "input_schema"),
            expected_output_schema: opt_json(obj, "expected_output_schema"),
            status,
        })
    }
}

/// A `POST /api/v1/datasets` body: the content plus an optional client `dataset_id`.
pub(crate) fn parse_dataset_create(
    value: &Value,
) -> Result<(Option<String>, DatasetContent), EvalError> {
    let obj = object(value)?;
    check_keys(obj, &[DATASET_FIELDS, &["dataset_id"]].concat())?;
    let dataset_id = match opt_str(obj, "dataset_id")? {
        Some(d) => Some(id("dataset_id", &d)?),
        None => None,
    };
    Ok((dataset_id, DatasetContent::parse(obj, "active".into())?))
}

/// A dataset `PATCH` body: `if_revision` plus the full replacement content and `status`.
pub(crate) fn parse_dataset_update(value: &Value) -> Result<(i64, DatasetContent), EvalError> {
    let obj = object(value)?;
    check_keys(obj, &[DATASET_FIELDS, &["if_revision", "status"]].concat())?;
    let status = one_of("status", req_str(obj, "status")?, &["active", "archived"])?;
    Ok((if_revision(obj)?, DatasetContent::parse(obj, status)?))
}

/// Every client-written item field, plus the status a write gives it.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct ItemContent {
    input: String,
    expected_output: Option<String>,
    metadata: Option<String>,
    status: String,
    source_trace_id: Option<String>,
    source_span_id: Option<String>,
    source_written_at: Option<i64>,
}

const ITEM_FIELDS: &[&str] = &[
    "input",
    "expected_output",
    "metadata",
    "source_trace_id",
    "source_span_id",
    "source_written_at",
];

impl ItemContent {
    fn parse(obj: &Map<String, Value>, status: String) -> Result<Self, EvalError> {
        let input = json_or_null(obj, "input").ok_or_else(|| invalid("`input` is required"))?;
        let source_written_at = match opt_str(obj, "source_written_at")? {
            None => None,
            Some(t) => Some(
                chrono::DateTime::parse_from_rfc3339(&t)
                    .map_err(|e| invalid(format!("`source_written_at` must be RFC 3339: {e}")))?
                    .timestamp_micros(),
            ),
        };
        Ok(Self {
            input,
            expected_output: json_or_null(obj, "expected_output"),
            metadata: json_or_null(obj, "metadata"),
            status,
            source_trace_id: opt_id(obj, "source_trace_id")?,
            source_span_id: opt_id(obj, "source_span_id")?,
            source_written_at,
        })
    }
}

/// A `POST .../items` item: the content plus an optional client `item_id`.
pub(crate) fn parse_item_create(value: &Value) -> Result<(Option<String>, ItemContent), EvalError> {
    let obj = value
        .as_object()
        .ok_or_else(|| invalid("each item must be an object"))?;
    check_keys(obj, &[ITEM_FIELDS, &["item_id"]].concat())?;
    let item_id = match opt_str(obj, "item_id")? {
        Some(i) => Some(id("item_id", &i)?),
        None => None,
    };
    Ok((item_id, ItemContent::parse(obj, "active".into())?))
}

/// An item `PATCH` body: `if_revision` plus the full replacement content and `status`.
pub(crate) fn parse_item_update(value: &Value) -> Result<(i64, ItemContent), EvalError> {
    let obj = object(value)?;
    check_keys(obj, &[ITEM_FIELDS, &["if_revision", "status"]].concat())?;
    let status = one_of("status", req_str(obj, "status")?, &["active", "archived"])?;
    Ok((if_revision(obj)?, ItemContent::parse(obj, status)?))
}

/// A publish body: optional `description` and `source` (design §7; stored, not verified).
pub(crate) fn parse_publish(value: &Value) -> Result<(Option<String>, Option<String>), EvalError> {
    let obj = object(value)?;
    check_keys(obj, &["description", "source"])?;
    Ok((opt_str(obj, "description")?, opt_json(obj, "source")))
}

/// Two identical inputs in one dataset are one item unless the client supplies ids (design §4.3).
fn derived_item_id(dataset_id: &str, input: &str) -> String {
    evals::content_hash(&json!([dataset_id, input]))
}

fn revision_id(dataset_id: &str, item_id: &str, revision: i64, c: &ItemContent) -> String {
    evals::content_hash(&json!({
        "dataset_id": dataset_id,
        "item_id": item_id,
        "revision": revision,
        "input": c.input,
        "expected_output": c.expected_output,
        "metadata": c.metadata,
        "status": c.status,
        "source_trace_id": c.source_trace_id,
        "source_span_id": c.source_span_id,
        "source_written_at": c.source_written_at,
    }))
}

struct DatasetRev {
    content: DatasetContent,
}

#[derive(Clone)]
struct ItemRev {
    revision_id: String,
    content: ItemContent,
}

/// (item_id, revision, revision_id), the identity of one item revision.
type Member = (String, i64, String);

fn cols(table: &str) -> &'static [Column] {
    evals::EVAL_TABLES
        .iter()
        .find(|(t, _)| *t == table)
        .map(|(_, c)| c())
        .expect("an eval table")
}

fn at(columns: &[Column], name: &str) -> usize {
    columns
        .iter()
        .position(|c| c.0 == name)
        .expect("a column of this table")
}

/// Every dataset's revisions, by `dataset_id`.
fn datasets_of(rows: Vec<Row>) -> Result<HashMap<String, BTreeMap<i64, DatasetRev>>, EvalError> {
    let c = cols(evals::DATASETS);
    let s = |r: &Row, n| rows::text(r, at(c, n));
    let mut out: HashMap<String, BTreeMap<i64, DatasetRev>> = HashMap::new();
    for r in rows {
        let revision = rows::int(&r, at(c, "revision")).unwrap_or(0);
        let content = DatasetContent {
            name: s(&r, "name").unwrap_or_default(),
            description: s(&r, "description"),
            metadata: s(&r, "metadata"),
            input_schema: s(&r, "input_schema"),
            expected_output_schema: s(&r, "expected_output_schema"),
            status: s(&r, "status").unwrap_or_default(),
        };
        let id = s(&r, "dataset_id").unwrap_or_default();
        if out
            .entry(id.clone())
            .or_default()
            .insert(revision, DatasetRev { content })
            .is_some()
        {
            return Err(EvalError::Internal(format!(
                "dataset {id} has two rows at revision {revision}"
            )));
        }
    }
    Ok(out)
}

/// One dataset's items, each with every revision.
fn items_of(rows: Vec<Row>) -> Result<HashMap<String, BTreeMap<i64, ItemRev>>, EvalError> {
    let c = cols(evals::DATASET_ITEMS);
    let s = |r: &Row, n| rows::text(r, at(c, n));
    let mut out: HashMap<String, BTreeMap<i64, ItemRev>> = HashMap::new();
    for r in rows {
        let rev = ItemRev {
            revision_id: s(&r, "revision_id").unwrap_or_default(),
            content: ItemContent {
                input: s(&r, "input").unwrap_or_default(),
                expected_output: s(&r, "expected_output"),
                metadata: s(&r, "metadata"),
                status: s(&r, "status").unwrap_or_default(),
                source_trace_id: s(&r, "source_trace_id"),
                source_span_id: s(&r, "source_span_id"),
                source_written_at: rows::int(&r, at(c, "source_written_at")),
            },
        };
        let item = s(&r, "item_id").unwrap_or_default();
        let revision = rows::int(&r, at(c, "revision")).unwrap_or(0);
        if out
            .entry(item.clone())
            .or_default()
            .insert(revision, rev)
            .is_some()
        {
            return Err(EvalError::Internal(format!(
                "item {item} has two rows at revision {revision}"
            )));
        }
    }
    Ok(out)
}

fn dataset_row(dataset_id: &str, revision: i64, c: &DatasetContent, written_at: i64) -> Row {
    rows::row(cols(evals::DATASETS), |name| match name {
        "dataset_id" => Cell::Str(Some(dataset_id.into())),
        "name" => Cell::Str(Some(c.name.clone())),
        "description" => Cell::Str(c.description.clone()),
        "metadata" => Cell::Str(c.metadata.clone()),
        "input_schema" => Cell::Str(c.input_schema.clone()),
        "expected_output_schema" => Cell::Str(c.expected_output_schema.clone()),
        "status" => Cell::Str(Some(c.status.clone())),
        "revision" => Cell::I64(Some(revision)),
        "written_at" => Cell::Ts(Some(written_at)),
        other => unreachable!("datasets has no column {other}"),
    })
}

fn item_row(
    dataset_id: &str,
    item_id: &str,
    revision: i64,
    revision_id: &str,
    c: &ItemContent,
    written_at: i64,
) -> Row {
    rows::row(cols(evals::DATASET_ITEMS), |name| match name {
        "dataset_id" => Cell::Str(Some(dataset_id.into())),
        "item_id" => Cell::Str(Some(item_id.into())),
        "revision" => Cell::I64(Some(revision)),
        "revision_id" => Cell::Str(Some(revision_id.into())),
        "input" => Cell::Str(Some(c.input.clone())),
        "expected_output" => Cell::Str(c.expected_output.clone()),
        "metadata" => Cell::Str(c.metadata.clone()),
        "status" => Cell::Str(Some(c.status.clone())),
        "source_trace_id" => Cell::Str(c.source_trace_id.clone()),
        "source_span_id" => Cell::Str(c.source_span_id.clone()),
        "source_written_at" => Cell::Ts(c.source_written_at),
        "written_at" => Cell::Ts(Some(written_at)),
        other => unreachable!("dataset_items has no column {other}"),
    })
}

fn version_row(
    dataset_id: &str,
    version: i64,
    member: Option<&Member>,
    header: (Option<String>, Option<String>),
    written_at: i64,
) -> Row {
    rows::row(cols(evals::DATASET_VERSIONS), |name| match name {
        "dataset_id" => Cell::Str(Some(dataset_id.into())),
        "version" => Cell::I64(Some(version)),
        "row_kind" => Cell::Str(Some(
            if member.is_some() { "member" } else { "header" }.into(),
        )),
        "item_id" => Cell::Str(member.map(|m| m.0.clone())),
        "item_revision" => Cell::I64(member.map(|m| m.1)),
        "item_revision_id" => Cell::Str(member.map(|m| m.2.clone())),
        "description" => Cell::Str(header.0.clone()),
        "source" => Cell::Str(header.1.clone()),
        "written_at" => Cell::Ts(Some(written_at)),
        other => unreachable!("dataset_versions has no column {other}"),
    })
}

fn conflict(message: String, current_revision: Option<i64>) -> EvalError {
    EvalError::Conflict {
        message,
        current_revision,
    }
}

fn latest<T>(revs: &BTreeMap<i64, T>) -> (i64, &T) {
    let (r, v) = revs.last_key_value().expect("a recorded revision");
    (*r, v)
}

impl EvalStore {
    /// Item and version writes need the dataset to exist and be active. Checked on every
    /// attempt, but not in the same commit: an archive that lands between this read and the
    /// write's commit does not stop that one write.
    pub(super) async fn active_dataset(&self, dataset_id: &str) -> Result<(), EvalError> {
        let table = self.load_table(&self.datasets).await?;
        let rows = rows::scan(
            &table,
            cols(evals::DATASETS),
            Some(("dataset_id", dataset_id)),
        )
        .await?;
        let all = datasets_of(rows)?;
        let Some(revs) = all.get(dataset_id) else {
            return Err(EvalError::NotFound(format!("no dataset {dataset_id}")));
        };
        let (revision, current) = latest(revs);
        if current.content.status != "active" {
            return Err(conflict(
                format!("dataset {dataset_id} is {}", current.content.status),
                Some(revision),
            ));
        }
        Ok(())
    }

    fn name_taken(
        all: &HashMap<String, BTreeMap<i64, DatasetRev>>,
        dataset_id: &str,
        c: &DatasetContent,
    ) -> Option<String> {
        if c.status != "active" {
            return None;
        }
        all.iter().find_map(|(other, revs)| {
            let (_, cur) = latest(revs);
            (other != dataset_id && cur.content.status == "active" && cur.content.name == c.name)
                .then(|| other.clone())
        })
    }

    /// Creates revision 1; a retry with the same content finds it and writes nothing.
    pub(crate) async fn create_dataset(
        &self,
        dataset_id: Option<String>,
        content: DatasetContent,
    ) -> Result<(String, i64), EvalError> {
        let given = dataset_id.is_some();
        let dataset_id = dataset_id.unwrap_or_else(uuid7);
        let written_at = (self.clock)();
        let _serial = self.datasets_lock.lock().await;
        let mut cas = Cas::new(self, &self.datasets, cols(evals::DATASETS));
        loop {
            let table = cas.load().await?;
            let all = datasets_of(rows::scan(&table, cols(evals::DATASETS), None).await?)?;
            if !given {
                // No client id: an active dataset created with this exact content is the retry.
                let retry = all.iter().find(|(_, revs)| {
                    revs.get(&1).is_some_and(|first| first.content == content)
                        && latest(revs).1.content.status == "active"
                });
                if let Some((id, _)) = retry {
                    return Ok((id.clone(), 1));
                }
            }
            if let Some(revs) = all.get(&dataset_id) {
                if revs.get(&1).is_some_and(|first| first.content == content) {
                    return Ok((dataset_id, 1));
                }
                return Err(conflict(
                    format!("dataset {dataset_id} already exists"),
                    Some(latest(revs).0),
                ));
            }
            if let Some(other) = Self::name_taken(&all, &dataset_id, &content) {
                return Err(conflict(
                    format!("dataset {other} is already named {}", content.name),
                    None,
                ));
            }
            let row = dataset_row(&dataset_id, 1, &content, written_at);
            if let Outcome::Committed = cas.commit(&table, vec![row]).await? {
                return Ok((dataset_id, 1));
            }
        }
    }

    /// Writes revision `if_revision + 1` if the dataset is at `if_revision`.
    pub(crate) async fn update_dataset(
        &self,
        dataset_id: &str,
        if_revision: i64,
        content: DatasetContent,
    ) -> Result<i64, EvalError> {
        let target = if_revision + 1;
        let written_at = (self.clock)();
        let _serial = self.datasets_lock.lock().await;
        let mut cas = Cas::new(self, &self.datasets, cols(evals::DATASETS));
        loop {
            let table = cas.load().await?;
            let all = datasets_of(rows::scan(&table, cols(evals::DATASETS), None).await?)?;
            let Some(revs) = all.get(dataset_id) else {
                return Err(EvalError::NotFound(format!("no dataset {dataset_id}")));
            };
            let (at, current) = latest(revs);
            if at == target && current.content == content {
                return Ok(target);
            }
            if at != if_revision {
                return Err(conflict(
                    format!("dataset {dataset_id} is at revision {at}, not {if_revision}"),
                    Some(at),
                ));
            }
            if let Some(other) = Self::name_taken(&all, dataset_id, &content) {
                return Err(conflict(
                    format!("dataset {other} is already named {}", content.name),
                    Some(at),
                ));
            }
            let row = dataset_row(dataset_id, target, &content, written_at);
            if let Outcome::Committed = cas.commit(&table, vec![row]).await? {
                return Ok(target);
            }
        }
    }

    /// One dataset's items, or only `item`, with every revision.
    async fn items(
        &self,
        table: &iceberg::table::Table,
        dataset_id: &str,
        item: Option<&str>,
    ) -> Result<HashMap<String, BTreeMap<i64, ItemRev>>, EvalError> {
        let c = cols(evals::DATASET_ITEMS);
        let key = match item {
            Some(item) => ("item_id", item),
            None => ("dataset_id", dataset_id),
        };
        let rows = rows::scan(table, c, Some(key))
            .await?
            .into_iter()
            .filter(|r| rows::text(r, at(c, "dataset_id")).as_deref() == Some(dataset_id))
            .collect();
        items_of(rows)
    }

    /// Adds items at revision 1, all or none. An item already created with the same content
    /// is a retry and is not written again; one with other content is a `409`.
    pub(crate) async fn add_items(
        &self,
        dataset_id: &str,
        items: Vec<(Option<String>, ItemContent)>,
    ) -> Result<Vec<Member>, EvalError> {
        let mut batch: Vec<(String, ItemContent, String)> = Vec::with_capacity(items.len());
        for (item_id, content) in items {
            let item_id = item_id.unwrap_or_else(|| derived_item_id(dataset_id, &content.input));
            let rid = revision_id(dataset_id, &item_id, 1, &content);
            match batch.iter().find(|(id, _, _)| *id == item_id) {
                Some((_, _, other)) if *other == rid => {}
                Some(_) => {
                    return Err(invalid(format!(
                        "item {item_id} appears twice with different content"
                    )))
                }
                None => batch.push((item_id, content, rid)),
            }
        }
        let written_at = (self.clock)();
        let _serial = self.items_lock.lock().await;
        let mut cas = Cas::new(self, &self.items, cols(evals::DATASET_ITEMS));
        loop {
            self.active_dataset(dataset_id).await?;
            let table = cas.load().await?;
            let existing = self.items(&table, dataset_id, None).await?;
            let mut new = Vec::new();
            for (item_id, content, rid) in &batch {
                match existing.get(item_id) {
                    Some(revs) if revs.get(&1).is_some_and(|r| r.revision_id == *rid) => {}
                    Some(revs) => {
                        return Err(conflict(
                            format!("item {item_id} already exists with other content"),
                            Some(latest(revs).0),
                        ))
                    }
                    None => new.push(item_row(dataset_id, item_id, 1, rid, content, written_at)),
                }
            }
            let out = batch
                .iter()
                .map(|(id, _, rid)| (id.clone(), 1, rid.clone()))
                .collect();
            if new.is_empty() {
                return Ok(out);
            }
            if let Outcome::Committed = cas.commit(&table, new).await? {
                return Ok(out);
            }
        }
    }

    /// Writes the item's next revision if it is at `if_revision`; `content: None` deletes it.
    async fn revise_item(
        &self,
        dataset_id: &str,
        item_id: &str,
        if_revision: i64,
        content: Option<ItemContent>,
    ) -> Result<Member, EvalError> {
        let target = if_revision + 1;
        let written_at = (self.clock)();
        let _serial = self.items_lock.lock().await;
        let mut cas = Cas::new(self, &self.items, cols(evals::DATASET_ITEMS));
        loop {
            self.active_dataset(dataset_id).await?;
            let table = cas.load().await?;
            let existing = self.items(&table, dataset_id, Some(item_id)).await?;
            let Some(revs) = existing.get(item_id) else {
                return Err(EvalError::NotFound(format!(
                    "no item {item_id} in dataset {dataset_id}"
                )));
            };
            let (at, current) = latest(revs);
            let next = match &content {
                Some(c) => c.clone(),
                None => ItemContent {
                    status: "deleted".into(),
                    ..current.content.clone()
                },
            };
            let rid = revision_id(dataset_id, item_id, target, &next);
            if at == target && current.revision_id == rid {
                return Ok((item_id.to_string(), target, rid));
            }
            if current.content.status == "deleted" {
                return Err(conflict(format!("item {item_id} is deleted"), Some(at)));
            }
            if at != if_revision {
                return Err(conflict(
                    format!("item {item_id} is at revision {at}, not {if_revision}"),
                    Some(at),
                ));
            }
            let row = item_row(dataset_id, item_id, target, &rid, &next, written_at);
            if let Outcome::Committed = cas.commit(&table, vec![row]).await? {
                return Ok((item_id.to_string(), target, rid));
            }
        }
    }

    pub(crate) async fn update_item(
        &self,
        dataset_id: &str,
        item_id: &str,
        if_revision: i64,
        content: ItemContent,
    ) -> Result<Member, EvalError> {
        self.revise_item(dataset_id, item_id, if_revision, Some(content))
            .await
    }

    /// A delete is a revision with status `deleted`; the item's content is kept on it.
    pub(crate) async fn delete_item(
        &self,
        dataset_id: &str,
        item_id: &str,
        if_revision: i64,
    ) -> Result<Member, EvalError> {
        self.revise_item(dataset_id, item_id, if_revision, None)
            .await
    }

    /// Publishes the active items' current revisions as the next version, header and members
    /// in one commit. If they equal the latest version's members, returns that version.
    pub(crate) async fn publish(
        &self,
        dataset_id: &str,
        description: Option<String>,
        source: Option<String>,
    ) -> Result<(i64, bool), EvalError> {
        let written_at = (self.clock)();
        let c = cols(evals::DATASET_VERSIONS);
        let _serial = self.versions_lock.lock().await;
        let mut cas = Cas::new(self, &self.versions, c);
        loop {
            self.active_dataset(dataset_id).await?;
            let table = cas.load().await?;
            let mut versions: BTreeMap<i64, Vec<Member>> = BTreeMap::new();
            for r in rows::scan(&table, c, Some(("dataset_id", dataset_id))).await? {
                let version = rows::int(&r, at(c, "version")).unwrap_or(0);
                let members = versions.entry(version).or_default();
                if rows::text(&r, at(c, "row_kind")).as_deref() == Some("member") {
                    members.push((
                        rows::text(&r, at(c, "item_id")).unwrap_or_default(),
                        rows::int(&r, at(c, "item_revision")).unwrap_or(0),
                        rows::text(&r, at(c, "item_revision_id")).unwrap_or_default(),
                    ));
                }
            }
            // Read after the versions snapshot: every member named here is already committed.
            let items = self
                .items(&self.load_table(&self.items).await?, dataset_id, None)
                .await?;
            let mut working: Vec<Member> = items
                .into_iter()
                .filter_map(|(id, revs)| {
                    let (r, cur) = latest(&revs);
                    (cur.content.status == "active").then(|| (id, r, cur.revision_id.clone()))
                })
                .collect();
            working.sort();
            let last = versions.last_key_value().map(|(v, m)| {
                let mut m = m.clone();
                m.sort();
                (*v, m)
            });
            if let Some((v, members)) = &last {
                if *members == working {
                    return Ok((*v, false));
                }
            }
            let version = last.map_or(1, |(v, _)| v + 1);
            let header = (description.clone(), source.clone());
            let mut out = vec![version_row(
                dataset_id,
                version,
                None,
                header.clone(),
                written_at,
            )];
            out.extend(
                working
                    .iter()
                    .map(|m| version_row(dataset_id, version, Some(m), (None, None), written_at)),
            );
            if let Outcome::Committed = cas.commit(&table, out).await? {
                return Ok((version, true));
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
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

    async fn fixture(tag: &str) -> Fixture {
        let dir = scratch(tag);
        let cfg = sql_config(&dir, "db");
        let a = crate::writer::evals::table::open_all(&cfg).await.unwrap();
        Fixture { dir, cfg, a }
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

        async fn rows(&self, table: &str) -> Vec<Row> {
            let ident = iceberg::TableIdent::new(
                iceberg::NamespaceIdent::new("db".into()),
                table.to_string(),
            );
            let t = self.a.load_table(&ident).await.unwrap();
            rows::scan(&t, cols(table), None).await.unwrap()
        }

        async fn dataset(&self, name: &str) -> String {
            let (id, _) = self
                .a
                .create_dataset(Some(name.into()), dataset(name))
                .await
                .unwrap();
            id
        }
    }

    fn dataset(name: &str) -> DatasetContent {
        parse_dataset_create(&json!({ "name": name, "metadata": {"b": 1, "a": 2} }))
            .unwrap()
            .1
    }

    fn item(input: Value) -> (Option<String>, ItemContent) {
        parse_item_create(&json!({ "input": input, "expected_output": null })).unwrap()
    }

    fn edit(input: Value) -> ItemContent {
        parse_item_update(&json!({ "if_revision": 1, "input": input, "status": "active" }))
            .unwrap()
            .1
    }

    #[tokio::test]
    async fn a_dataset_create_is_retry_safe_and_names_are_unique_among_active() {
        let f = fixture("ds-create").await;
        assert_eq!(
            f.a.create_dataset(Some("d1".into()), dataset("qa"))
                .await
                .unwrap(),
            ("d1".into(), 1)
        );
        assert_eq!(
            f.a.create_dataset(Some("d1".into()), dataset("qa"))
                .await
                .unwrap(),
            ("d1".into(), 1)
        );
        assert_eq!(f.rows(evals::DATASETS).await.len(), 1);
        let other = f.a.create_dataset(Some("d1".into()), dataset("qb")).await;
        assert!(
            matches!(
                other,
                Err(EvalError::Conflict {
                    current_revision: Some(1),
                    ..
                })
            ),
            "{other:?}"
        );
        let clash = f.a.create_dataset(Some("d2".into()), dataset("qa")).await;
        assert!(
            matches!(clash, Err(EvalError::Conflict { .. })),
            "{clash:?}"
        );
        let (_, archived) =
            parse_dataset_update(&json!({"if_revision": 1, "name": "qa", "status": "archived"}))
                .unwrap();
        assert_eq!(
            f.a.update_dataset("d1", 1, archived.clone()).await.unwrap(),
            2
        );
        assert_eq!(f.a.update_dataset("d1", 1, archived).await.unwrap(), 2);
        assert_eq!(f.rows(evals::DATASETS).await.len(), 2);
        f.a.create_dataset(Some("d2".into()), dataset("qa"))
            .await
            .unwrap();
        let stale = f.a.update_dataset("d1", 1, dataset("qa")).await;
        assert!(
            matches!(
                stale,
                Err(EvalError::Conflict {
                    current_revision: Some(2),
                    ..
                })
            ),
            "{stale:?}"
        );
        let revived = f.a.update_dataset("d1", 2, dataset("qa")).await;
        assert!(
            matches!(revived, Err(EvalError::Conflict { .. })),
            "name is taken: {revived:?}"
        );
        assert!(matches!(
            f.a.update_dataset("nope", 1, dataset("x")).await,
            Err(EvalError::NotFound(_))
        ));
    }

    #[tokio::test]
    async fn items_are_added_all_or_none_and_a_retry_writes_nothing() {
        let f = fixture("ds-items").await;
        let d = f.dataset("qa").await;
        let added =
            f.a.add_items(
                &d,
                vec![
                    item(json!({"q": 1})),
                    item(json!({"q": 2})),
                    item(json!({"q": 1})),
                ],
            )
            .await
            .unwrap();
        assert_eq!(added.len(), 2, "identical inputs without ids are one item");
        assert_eq!(f.rows(evals::DATASET_ITEMS).await.len(), 2);
        let again =
            f.a.add_items(&d, vec![item(json!({"q": 2}))])
                .await
                .unwrap();
        assert_eq!(again[0], added[1]);
        assert_eq!(f.rows(evals::DATASET_ITEMS).await.len(), 2);
        let mut changed = item(json!({"q": 3}));
        changed.0 = Some(added[0].0.clone());
        let r =
            f.a.add_items(&d, vec![item(json!({"q": 4})), changed])
                .await;
        assert!(
            matches!(
                r,
                Err(EvalError::Conflict {
                    current_revision: Some(1),
                    ..
                })
            ),
            "{r:?}"
        );
        assert_eq!(
            f.rows(evals::DATASET_ITEMS).await.len(),
            2,
            "a failed batch writes no rows"
        );
        let (_, a) = item(json!(1));
        let (_, b) = item(json!(2));
        let twice =
            f.a.add_items(&d, vec![(Some("x".into()), a), (Some("x".into()), b)])
                .await;
        assert!(matches!(twice, Err(EvalError::Invalid(_))), "{twice:?}");
        assert!(matches!(
            f.a.add_items("nope", vec![item(json!(1))]).await,
            Err(EvalError::NotFound(_))
        ));
    }

    #[tokio::test]
    async fn omitted_and_null_expected_output_differ() {
        let f = fixture("ds-null").await;
        let d = f.dataset("qa").await;
        let (_, omitted) = parse_item_create(&json!({ "input": 1 })).unwrap();
        let (_, null) = parse_item_create(&json!({ "input": 1, "expected_output": null })).unwrap();
        assert_ne!(omitted, null);
        f.a.add_items(
            &d,
            vec![(Some("a".into()), omitted), (Some("b".into()), null)],
        )
        .await
        .unwrap();
        let c = cols(evals::DATASET_ITEMS);
        let mut got: Vec<_> = f
            .rows(evals::DATASET_ITEMS)
            .await
            .iter()
            .map(|r| {
                (
                    rows::text(r, at(c, "item_id")),
                    rows::text(r, at(c, "expected_output")),
                )
            })
            .collect();
        got.sort();
        assert_eq!(
            got,
            vec![
                (Some("a".into()), None),
                (Some("b".into()), Some("null".into()))
            ]
        );
    }

    #[tokio::test]
    async fn an_item_edit_is_a_cas_on_its_revision() {
        let f = fixture("ds-edit").await;
        let d = f.dataset("qa").await;
        f.a.add_items(&d, vec![(Some("i".into()), item(json!(1)).1)])
            .await
            .unwrap();
        let (_, r2, rid) = f.a.update_item(&d, "i", 1, edit(json!(2))).await.unwrap();
        assert_eq!(r2, 2);
        let retry = f.a.update_item(&d, "i", 1, edit(json!(2))).await.unwrap();
        assert_eq!(retry, ("i".into(), 2, rid));
        assert_eq!(f.rows(evals::DATASET_ITEMS).await.len(), 2);
        let stale = f.a.update_item(&d, "i", 1, edit(json!(3))).await;
        assert!(
            matches!(
                stale,
                Err(EvalError::Conflict {
                    current_revision: Some(2),
                    ..
                })
            ),
            "{stale:?}"
        );
        assert!(matches!(
            f.a.update_item(&d, "none", 1, edit(json!(3))).await,
            Err(EvalError::NotFound(_))
        ));
    }

    #[tokio::test]
    async fn of_two_different_edits_from_one_revision_exactly_one_gets_409() {
        let f = fixture("ds-race").await;
        let d = f.dataset("qa").await;
        f.a.add_items(&d, vec![(Some("i".into()), item(json!(1)).1)])
            .await
            .unwrap();
        let b = f.other().await;
        let (b2, d2) = (b.clone(), d.clone());
        f.a.before_next_commit(Box::new(move || {
            Box::pin(async move {
                b2.update_item(&d2, "i", 1, edit(json!("b"))).await.unwrap();
            })
        }));
        let lost = f.a.update_item(&d, "i", 1, edit(json!("a"))).await;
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
        assert_eq!(f.rows(evals::DATASET_ITEMS).await.len(), 2);
    }

    #[tokio::test]
    async fn two_identical_racing_edits_both_succeed_with_one_row() {
        let f = fixture("ds-same").await;
        let d = f.dataset("qa").await;
        f.a.add_items(&d, vec![(Some("i".into()), item(json!(1)).1)])
            .await
            .unwrap();
        let b = f.other().await;
        let (b2, d2) = (b.clone(), d.clone());
        f.a.before_next_commit(Box::new(move || {
            Box::pin(async move {
                b2.update_item(&d2, "i", 1, edit(json!("same")))
                    .await
                    .unwrap();
            })
        }));
        f.a.update_item(&d, "i", 1, edit(json!("same")))
            .await
            .unwrap();
        assert_eq!(f.rows(evals::DATASET_ITEMS).await.len(), 2);
    }

    #[tokio::test]
    async fn a_delete_is_terminal_and_a_late_create_replay_does_not_revive_it() {
        let f = fixture("ds-delete").await;
        let d = f.dataset("qa").await;
        let create = || vec![(Some("i".into()), item(json!(1)).1)];
        f.a.add_items(&d, create()).await.unwrap();
        assert_eq!(f.a.delete_item(&d, "i", 1).await.unwrap().1, 2);
        assert_eq!(
            f.a.delete_item(&d, "i", 1).await.unwrap().1,
            2,
            "a retried delete succeeds"
        );
        f.a.add_items(&d, create()).await.unwrap();
        assert_eq!(f.rows(evals::DATASET_ITEMS).await.len(), 2);
        let edit = f.a.update_item(&d, "i", 2, edit(json!(5))).await;
        assert!(matches!(edit, Err(EvalError::Conflict { .. })), "{edit:?}");
        let c = cols(evals::DATASET_ITEMS);
        let rows = f.rows(evals::DATASET_ITEMS).await;
        let deleted = rows
            .iter()
            .find(|r| rows::int(r, at(c, "revision")) == Some(2))
            .unwrap();
        assert_eq!(
            rows::text(deleted, at(c, "status")).as_deref(),
            Some("deleted")
        );
        assert_eq!(rows::text(deleted, at(c, "input")).as_deref(), Some("1"));
    }

    #[tokio::test]
    async fn an_archived_dataset_takes_no_item_writes() {
        let f = fixture("ds-archived").await;
        let d = f.dataset("qa").await;
        let (_, archived) =
            parse_dataset_update(&json!({"if_revision": 1, "name": "qa", "status": "archived"}))
                .unwrap();
        f.a.update_dataset(&d, 1, archived).await.unwrap();
        let r = f.a.add_items(&d, vec![item(json!(1))]).await;
        assert!(matches!(r, Err(EvalError::Conflict { .. })), "{r:?}");
        assert!(matches!(
            f.a.publish(&d, None, None).await,
            Err(EvalError::Conflict { .. })
        ));
    }

    /// (version, row_kind, item_id, item_revision) for every version row, sorted.
    async fn versions(f: &Fixture) -> Vec<(i64, String, Option<String>, Option<i64>)> {
        let c = cols(evals::DATASET_VERSIONS);
        let mut out: Vec<_> = f
            .rows(evals::DATASET_VERSIONS)
            .await
            .iter()
            .map(|r| {
                (
                    rows::int(r, at(c, "version")).unwrap(),
                    rows::text(r, at(c, "row_kind")).unwrap(),
                    rows::text(r, at(c, "item_id")),
                    rows::int(r, at(c, "item_revision")),
                )
            })
            .collect();
        out.sort();
        out
    }

    #[tokio::test]
    async fn publish_pins_current_revisions_and_an_unchanged_set_reuses_the_version() {
        let f = fixture("ds-publish").await;
        let d = f.dataset("qa").await;
        f.a.add_items(
            &d,
            vec![
                (Some("a".into()), item(json!(1)).1),
                (Some("b".into()), item(json!(2)).1),
            ],
        )
        .await
        .unwrap();
        let source = Some(evals::canonical_json(
            &json!({"table": "traces", "query": "q"}),
        ));
        assert_eq!(
            f.a.publish(&d, Some("first".into()), source).await.unwrap(),
            (1, true)
        );
        assert_eq!(f.a.publish(&d, None, None).await.unwrap(), (1, false));
        f.a.update_item(&d, "a", 1, edit(json!(10))).await.unwrap();
        f.a.delete_item(&d, "b", 1).await.unwrap();
        assert_eq!(f.a.publish(&d, None, None).await.unwrap(), (2, true));
        let h = |v: i64| (v, "header".to_string(), None, None);
        let m = |v: i64, i: &str, r: i64| (v, "member".to_string(), Some(i.to_string()), Some(r));
        assert_eq!(
            versions(&f).await,
            vec![h(1), m(1, "a", 1), m(1, "b", 1), h(2), m(2, "a", 2)]
        );
    }

    #[tokio::test]
    async fn two_racing_publishes_of_one_set_make_one_version() {
        let f = fixture("ds-pub-race").await;
        let d = f.dataset("qa").await;
        f.a.add_items(&d, vec![(Some("a".into()), item(json!(1)).1)])
            .await
            .unwrap();
        let b = f.other().await;
        let (b2, d2) = (b.clone(), d.clone());
        f.a.before_next_commit(Box::new(move || {
            Box::pin(async move {
                assert_eq!(b2.publish(&d2, None, None).await.unwrap(), (1, true));
            })
        }));
        assert_eq!(f.a.publish(&d, None, None).await.unwrap(), (1, false));
        assert_eq!(versions(&f).await.len(), 2);
    }

    #[tokio::test]
    async fn a_create_without_an_id_is_retry_safe_by_content() {
        let f = fixture("ds-noid").await;
        let (first, _) = f.a.create_dataset(None, dataset("qa")).await.unwrap();
        let (again, _) = f.a.create_dataset(None, dataset("qa")).await.unwrap();
        assert_eq!(first, again);
        assert_eq!(f.rows(evals::DATASETS).await.len(), 1);
        let mut other = dataset("qa");
        other.description = Some("different".into());
        let clash = f.a.create_dataset(None, other).await;
        assert!(
            matches!(clash, Err(EvalError::Conflict { .. })),
            "{clash:?}"
        );
    }

    #[tokio::test]
    async fn two_processes_creating_one_name_make_one_dataset() {
        let f = fixture("ds-name-race").await;
        let b = f.other().await;
        f.a.before_next_commit(Box::new(move || {
            Box::pin(async move {
                b.create_dataset(Some("b".into()), dataset("qa"))
                    .await
                    .unwrap();
            })
        }));
        let lost = f.a.create_dataset(Some("a".into()), dataset("qa")).await;
        assert!(matches!(lost, Err(EvalError::Conflict { .. })), "{lost:?}");
        assert_eq!(f.rows(evals::DATASETS).await.len(), 1);
    }

    #[tokio::test]
    async fn an_archived_dataset_takes_no_item_edits() {
        let f = fixture("ds-archived-edit").await;
        let d = f.dataset("qa").await;
        f.a.add_items(&d, vec![(Some("i".into()), item(json!(1)).1)])
            .await
            .unwrap();
        let (_, archived) =
            parse_dataset_update(&json!({"if_revision": 1, "name": "qa", "status": "archived"}))
                .unwrap();
        f.a.update_dataset(&d, 1, archived).await.unwrap();
        let e = f.a.update_item(&d, "i", 1, edit(json!(2))).await;
        assert!(matches!(e, Err(EvalError::Conflict { .. })), "{e:?}");
        let e = f.a.delete_item(&d, "i", 1).await;
        assert!(matches!(e, Err(EvalError::Conflict { .. })), "{e:?}");
        assert_eq!(f.rows(evals::DATASET_ITEMS).await.len(), 1);
    }

    #[tokio::test]
    async fn an_empty_dataset_publishes_an_empty_version_once() {
        let f = fixture("ds-empty").await;
        let d = f.dataset("qa").await;
        assert_eq!(f.a.publish(&d, None, None).await.unwrap(), (1, true));
        assert_eq!(f.a.publish(&d, None, None).await.unwrap(), (1, false));
        assert_eq!(
            versions(&f).await,
            vec![(1, "header".to_string(), None, None)]
        );
    }

    fn parquet_files(dir: &std::path::Path) -> usize {
        let Ok(entries) = std::fs::read_dir(dir) else {
            return 0;
        };
        entries
            .flatten()
            .map(|e| {
                let p = e.path();
                if p.is_dir() {
                    parquet_files(&p)
                } else {
                    usize::from(p.extension().is_some_and(|x| x == "parquet"))
                }
            })
            .sum()
    }

    #[tokio::test]
    async fn a_retry_with_unchanged_rows_commits_the_same_file() {
        let f = fixture("ds-reuse").await;
        let d = f.dataset("qa").await;
        let b = f.other().await;
        let d2 = d.clone();
        f.a.before_next_commit(Box::new(move || {
            Box::pin(async move {
                b.add_items(&d2, vec![(Some("other".into()), item(json!(2)).1)])
                    .await
                    .unwrap();
            })
        }));
        f.a.add_items(&d, vec![(Some("i".into()), item(json!(1)).1)])
            .await
            .unwrap();
        assert_eq!(f.rows(evals::DATASET_ITEMS).await.len(), 2);
        let data = f.dir.join("db/evals").join(evals::DATASET_ITEMS);
        assert_eq!(
            parquet_files(&data),
            2,
            "the conflicted attempt's file was reused"
        );
    }

    #[test]
    fn validation_rejects_malformed_bodies() {
        for bad in [
            json!({}),
            json!({"name": ""}),
            json!({"name": "a", "extra": 1}),
            json!({"name": "a", "status": "active"}),
            json!({"name": "a", "dataset_id": ""}),
        ] {
            assert!(parse_dataset_create(&bad).is_err(), "{bad}");
        }
        for bad in [
            json!({"name": "a"}),
            json!({"if_revision": 0, "name": "a"}),
            json!({"if_revision": 1, "name": "a", "status": "deleted"}),
            json!({"if_revision": 1, "name": "a"}),
            json!({"if_revision": 1, "name": "a\nb", "status": "active"}),
        ] {
            assert!(parse_dataset_update(&bad).is_err(), "{bad}");
        }
        for bad in [
            json!({}),
            json!({"expected_output": 1}),
            json!({"input": 1, "source_written_at": "yesterday"}),
            json!({"input": 1, "status": "active"}),
            json!(1),
        ] {
            assert!(parse_item_create(&bad).is_err(), "{bad}");
        }
        assert!(
            parse_item_update(&json!({"if_revision": 1, "input": 1, "status": "deleted"})).is_err()
        );
        assert!(parse_publish(&json!({"version": 3})).is_err());
        let (_, at) =
            parse_item_create(&json!({"input": 1, "source_written_at": "2026-12-29T00:00:00.5Z"}))
                .unwrap();
        assert_eq!(at.source_written_at, Some(1_798_502_400_500_000));
    }
}
