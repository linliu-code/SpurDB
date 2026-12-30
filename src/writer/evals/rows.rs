// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

//! Rows of an eval table as cells, their data files, and the compare-and-set loop (design §4.2).

use crate::common::evals::{Column, ColumnType};
use crate::writer::evals::cas::{self, Failure};
use crate::writer::evals::scores::{uuid7, EvalError, EvalStore};
use arrow::array::{
    Array, ArrayRef, Int64Array, RecordBatch, StringArray, TimestampMicrosecondArray,
};
use arrow::datatypes::DataType;
use iceberg::expr::Reference;
use iceberg::spec::{DataContentType, DataFile, Datum, Struct};
use iceberg::table::Table;
use iceberg::writer::file_writer::location_generator::{
    DefaultLocationGenerator, LocationGenerator,
};
use iceberg::writer::file_writer::{FileWriter, FileWriterBuilder, ParquetWriterBuilder};
use iceberg::TableIdent;
use std::sync::Arc;
use std::time::{Duration, Instant};

const ATTEMPTS: usize = 3;
/// Conflicts whose re-check still passes are other writes' commits, so they retry until this.
const CONFLICT_BUDGET: Duration = Duration::from_secs(5);

#[derive(Clone, Debug, PartialEq)]
pub(crate) enum Cell {
    Str(Option<String>),
    I64(Option<i64>),
    /// Microseconds since the Unix epoch.
    Ts(Option<i64>),
}

/// One cell per column, in the table's column order.
pub(crate) type Row = Vec<Cell>;

fn internal(m: impl Into<String>) -> EvalError {
    EvalError::Internal(m.into())
}

fn batch(table: &Table, columns: &[Column], rows: &[Row]) -> Result<RecordBatch, EvalError> {
    let schema = Arc::new(
        iceberg::arrow::schema_to_arrow_schema(table.metadata().current_schema())
            .map_err(|e| internal(format!("arrow schema: {e}")))?,
    );
    let mut arrays: Vec<ArrayRef> = Vec::with_capacity(columns.len());
    for (i, (field, &(name, ty, _))) in schema.fields().iter().zip(columns).enumerate() {
        let wrong = || internal(format!("column {name} got a cell of another type"));
        let array: ArrayRef = match ty {
            ColumnType::Str => Arc::new(
                rows.iter()
                    .map(|r| match &r[i] {
                        Cell::Str(v) => Ok(v.clone()),
                        _ => Err(wrong()),
                    })
                    .collect::<Result<StringArray, _>>()?,
            ),
            ColumnType::I64 => Arc::new(
                rows.iter()
                    .map(|r| match &r[i] {
                        Cell::I64(v) => Ok(*v),
                        _ => Err(wrong()),
                    })
                    .collect::<Result<Int64Array, _>>()?,
            ),
            ColumnType::Timestamptz => {
                let DataType::Timestamp(_, tz) = field.data_type() else {
                    return Err(internal(format!("{name} is not a timestamp")));
                };
                let values = rows
                    .iter()
                    .map(|r| match &r[i] {
                        Cell::Ts(v) => Ok(*v),
                        _ => Err(wrong()),
                    })
                    .collect::<Result<Vec<_>, _>>()?;
                Arc::new(TimestampMicrosecondArray::from(values).with_timezone_opt(tz.clone()))
            }
            other => return Err(internal(format!("no cell type for {name} ({other:?})"))),
        };
        arrays.push(array);
    }
    RecordBatch::try_new(schema, arrays).map_err(|e| internal(format!("row batch: {e}")))
}

/// Writes the rows as one Parquet file under the table's data path; not yet committed.
async fn write_file(
    table: &Table,
    columns: &[Column],
    rows: &[Row],
) -> Result<DataFile, EvalError> {
    let batch = batch(table, columns, rows)?;
    let fail = |e: iceberg::Error| EvalError::Busy(format!("write eval file: {e}"));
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
        .ok_or_else(|| internal("expected one eval file"))?;
    file.content(DataContentType::Data)
        .partition(Struct::empty())
        .partition_spec_id(table.metadata().default_partition_spec().spec_id());
    file.build()
        .map_err(|e| internal(format!("eval data file: {e}")))
}

/// Every row at the table's current snapshot, or only those whose `key` column equals the value.
pub(crate) async fn scan(
    table: &Table,
    columns: &[Column],
    key: Option<(&str, &str)>,
) -> Result<Vec<Row>, EvalError> {
    match key {
        Some((name, value)) => scan_in(table, columns, Some((name, &[value]))).await,
        None => scan_in(table, columns, None).await,
    }
}

/// Like `scan`, keeping the rows whose `key` column holds any of the values.
pub(crate) async fn scan_in(
    table: &Table,
    columns: &[Column],
    key: Option<(&str, &[&str])>,
) -> Result<Vec<Row>, EvalError> {
    use futures::TryStreamExt;
    let read = |e: iceberg::Error| EvalError::Busy(format!("read {}: {e}", table.identifier()));
    let mut scan = table.scan();
    if let Some((name, values)) = key {
        let column = Reference::new(name);
        scan = scan.with_filter(match values {
            [one] => column.equal_to(Datum::string(*one)),
            many => column.is_in(many.iter().map(|v| Datum::string(*v))),
        });
    }
    let mut batches = scan.build().map_err(read)?.to_arrow().await.map_err(read)?;
    let key = match key {
        Some((name, values)) => Some((
            index(columns, name)?,
            values
                .iter()
                .copied()
                .collect::<std::collections::HashSet<&str>>(),
        )),
        None => None,
    };
    let mut out = Vec::new();
    while let Some(batch) = batches.try_next().await.map_err(read)? {
        let mut cols = Vec::with_capacity(columns.len());
        for &(name, ty, _) in columns {
            let column = batch
                .column_by_name(name)
                .ok_or_else(|| internal(format!("scan returned no {name}")))?;
            let to = if ty == ColumnType::Str {
                DataType::Utf8
            } else {
                DataType::Int64
            };
            cols.push((
                ty,
                arrow::compute::cast(column, &to).map_err(|e| internal(format!("{name}: {e}")))?,
            ));
        }
        for i in 0..batch.num_rows() {
            let row: Row = cols
                .iter()
                .map(|(ty, c)| {
                    let null = c.is_null(i);
                    match ty {
                        ColumnType::Str => {
                            let s = c
                                .as_any()
                                .downcast_ref::<StringArray>()
                                .expect("cast to Utf8");
                            Cell::Str((!null).then(|| s.value(i).to_string()))
                        }
                        _ => {
                            let n = c
                                .as_any()
                                .downcast_ref::<Int64Array>()
                                .expect("cast to Int64");
                            let v = (!null).then(|| n.value(i));
                            if *ty == ColumnType::Timestamptz {
                                Cell::Ts(v)
                            } else {
                                Cell::I64(v)
                            }
                        }
                    }
                })
                .collect();
            // The scan filter may only prune files; rows are filtered here.
            if key.as_ref().is_none_or(
                |(at, want)| matches!(&row[*at], Cell::Str(Some(v)) if want.contains(v.as_str())),
            ) {
                out.push(row);
            }
        }
    }
    Ok(out)
}

pub(crate) fn index(columns: &[Column], name: &str) -> Result<usize, EvalError> {
    columns
        .iter()
        .position(|c| c.0 == name)
        .ok_or_else(|| internal(format!("no column {name}")))
}

/// A row in `columns` order, each cell from `cell(name)`.
pub(crate) fn row(columns: &[Column], cell: impl Fn(&str) -> Cell) -> Row {
    columns.iter().map(|c| cell(c.0)).collect()
}

pub(crate) fn text(row: &Row, i: usize) -> Option<String> {
    match &row[i] {
        Cell::Str(v) => v.clone(),
        _ => None,
    }
}

pub(crate) fn int(row: &Row, i: usize) -> Option<i64> {
    match &row[i] {
        Cell::I64(v) | Cell::Ts(v) => *v,
        Cell::Str(_) => None,
    }
}

pub(crate) enum Outcome {
    Committed,
    /// Main moved and the re-check may now answer differently: read again.
    Retry,
}

/// One conditional write's attempts against one table (design §4.2): read at a snapshot,
/// check, commit pinned to it; on a conflict, read again and re-check.
pub(crate) struct Cas<'a> {
    store: &'a EvalStore,
    table: &'a TableIdent,
    columns: &'a [Column],
    deadline: Instant,
    failures: usize,
    /// The last attempt's rows and file: an unchanged retry commits the same file (design §11).
    last: Option<(Vec<Row>, DataFile)>,
}

impl<'a> Cas<'a> {
    pub(crate) fn new(store: &'a EvalStore, table: &'a TableIdent, columns: &'a [Column]) -> Self {
        Self {
            store,
            table,
            columns,
            deadline: Instant::now() + CONFLICT_BUDGET,
            failures: 0,
            last: None,
        }
    }

    pub(crate) async fn load(&self) -> Result<Table, EvalError> {
        self.store.load_table(self.table).await
    }

    /// Appends `rows` if main is still `base`.
    pub(crate) async fn commit(
        &mut self,
        base: &Table,
        rows: Vec<Row>,
    ) -> Result<Outcome, EvalError> {
        let file = match self.last.take() {
            Some((last, file)) if last == rows => file,
            _ => write_file(base, self.columns, &rows).await?,
        };
        self.last = Some((rows, file.clone()));
        #[cfg(test)]
        {
            let hook = self.store.before_commit.lock().unwrap().take();
            if let Some(hook) = hook {
                hook().await;
            }
        }
        match cas::append(&self.store.catalog, base, file, true).await {
            Ok(_) => Ok(Outcome::Committed),
            Err(Failure::Conflict) if Instant::now() < self.deadline => Ok(Outcome::Retry),
            Err(Failure::Conflict) => Err(EvalError::Busy(format!(
                "{}: the table kept moving for {CONFLICT_BUDGET:?}",
                self.table
            ))),
            // The re-read sees the write if it landed after all, and answers as a retry.
            Err(Failure::Absent(e) | Failure::Unknown(e)) => {
                self.failures += 1;
                if self.failures >= ATTEMPTS {
                    return Err(EvalError::Busy(format!("commit did not land: {e}")));
                }
                Ok(Outcome::Retry)
            }
        }
    }
}
