// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

//! Eval tables: their names, columns and version marker, shared by the writer and the reader.
//! See docs/storage-and-data-models.md#eval-tables.

/// Table property every eval table carries; a different value is refused.
pub const EVAL_TABLE_VERSION_PROP: &str = "spurdb.eval-table-version";
pub const EVAL_TABLE_VERSION: &str = "1";

pub const SCORES: &str = "scores";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ColumnType {
    Str,
    F64,
    Bool,
    I64,
    Timestamptz,
}

/// (name, type, required)
pub type Column = (&'static str, ColumnType, bool);

/// One row per score write; read resolution picks the current row per `score_id`.
/// Content columns are nullable because a `DELETE` row has no read and so no content.
pub fn scores_columns() -> &'static [Column] {
    use ColumnType::*;
    &[
        ("score_id", Str, true),
        ("name", Str, false),
        ("value_type", Str, false),
        ("numeric_value", F64, false),
        ("boolean_value", Bool, false),
        ("categorical_value", Str, false),
        ("explanation", Str, false),
        ("metadata", Str, false),
        ("subject_type", Str, false),
        ("subject_id", Str, false),
        ("trace_id", Str, false),
        ("source", Str, false),
        ("evaluator_name", Str, false),
        ("evaluator_version", Str, false),
        ("op", Str, true),
        ("revision", I64, true),
        ("content_hash", Str, true),
        ("written_at", Timestamptz, true),
    ]
}
