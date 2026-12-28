// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

//! Eval tables: their names, columns and version marker, shared by the writer and the reader.
//! See docs/storage-and-data-models.md#eval-tables.

/// Table property every eval table carries; a different value is refused.
pub const EVAL_TABLE_VERSION_PROP: &str = "spurdb.eval-table-version";
pub const EVAL_TABLE_VERSION: &str = "1";

pub const SCORES: &str = "scores";

/// Every eval table, a referencing table before the one it references: the reader loads
/// them in this order, so an eval row it sees never points at an eval row it cannot see.
pub const EVAL_TABLES: &[(&str, Columns)] = &[(SCORES, scores_columns)];

pub type Columns = fn() -> &'static [Column];

/// The engine's view of a table's stored rows; the SQL gate resolves over it and never
/// lets a query name it.
pub fn rows_view(table: &str) -> String {
    format!("{table}_rows")
}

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

/// JSON with object keys sorted at every level, so equal content always hashes equal.
pub fn canonical_json(value: &serde_json::Value) -> String {
    fn sorted(value: &serde_json::Value) -> serde_json::Value {
        match value {
            serde_json::Value::Object(map) => {
                let mut keys: Vec<&String> = map.keys().collect();
                keys.sort();
                serde_json::Value::Object(
                    keys.into_iter()
                        .map(|k| (k.clone(), sorted(&map[k])))
                        .collect(),
                )
            }
            serde_json::Value::Array(items) => {
                serde_json::Value::Array(items.iter().map(sorted).collect())
            }
            other => other.clone(),
        }
    }
    sorted(value).to_string()
}

/// Hex sha256 of the canonical JSON; written to `content_hash`.
pub fn content_hash(value: &serde_json::Value) -> String {
    use sha2::{Digest, Sha256};
    Sha256::digest(canonical_json(value).as_bytes())
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}

pub fn primitive(ty: ColumnType) -> iceberg::spec::PrimitiveType {
    use iceberg::spec::PrimitiveType;
    match ty {
        ColumnType::Str => PrimitiveType::String,
        ColumnType::F64 => PrimitiveType::Double,
        ColumnType::Bool => PrimitiveType::Boolean,
        ColumnType::I64 => PrimitiveType::Long,
        ColumnType::Timestamptz => PrimitiveType::Timestamptz,
    }
}

/// Drift is fatal, as for traces: a different version, column set, order, type or nullability.
pub fn check_table(table: &iceberg::table::Table, columns: &[Column]) -> Result<(), String> {
    use iceberg::spec::Type;
    let found = table.metadata().properties().get(EVAL_TABLE_VERSION_PROP);
    if found.map(String::as_str) != Some(EVAL_TABLE_VERSION) {
        return Err(format!(
            "table {} has {EVAL_TABLE_VERSION_PROP}={}, this build needs {EVAL_TABLE_VERSION}",
            table.identifier(),
            found.map_or("<unset>", String::as_str)
        ));
    }
    let have: Vec<(&str, Type, bool)> = table
        .metadata()
        .current_schema()
        .as_struct()
        .fields()
        .iter()
        .map(|f| (f.name.as_str(), (*f.field_type).clone(), f.required))
        .collect();
    let want: Vec<(&str, Type, bool)> = columns
        .iter()
        .map(|&(name, ty, required)| (name, Type::Primitive(primitive(ty)), required))
        .collect();
    if have != want {
        return Err(format!(
            "table {} schema differs from this build: expected {want:?}, got {have:?}",
            table.identifier()
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn canonical_json_ignores_key_order_at_every_level() {
        let a = serde_json::json!({"b": 1, "a": {"y": [{"q": 1, "p": 2}], "x": null}});
        let b = serde_json::json!({"a": {"x": null, "y": [{"p": 2, "q": 1}]}, "b": 1});
        assert_eq!(
            canonical_json(&a),
            r#"{"a":{"x":null,"y":[{"p":2,"q":1}]},"b":1}"#
        );
        assert_eq!(content_hash(&a), content_hash(&b));
        assert_ne!(content_hash(&a), content_hash(&serde_json::json!({"b": 2})));
    }
}
