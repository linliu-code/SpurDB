// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

//! Arrow to JSON, in one place: RFC 3339 UTC timestamps, large text truncated with a flag.

use arrow::array::{Array, AsArray};
use arrow::datatypes::{
    DataType, Float32Type, Float64Type, Int16Type, Int32Type, Int64Type, Int8Type, TimeUnit,
    TimestampMicrosecondType, TimestampMillisecondType, TimestampNanosecondType,
    TimestampSecondType, UInt16Type, UInt32Type, UInt64Type, UInt8Type,
};
use arrow::record_batch::RecordBatch;
use chrono::{DateTime, Utc};
use serde_json::{Map, Value};

pub const MAX_TEXT_BYTES: usize = 64 * 1024;

pub type Row = Map<String, Value>;

pub fn rows(batches: &[RecordBatch]) -> Vec<Row> {
    rows_capped(batches, MAX_TEXT_BYTES)
}

/// Text cells cut at `max` bytes; `usize::MAX` keeps every cell whole.
pub fn rows_capped(batches: &[RecordBatch], max: usize) -> Vec<Row> {
    let mut out = Vec::new();
    for b in batches {
        let schema = b.schema();
        for i in 0..b.num_rows() {
            let mut row = Map::new();
            for (field, col) in schema.fields().iter().zip(b.columns()) {
                let (v, truncated) = value(col.as_ref(), i, max);
                row.insert(field.name().clone(), v);
                if truncated {
                    row.insert(format!("{}_truncated", field.name()), Value::Bool(true));
                }
            }
            out.push(row);
        }
    }
    out
}

fn text(s: &str, max: usize) -> (Value, bool) {
    if s.len() <= max {
        return (Value::String(s.to_string()), false);
    }
    let mut end = max;
    while !s.is_char_boundary(end) {
        end -= 1;
    }
    (Value::String(s[..end].to_string()), true)
}

fn ts(t: Option<DateTime<Utc>>) -> Value {
    t.map_or(Value::Null, |t| Value::String(super::params::rfc3339(t)))
}

fn float(f: f64) -> Value {
    serde_json::Number::from_f64(f).map_or(Value::Null, Value::Number)
}

/// The cell, and whether its text was truncated.
fn value(a: &dyn Array, i: usize, max: usize) -> (Value, bool) {
    if a.is_null(i) {
        return (Value::Null, false);
    }
    let v = match a.data_type() {
        DataType::Utf8 => return text(a.as_string::<i32>().value(i), max),
        DataType::LargeUtf8 => return text(a.as_string::<i64>().value(i), max),
        DataType::Utf8View => return text(a.as_string_view().value(i), max),
        DataType::Boolean => Value::Bool(a.as_boolean().value(i)),
        DataType::Int8 => a.as_primitive::<Int8Type>().value(i).into(),
        DataType::Int16 => a.as_primitive::<Int16Type>().value(i).into(),
        DataType::Int32 => a.as_primitive::<Int32Type>().value(i).into(),
        DataType::Int64 => a.as_primitive::<Int64Type>().value(i).into(),
        DataType::UInt8 => a.as_primitive::<UInt8Type>().value(i).into(),
        DataType::UInt16 => a.as_primitive::<UInt16Type>().value(i).into(),
        DataType::UInt32 => a.as_primitive::<UInt32Type>().value(i).into(),
        DataType::UInt64 => a.as_primitive::<UInt64Type>().value(i).into(),
        DataType::Float32 => float(a.as_primitive::<Float32Type>().value(i).into()),
        DataType::Float64 => float(a.as_primitive::<Float64Type>().value(i)),
        // A zone, if any, only changes display; the stored value is a UTC instant.
        DataType::Timestamp(unit, _) => {
            let n = match unit {
                TimeUnit::Second => a.as_primitive::<TimestampSecondType>().value(i),
                TimeUnit::Millisecond => a.as_primitive::<TimestampMillisecondType>().value(i),
                TimeUnit::Microsecond => a.as_primitive::<TimestampMicrosecondType>().value(i),
                TimeUnit::Nanosecond => a.as_primitive::<TimestampNanosecondType>().value(i),
            };
            ts(match unit {
                TimeUnit::Second => DateTime::from_timestamp(n, 0),
                TimeUnit::Millisecond => DateTime::from_timestamp_millis(n),
                TimeUnit::Microsecond => DateTime::from_timestamp_micros(n),
                TimeUnit::Nanosecond => Some(DateTime::from_timestamp_nanos(n)),
            })
        }
        DataType::Map(_, _) => {
            let map = a
                .as_any()
                .downcast_ref::<arrow::array::MapArray>()
                .expect("map type");
            let entries = map.value(i);
            let keys = entries.column(0);
            let values = entries.column(1);
            let mut object = Map::new();
            let mut truncated = false;
            for index in 0..entries.len() {
                let key = arrow::util::display::array_value_to_string(keys.as_ref(), index)
                    .expect("string map key");
                let (value, cut) = value(values.as_ref(), index, max);
                object.insert(key, value);
                truncated |= cut;
            }
            return (Value::Object(object), truncated);
        }
        DataType::List(_) => list(a.as_list::<i32>().value(i).as_ref(), max),
        DataType::LargeList(_) => list(a.as_list::<i64>().value(i).as_ref(), max),
        _ => {
            let f = arrow::util::display::ArrayFormatter::try_new(a, &Default::default());
            return match f {
                Ok(f) => text(&f.value(i).to_string(), max),
                Err(_) => (Value::Null, false),
            };
        }
    };
    (v, false)
}

fn list(a: &dyn Array, max: usize) -> Value {
    Value::Array((0..a.len()).map(|i| value(a, i, max).0).collect())
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{
        Float64Array, Int64Array, ListBuilder, StringArray, StringBuilder,
        TimestampMicrosecondArray,
    };
    use std::sync::Arc;

    fn batch(cols: Vec<(&str, Arc<dyn Array>)>) -> RecordBatch {
        RecordBatch::try_from_iter(cols).unwrap()
    }

    #[test]
    fn string_maps_preserve_pairs_nulls_and_text_limits() {
        let mut map =
            arrow::array::MapBuilder::new(None, StringBuilder::new(), StringBuilder::new());
        map.keys().append_value("user.plan");
        map.values().append_value("pro");
        map.keys().append_value("large");
        map.values().append_value("x".repeat(MAX_TEXT_BYTES + 1));
        map.append(true).unwrap();
        map.append(false).unwrap();
        let result = rows(&[batch(vec![("metadata", Arc::new(map.finish()))])]);
        assert_eq!(result[0]["metadata"]["user.plan"], "pro");
        assert_eq!(
            result[0]["metadata"]["large"].as_str().unwrap().len(),
            MAX_TEXT_BYTES
        );
        assert_eq!(result[0]["metadata_truncated"], true);
        assert_eq!(result[1]["metadata"], Value::Null);
    }

    #[test]
    fn timestamps_are_rfc3339_utc() {
        let t = TimestampMicrosecondArray::from(vec![Some(1_770_757_802_596_123), None]);
        let tz = TimestampMicrosecondArray::from(vec![Some(0), Some(1)]).with_timezone("+05:00");
        let r = rows(&[batch(vec![("t", Arc::new(t)), ("z", Arc::new(tz))])]);
        assert_eq!(r[0]["t"], "2026-02-10T21:10:02.596123Z");
        assert_eq!(r[1]["t"], Value::Null);
        assert_eq!(r[0]["z"], "1970-01-01T00:00:00.000000Z");
    }

    #[test]
    fn large_text_is_truncated_with_a_flag() {
        // A 3-byte char straddling the cap must not be split.
        let big = format!("{}€tail", "a".repeat(MAX_TEXT_BYTES - 1));
        let r = rows(&[batch(vec![(
            "input",
            Arc::new(StringArray::from(vec![big.as_str(), "small"])),
        )])]);
        assert_eq!(r[0]["input"].as_str().unwrap().len(), MAX_TEXT_BYTES - 1);
        assert_eq!(r[0]["input_truncated"], true);
        assert_eq!(r[1]["input"], "small");
        assert!(!r[1].contains_key("input_truncated"));
    }

    #[test]
    fn nulls_numbers_and_lists() {
        let mut tags = ListBuilder::new(StringBuilder::new());
        tags.values().append_value("a");
        tags.values().append_value("b");
        tags.append(true);
        tags.append(false);
        let r = rows(&[batch(vec![
            ("n", Arc::new(Int64Array::from(vec![Some(3), None]))),
            (
                "f",
                Arc::new(Float64Array::from(vec![Some(0.5), Some(f64::NAN)])),
            ),
            ("s", Arc::new(StringArray::from(vec![None, Some("x")]))),
            ("tags", Arc::new(tags.finish())),
        ])]);
        assert_eq!(
            Value::Object(r[0].clone()),
            serde_json::json!({"n": 3, "f": 0.5, "s": null, "tags": ["a", "b"]})
        );
        assert_eq!(
            Value::Object(r[1].clone()),
            serde_json::json!({"n": null, "f": null, "s": "x", "tags": null})
        );
    }
}
