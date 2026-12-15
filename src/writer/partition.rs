// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

//! Groups rows by the UTC day of `start_time`, the partition key of every sink.

use crate::writer::sink::SinkError;
use arrow::array::{Array, TimestampMicrosecondArray, UInt32Array};
use arrow::record_batch::RecordBatch;
use chrono::NaiveDate;
use std::collections::BTreeMap;

const MICROS_PER_DAY: i64 = 86_400_000_000;

pub fn day_of(micros: i64) -> NaiveDate {
    let days = micros.div_euclid(MICROS_PER_DAY);
    // Out of chrono's range clamps: a skewed client clock must not wedge the flush.
    i32::try_from(days)
        .ok()
        .and_then(|d| NaiveDate::from_num_days_from_ce_opt(d.checked_add(719_163)?))
        .unwrap_or(if days < 0 {
            NaiveDate::MIN
        } else {
            NaiveDate::MAX
        })
}

pub fn dir(day: NaiveDate) -> String {
    format!("date={}", day.format("%Y-%m-%d"))
}

fn start_times(batch: &RecordBatch) -> Result<&TimestampMicrosecondArray, SinkError> {
    batch
        .column_by_name("start_time")
        .and_then(|c| c.as_any().downcast_ref::<TimestampMicrosecondArray>())
        .ok_or_else(|| SinkError::Encode("partition: batch has no Timestamp(µs) start_time".into()))
}

/// Reorders a flush by (trace_id, start_time, span_id) so one trace's rows sit on adjacent pages,
/// where the codec can see the history its LLM calls resend. Rows are unchanged; only order moves.
pub fn sort_by_trace(batch: RecordBatch) -> Result<RecordBatch, SinkError> {
    use arrow::compute::{lexsort_to_indices, take_record_batch, SortColumn};
    let key = |name: &str| {
        let values = batch
            .column_by_name(name)
            .ok_or_else(|| SinkError::Encode(format!("sort by trace: batch has no {name}")))?;
        Ok::<_, SinkError>(SortColumn {
            values: values.clone(),
            options: None,
        })
    };
    let order = lexsort_to_indices(
        &[key("trace_id")?, key("start_time")?, key("span_id")?],
        None,
    )
    .map_err(|e| SinkError::Encode(format!("sort by trace: {e}")))?;
    take_record_batch(&batch, &order).map_err(|e| SinkError::Encode(format!("sort by trace: {e}")))
}

pub fn split_by_day(
    batches: &[RecordBatch],
) -> Result<Vec<(NaiveDate, Vec<RecordBatch>)>, SinkError> {
    let mut out: BTreeMap<NaiveDate, Vec<RecordBatch>> = BTreeMap::new();
    for batch in batches {
        let ts = start_times(batch)?;
        if ts.null_count() > 0 {
            return Err(SinkError::Encode("partition: null start_time".into()));
        }
        let mut rows: BTreeMap<NaiveDate, Vec<u32>> = BTreeMap::new();
        for (i, t) in ts.values().iter().enumerate() {
            rows.entry(day_of(*t)).or_default().push(i as u32);
        }
        if rows.len() == 1 {
            let (day, _) = rows.into_iter().next().unwrap();
            out.entry(day).or_default().push(batch.clone());
            continue;
        }
        for (day, idx) in rows {
            let idx = UInt32Array::from(idx);
            let cols = batch
                .columns()
                .iter()
                .map(|c| arrow::compute::take(c, &idx, None))
                .collect::<Result<Vec<_>, _>>()
                .map_err(|e| SinkError::Encode(format!("partition take: {e}")))?;
            let part = RecordBatch::try_new(batch.schema(), cols)
                .map_err(|e| SinkError::Encode(format!("partition batch: {e}")))?;
            out.entry(day).or_default().push(part);
        }
    }
    Ok(out.into_iter().collect())
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{Int32Array, TimestampMicrosecondArray};
    use arrow::datatypes::{DataType, Field, Schema, TimeUnit};
    use std::sync::Arc;

    const DAY: i64 = 86_400_000_000;
    // 2026-02-11T00:00:00Z
    const MIDNIGHT: i64 = 1_770_768_000_000_000;

    fn batch(times: &[i64]) -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![
            Field::new(
                "start_time",
                DataType::Timestamp(TimeUnit::Microsecond, None),
                false,
            ),
            Field::new("n", DataType::Int32, false),
        ]));
        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(TimestampMicrosecondArray::from(times.to_vec())),
                Arc::new(Int32Array::from(
                    (0..times.len() as i32).collect::<Vec<_>>(),
                )),
            ],
        )
        .unwrap()
    }

    fn ns(b: &[RecordBatch]) -> Vec<i32> {
        b.iter()
            .flat_map(|b| {
                b.column_by_name("n")
                    .unwrap()
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .unwrap()
                    .values()
                    .to_vec()
            })
            .collect()
    }

    #[test]
    fn days_are_utc_and_floor_negative_times() {
        assert_eq!(day_of(MIDNIGHT).to_string(), "2026-02-11");
        assert_eq!(day_of(MIDNIGHT - 1).to_string(), "2026-02-10");
        assert_eq!(day_of(0).to_string(), "1970-01-01");
        assert_eq!(day_of(-1).to_string(), "1969-12-31");
        assert_eq!(dir(day_of(MIDNIGHT)), "date=2026-02-11");
    }

    #[test]
    fn out_of_range_times_clamp_instead_of_panicking() {
        assert_eq!(day_of(i64::MAX), chrono::NaiveDate::MAX);
        assert_eq!(day_of(i64::MIN), chrono::NaiveDate::MIN);
    }

    #[test]
    fn a_batch_across_midnight_splits_in_order() {
        let b = batch(&[MIDNIGHT - 1, MIDNIGHT, MIDNIGHT - 2, MIDNIGHT + DAY]);
        let out = split_by_day(&[b]).unwrap();
        let days: Vec<String> = out.iter().map(|(d, _)| d.to_string()).collect();
        assert_eq!(days, ["2026-02-10", "2026-02-11", "2026-02-12"]);
        assert_eq!(ns(&out[0].1), [0, 2]);
        assert_eq!(ns(&out[1].1), [1]);
        assert_eq!(ns(&out[2].1), [3]);
    }

    #[test]
    fn a_single_day_is_passed_through_uncopied() {
        let b = batch(&[MIDNIGHT, MIDNIGHT + 5]);
        let out = split_by_day(std::slice::from_ref(&b)).unwrap();
        assert_eq!(out.len(), 1);
        assert!(Arc::ptr_eq(out[0].1[0].column(0), b.column(0)));
    }

    #[test]
    fn several_batches_merge_per_day() {
        let out =
            split_by_day(&[batch(&[MIDNIGHT - 1]), batch(&[MIDNIGHT, MIDNIGHT - 3])]).unwrap();
        assert_eq!(out.len(), 2);
        assert_eq!(out[0].1.iter().map(RecordBatch::num_rows).sum::<usize>(), 2);
        assert_eq!(out[1].1.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
        assert_eq!(ns(&out[0].1), [0, 1]);
        assert_eq!(ns(&out[1].1), [0]);
    }

    #[test]
    fn empty_input_is_empty() {
        assert!(split_by_day(&[]).unwrap().is_empty());
    }

    #[test]
    fn a_batch_without_start_time_is_an_error() {
        let schema = Arc::new(Schema::new(vec![Field::new("n", DataType::Int32, false)]));
        let b = RecordBatch::try_new(schema, vec![Arc::new(Int32Array::from(vec![1]))]).unwrap();
        assert!(split_by_day(&[b]).is_err());
    }

    #[test]
    fn a_null_start_time_is_an_error() {
        let schema = Arc::new(Schema::new(vec![
            Field::new(
                "start_time",
                DataType::Timestamp(TimeUnit::Microsecond, None),
                true, // nullable
            ),
            Field::new("n", DataType::Int32, false),
        ]));
        let arr =
            TimestampMicrosecondArray::from_iter(vec![Some(MIDNIGHT), None, Some(MIDNIGHT + 2)]);
        let b = RecordBatch::try_new(
            schema,
            vec![Arc::new(arr), Arc::new(Int32Array::from(vec![0, 1, 2]))],
        )
        .unwrap();
        assert!(split_by_day(&[b]).is_err());
    }
}
