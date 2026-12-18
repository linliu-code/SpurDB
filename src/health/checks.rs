// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

use serde::Serialize;

use super::scan::Metrics;

// Starting guesses from the design, not sourced; tune on real tables.
const SMALL_FILES_MAX_SHARE_PCT: u64 = 50;
const MAX_SNAPSHOTS: u64 = 100;
const MAX_SNAPSHOT_AGE_SECS: u64 = 7 * 24 * 3600;
const MAX_MANIFESTS: u64 = 100;
const MAX_DELETE_FILES_PCT: u64 = 10;
const MAX_PARTITION_SKEW: u64 = 10;

#[derive(Debug, Clone, PartialEq, Serialize)]
pub(crate) struct Finding {
    pub check: &'static str,
    pub severity: &'static str,
    pub evidence: String,
    pub recommendation: &'static str,
}

fn warn(check: &'static str, evidence: String, recommendation: &'static str) -> Finding {
    Finding {
        check,
        severity: "warning",
        evidence,
        recommendation,
    }
}

pub(crate) fn evaluate(m: &Metrics) -> Vec<Finding> {
    let mut findings = Vec::new();
    // More small files than partitions means some partition has two to merge.
    if m.files_under_16mb * 100 > m.data_files * SMALL_FILES_MAX_SHARE_PCT
        && m.files_under_16mb > m.partitions
    {
        findings.push(warn(
            "small_files",
            format!(
                "{} of {} data files are under 16 MB; median {} bytes, max {} bytes",
                m.files_under_16mb, m.data_files, m.median_file_bytes, m.max_file_bytes
            ),
            "compact data files toward the 128 MB target (rewrite_data_files)",
        ));
    }
    if m.snapshots > MAX_SNAPSHOTS || m.oldest_snapshot_age_secs > MAX_SNAPSHOT_AGE_SECS {
        let days = m.oldest_snapshot_age_secs / 86_400;
        findings.push(warn(
            "snapshot_growth",
            format!(
                "{} snapshots retained; oldest is {days} {} old",
                m.snapshots,
                if days == 1 { "day" } else { "days" }
            ),
            "expire old snapshots (expire_snapshots)",
        ));
    }
    if m.manifests > MAX_MANIFESTS {
        findings.push(warn(
            "manifest_bloat",
            format!(
                "{} manifests in the current snapshot; average {} bytes",
                m.manifests, m.avg_manifest_bytes
            ),
            "rewrite manifests (rewrite_manifests)",
        ));
    }
    if m.delete_files * 100 > m.data_files * MAX_DELETE_FILES_PCT {
        findings.push(warn(
            "delete_files",
            format!(
                "{} delete files for {} data files",
                m.delete_files, m.data_files
            ),
            "compact to apply deletes (rewrite_data_files, rewrite_position_delete_files)",
        ));
    }
    // Not the mean: max/mean is at most the partition count, so 10x needs 11 partitions.
    if m.max_partition_bytes > m.median_partition_bytes * MAX_PARTITION_SKEW {
        findings.push(warn(
            "partition_skew",
            format!(
                "largest of {} partitions holds {} bytes; median {} bytes",
                m.partitions, m.max_partition_bytes, m.median_partition_bytes
            ),
            "review the partition spec, or compact the largest partition",
        ));
    }
    findings
}

#[cfg(test)]
mod tests {
    use super::*;

    fn healthy() -> Metrics {
        Metrics {
            data_files: 100,
            files_under_16mb: 0,
            snapshots: 1,
            manifests: 1,
            partitions: 4,
            max_partition_bytes: 1_000,
            mean_partition_bytes: 1_000,
            median_partition_bytes: 1_000,
            ..Metrics::default()
        }
    }

    type Set = fn(&mut Metrics, bool);

    fn fired(m: Metrics) -> Vec<&'static str> {
        evaluate(&m).into_iter().map(|f| f.check).collect()
    }

    #[test]
    fn snapshot_age_says_day_only_for_one() {
        for (secs, text) in [
            (86_400, "oldest is 1 day old"),
            (2 * 86_400, "oldest is 2 days old"),
        ] {
            let m = Metrics {
                snapshots: MAX_SNAPSHOTS + 1,
                oldest_snapshot_age_secs: secs,
                ..healthy()
            };
            let evidence = evaluate(&m)
                .into_iter()
                .find(|f| f.check == "snapshot_growth")
                .unwrap()
                .evidence;
            assert!(evidence.ends_with(text), "{evidence}");
        }
    }

    #[test]
    fn baseline_is_silent() {
        assert!(fired(healthy()).is_empty());
    }

    #[test]
    fn each_check_fires_just_above_its_threshold() {
        let cases: [(&str, Set); 7] = [
            ("small_files", |m, above| {
                m.files_under_16mb = if above { 51 } else { 50 }
            }),
            ("small_files", |m, above| {
                m.files_under_16mb = 100;
                m.partitions = if above { 99 } else { 100 };
            }),
            ("snapshot_growth", |m, above| {
                m.snapshots = if above { 101 } else { 100 }
            }),
            ("snapshot_growth", |m, above| {
                m.oldest_snapshot_age_secs = MAX_SNAPSHOT_AGE_SECS + u64::from(above)
            }),
            ("manifest_bloat", |m, above| {
                m.manifests = if above { 101 } else { 100 }
            }),
            ("delete_files", |m, above| {
                m.delete_files = if above { 11 } else { 10 }
            }),
            ("partition_skew", |m, above| {
                m.max_partition_bytes = if above { 10_001 } else { 10_000 }
            }),
        ];
        for (check, set) in cases {
            let (mut below, mut above) = (healthy(), healthy());
            set(&mut below, false);
            set(&mut above, true);
            assert!(fired(below).is_empty(), "{check} fired at its threshold");
            assert_eq!(fired(above), [check], "{check} silent above its threshold");
        }
    }

    #[test]
    fn small_daily_table_is_not_a_small_files_problem() {
        // One small file per day partition: nothing to merge (2.3 MB table, 7 days).
        let m = Metrics {
            data_files: 7,
            files_under_16mb: 7,
            partitions: 7,
            max_partition_bytes: 338_999,
            mean_partition_bytes: 337_977,
            median_partition_bytes: 337_959,
            snapshots: 7,
            manifests: 7,
            ..Metrics::default()
        };
        assert!(fired(m).is_empty());
    }

    #[test]
    fn one_hot_partition_among_five_is_skew() {
        // 97% of rows in one of 5 partitions; max/mean was 4.85 and never fired.
        let m = Metrics {
            data_files: 5,
            partitions: 5,
            max_partition_bytes: 4_560_654,
            mean_partition_bytes: 941_294,
            median_partition_bytes: 36_458,
            snapshots: 1,
            manifests: 1,
            ..Metrics::default()
        };
        assert_eq!(fired(m), ["partition_skew"]);
    }
}
