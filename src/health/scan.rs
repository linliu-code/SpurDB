// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;
use std::time::{SystemTime, UNIX_EPOCH};

use futures::{StreamExt, TryStreamExt};
use iceberg::spec::{DataContentType, ManifestEntryRef, Struct};
use iceberg::table::Table;
use serde::Serialize;

const MANIFEST_READ_CONCURRENCY: usize = 32;
const SMALL_FILE_BYTES: u64 = 16 * 1024 * 1024;

#[derive(Debug, Default, Clone, PartialEq, Serialize)]
pub(crate) struct Metrics {
    pub data_files: u64,
    pub records: u64,
    pub total_bytes: u64,
    pub median_file_bytes: u64,
    pub max_file_bytes: u64,
    pub files_under_16mb: u64,
    pub delete_files: u64,
    pub snapshots: u64,
    pub oldest_snapshot_age_secs: u64,
    pub manifests: u64,
    pub avg_manifest_bytes: u64,
    pub partitions: u64,
    pub max_partition_bytes: u64,
    pub mean_partition_bytes: u64,
    pub median_partition_bytes: u64,
}

#[derive(Default)]
struct Tally {
    file_sizes: Vec<u64>,
    records: u64,
    delete_files: u64,
    partition_bytes: HashMap<(i32, Struct), u64>,
}

impl Tally {
    /// Counts only live entries: a `Deleted` entry is history, not a file in the snapshot.
    fn add(&mut self, spec_id: i32, entries: &[ManifestEntryRef]) {
        for entry in entries.iter().filter(|e| e.is_alive()) {
            if entry.content_type() != DataContentType::Data {
                self.delete_files += 1;
                continue;
            }
            let file = entry.data_file();
            self.file_sizes.push(file.file_size_in_bytes());
            self.records += file.record_count();
            *self
                .partition_bytes
                .entry((spec_id, file.partition().clone()))
                .or_default() += file.file_size_in_bytes();
        }
    }

    fn finish(mut self) -> Metrics {
        self.file_sizes.sort_unstable();
        let total_bytes: u64 = self.file_sizes.iter().sum();
        let partitions = self.partition_bytes.len() as u64;
        Metrics {
            data_files: self.file_sizes.len() as u64,
            records: self.records,
            total_bytes,
            median_file_bytes: self
                .file_sizes
                .get(self.file_sizes.len() / 2)
                .copied()
                .unwrap_or(0),
            max_file_bytes: self.file_sizes.last().copied().unwrap_or(0),
            files_under_16mb: self
                .file_sizes
                .iter()
                .filter(|&&s| s < SMALL_FILE_BYTES)
                .count() as u64,
            delete_files: self.delete_files,
            partitions,
            max_partition_bytes: self.partition_bytes.values().copied().max().unwrap_or(0),
            mean_partition_bytes: total_bytes.checked_div(partitions).unwrap_or(0),
            median_partition_bytes: lower_median(self.partition_bytes.values().copied().collect()),
            ..Metrics::default()
        }
    }
}

/// The lower middle value, so with two partitions the smaller one is the baseline.
fn lower_median(mut values: Vec<u64>) -> u64 {
    values.sort_unstable();
    values
        .get(values.len().saturating_sub(1) / 2)
        .copied()
        .unwrap_or(0)
}

/// The current snapshot cannot be expired, so an idle table's only snapshot is not "old".
fn oldest_expirable_ms(
    snapshots: impl Iterator<Item = (i64, i64)>,
    current: Option<i64>,
) -> Option<i64> {
    snapshots
        .filter(|(id, _)| Some(*id) != current)
        .map(|(_, ts)| ts)
        .min()
}

/// Reads the current snapshot's manifest list and manifests; never data files.
pub(crate) async fn scan(table: &Table) -> iceberg::Result<Metrics> {
    let metadata = table.metadata();
    let now_ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as i64);
    let oldest_ms = oldest_expirable_ms(
        metadata
            .snapshots()
            .map(|s| (s.snapshot_id(), s.timestamp_ms())),
        metadata.current_snapshot_id(),
    );
    let snapshots = metadata.snapshots().count() as u64;
    let Some(snapshot) = metadata.current_snapshot() else {
        return Ok(Metrics {
            snapshots,
            ..Metrics::default()
        });
    };
    let list = table.manifest_list_reader(snapshot).load().await?;
    let manifests = list.entries();
    let manifest_bytes: i64 = manifests.iter().map(|m| m.manifest_length).sum();
    let mut tally = Tally::default();
    let mut reads = futures::stream::iter(manifests)
        .map(|m| async move {
            let manifest = table.manifest_reader().read(m).await?;
            Ok::<_, iceberg::Error>((m.partition_spec_id, manifest))
        })
        .buffer_unordered(MANIFEST_READ_CONCURRENCY);
    while let Some((spec_id, manifest)) = reads.try_next().await? {
        tally.add(spec_id, manifest.entries());
    }
    let count = manifests.len() as u64;
    Ok(Metrics {
        snapshots,
        oldest_snapshot_age_secs: oldest_ms.map_or(0, |t| (now_ms - t).max(0) as u64 / 1000),
        manifests: count,
        avg_manifest_bytes: (manifest_bytes.max(0) as u64)
            .checked_div(count)
            .unwrap_or(0),
        ..tally.finish()
    })
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use iceberg::spec::{DataFileBuilder, DataFileFormat, ManifestEntry, ManifestStatus};

    use super::*;

    fn entry(status: ManifestStatus, content: DataContentType, bytes: u64) -> ManifestEntryRef {
        let file = DataFileBuilder::default()
            .content(content)
            .file_path(format!("file:///t/{status:?}-{bytes}.parquet"))
            .file_format(DataFileFormat::Parquet)
            .record_count(bytes / 10)
            .file_size_in_bytes(bytes)
            .build()
            .unwrap();
        Arc::new(
            ManifestEntry::builder()
                .status(status)
                .data_file(file)
                .build(),
        )
    }

    #[test]
    fn counts_only_live_entries() {
        let mut tally = Tally::default();
        tally.add(
            0,
            &[
                entry(ManifestStatus::Added, DataContentType::Data, 100),
                entry(ManifestStatus::Existing, DataContentType::Data, 300),
                entry(ManifestStatus::Deleted, DataContentType::Data, 5_000),
                entry(ManifestStatus::Added, DataContentType::PositionDeletes, 50),
                entry(
                    ManifestStatus::Deleted,
                    DataContentType::PositionDeletes,
                    50,
                ),
            ],
        );
        let m = tally.finish();
        assert_eq!((m.data_files, m.records, m.total_bytes), (2, 40, 400));
        assert_eq!((m.max_file_bytes, m.median_file_bytes), (300, 300));
        assert_eq!(
            (m.delete_files, m.partitions, m.files_under_16mb),
            (1, 1, 2)
        );
    }

    #[test]
    fn snapshot_age_ignores_the_current_snapshot() {
        let snapshots = [(1, 100), (2, 300), (3, 200)];
        assert_eq!(
            oldest_expirable_ms(snapshots.into_iter(), Some(1)),
            Some(200)
        );
        assert_eq!(oldest_expirable_ms([(1, 100)].into_iter(), Some(1)), None);
    }

    /// Criterion 1: SPURDB_HEALTH_PINNED_METADATA names the relocated private copy of metadata 02137.
    #[tokio::test]
    #[ignore]
    async fn pinned_02137_totals() {
        let path =
            std::env::var("SPURDB_HEALTH_PINNED_METADATA").expect("SPURDB_HEALTH_PINNED_METADATA");
        let table = super::super::open(&path).await.unwrap();
        let started = std::time::Instant::now();
        let m = scan(&table).await.unwrap();
        println!("scan took {:?}: {m:?}", started.elapsed());
        assert_eq!(
            (m.data_files, m.records, m.total_bytes),
            (4_552, 5_549, 95_902_749)
        );
        assert_eq!(m.snapshots, 1_275);
    }
}
