// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

//! Table-metadata reads shared by marker recovery and the commit tier.

use std::collections::HashSet;

use iceberg::spec::ManifestFile;
use iceberg::table::Table;

use crate::writer::sink::SinkError;

/// Every data file path the current snapshot references.
pub(crate) async fn committed_paths(table: &Table) -> Result<HashSet<String>, SinkError> {
    alive_paths(table, |_| true).await
}

/// Alive paths in manifests stamped with a snapshot `base` lacks.
pub(crate) async fn paths_added_since(
    table: &Table,
    base: &Table,
) -> Result<HashSet<String>, SinkError> {
    let known = snapshot_ids(base);
    alive_paths(table, |mf| added_since(mf, &known)).await
}

#[cfg(any(test, feature = "test-util"))]
pub fn manifests_added_since<'a>(
    manifests: &'a [ManifestFile],
    base: &Table,
) -> Vec<&'a ManifestFile> {
    let known = snapshot_ids(base);
    manifests
        .iter()
        .filter(|mf| added_since(mf, &known))
        .collect()
}

fn snapshot_ids(table: &Table) -> HashSet<i64> {
    table
        .metadata()
        .snapshots()
        .map(|s| s.snapshot_id())
        .collect()
}

fn added_since(mf: &ManifestFile, known: &HashSet<i64>) -> bool {
    !known.contains(&mf.added_snapshot_id)
}

async fn alive_paths(
    table: &Table,
    select: impl Fn(&ManifestFile) -> bool,
) -> Result<HashSet<String>, SinkError> {
    let Some(snapshot) = table.metadata().current_snapshot() else {
        return Ok(HashSet::new());
    };
    let list = table
        .manifest_list_reader(snapshot)
        .load()
        .await
        .map_err(|e| SinkError::Storage(format!("committed paths: manifest list: {e}")))?;
    let mut out = HashSet::new();
    for mf in list.entries().iter().filter(|mf| select(mf)) {
        let manifest = table
            .manifest_reader()
            .read(mf)
            .await
            .map_err(|e| SinkError::Storage(format!("committed paths: manifest: {e}")))?;
        for entry in manifest.entries() {
            if entry.is_alive() {
                out.insert(entry.data_file().file_path().to_string());
            }
        }
    }
    Ok(out)
}

const DELETE_AFTER_COMMIT: &str = "write.metadata.delete-after-commit.enabled";
const DELETE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);

/// Deletes the metadata.json files `committed` pushed off `base`'s metadata log, as Java's
/// delete-after-commit does. On unless the table property says otherwise: nothing else deletes them.
pub(crate) async fn delete_dropped_metadata(base: &Table, committed: &Table) -> usize {
    let enabled = committed
        .metadata()
        .properties()
        .get(DELETE_AFTER_COMMIT)
        .is_none_or(|v| v.trim().eq_ignore_ascii_case("true"));
    // A recreated table shares no history with `base`.
    if !enabled || base.metadata().uuid() != committed.metadata().uuid() {
        return 0;
    }
    let Some(base_current) = base.metadata_location() else {
        return 0;
    };
    let log = |t: &Table| -> Vec<String> {
        t.metadata()
            .metadata_log()
            .iter()
            .map(|l| l.metadata_file.clone())
            .collect()
    };
    let doomed = dropped(base_current, log(base), &log(committed));
    let file_io = committed.file_io();
    let deletes = async {
        let mut deleted = 0;
        for p in doomed {
            match file_io.delete(&p).await {
                Ok(()) => deleted += 1,
                Err(e) => tracing::warn!(file = %p, error = %e, "old metadata.json delete failed"),
            }
        }
        deleted
    };
    tokio::time::timeout(DELETE_TIMEOUT, deletes)
        .await
        .unwrap_or_else(|_| {
            tracing::warn!("old metadata.json deletes timed out; the rest are kept");
            0
        })
}

/// Entries of `base_log` that `committed_log` dropped, compared by path alone as expiry
/// cleanup does. Nothing unless `committed_log` names `base_current`, which proves descent
/// and rules out a catalog that omits the log.
fn dropped(base_current: &str, base_log: Vec<String>, committed_log: &[String]) -> Vec<String> {
    use crate::writer::iceberg::expire_cleanup::normalize;
    let live: HashSet<String> = committed_log.iter().map(|p| normalize(p).2).collect();
    if !live.contains(&normalize(base_current).2) {
        return Vec::new();
    }
    base_log
        .into_iter()
        .filter(|p| !live.contains(&normalize(p).2))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::dropped;

    fn s(v: &[&str]) -> Vec<String> {
        v.iter().map(|p| p.to_string()).collect()
    }

    #[test]
    fn only_entries_that_fell_off_the_log_are_dropped() {
        let base_log = s(&["s3://b/t/m/1.json", "s3://b/t/m/2.json"]);
        let committed = s(&["s3://b/t/m/2.json", "s3://b/t/m/3.json"]);
        assert_eq!(
            dropped("s3://b/t/m/3.json", base_log, &committed),
            s(&["s3://b/t/m/1.json"])
        );
    }

    #[test]
    fn a_respelled_live_metadata_file_is_not_dropped() {
        let base_log = s(&["s3://b/t/m/1.json", "s3://b/t/m/2.json"]);
        let committed = s(&["s3a://b//t/m/2.json", "s3a://b/t/m/3.json"]);
        assert_eq!(
            dropped("s3://b/t/m/3.json", base_log, &committed),
            s(&["s3://b/t/m/1.json"])
        );
    }

    #[test]
    fn nothing_is_dropped_when_the_commit_does_not_descend_from_base() {
        let base_log = s(&["s3://b/t/m/1.json", "s3://b/t/m/2.json"]);
        // A catalog that omits the log, or a table re-registered at older metadata.
        assert!(dropped("s3://b/t/m/3.json", base_log.clone(), &[]).is_empty());
        assert!(dropped("s3://b/t/m/3.json", base_log, &s(&["s3://b/t/m/1.json"])).is_empty());
    }
}
