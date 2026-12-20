// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

//! Expiry file cleanup, a port of Java `ReachableFileCleanup`: upstream expiry
//! deletes no file. The keep side is read in full before any delete.

use std::collections::HashSet;

use futures::{StreamExt, TryStreamExt};
use iceberg::spec::SnapshotRef;
use iceberg::table::Table;
use iceberg::{Catalog, TableIdent};

use crate::writer::iceberg::markers::MarkerStore;
use crate::writer::sink::SinkError;

const READ_CONCURRENCY: usize = 8;
const DELETE_CONCURRENCY: usize = 32;

#[derive(Debug, Default)]
pub struct Cleanup {
    pub manifest_lists: usize,
    pub manifests: usize,
    pub data_files: usize,
    pub stats: usize,
    pub failed: Vec<(String, String)>,
}

impl Cleanup {
    pub fn deleted(&self) -> usize {
        self.manifest_lists + self.manifests + self.data_files + self.stats
    }
}

/// Call only once the expiry commit has definitely landed.
pub async fn clean(
    catalog: &dyn Catalog,
    ident: &TableIdent,
    before: &Table,
    committed: &Table,
) -> Result<Cleanup, SinkError> {
    let uuid = before.metadata().uuid();
    let load = || async {
        let t = catalog
            .load_table(ident)
            .await
            .map_err(|e| SinkError::Storage(format!("expire cleanup: load {ident}: {e}")))?;
        // A table recreated under the same name shares no files.
        if t.metadata().uuid() != uuid {
            return Err(SinkError::Storage(format!(
                "expire cleanup: {ident} is no longer table {uuid}; refusing to delete anything"
            )));
        }
        Ok(t)
    };
    let markers = MarkerStore::new(before.file_io().clone(), before.metadata().location());
    // Markers before the reload: recovery commits a file before deleting its marker.
    let (scanned, unreadable) = markers.scan_counted().await?;
    if unreadable > 0 {
        return Err(SinkError::Storage(format!(
            "expire cleanup: {unreadable} unreadable markers; refusing to delete anything"
        )));
    }
    let mut retained: HashSet<i64> = committed
        .metadata()
        .snapshots()
        .map(|s| s.snapshot_id())
        .collect();
    let expired: Vec<_> = before
        .metadata()
        .snapshots()
        .filter(|s| !retained.contains(&s.snapshot_id()))
        .collect();
    if expired.is_empty() {
        return Ok(Cleanup::default());
    }

    let mut keep = Reach::default();
    keep.add(committed, committed.metadata().snapshots())
        .await?;
    let after = load().await?;
    add_new(&mut keep, &mut retained, &after).await?;

    // An unreadable list or manifest only shrinks what is deleted.
    // One decoded list at a time: with fast_append every list names every manifest.
    let mut lists = futures::stream::iter(owned(&expired))
        .map(|s| async move {
            match before.manifest_list_reader(&s).load().await {
                Ok(l) => Some(l),
                Err(e) => {
                    tracing::warn!(list = s.manifest_list(), error = %e,
                        "expired manifest list unreadable; its files are kept");
                    None
                }
            }
        })
        .buffer_unordered(READ_CONCURRENCY);
    let mut seen = HashSet::new();
    let mut manifests = Vec::new();
    while let Some(l) = lists.next().await {
        manifests.extend(
            l.iter()
                .flat_map(|l| l.entries())
                .filter(|mf| !keep.manifests.contains(&mf.manifest_path))
                .filter(|mf| seen.insert(mf.manifest_path.clone()))
                .cloned(),
        );
    }
    let data: Vec<Vec<String>> = futures::stream::iter(manifests.clone())
        .map(|mf| async move {
            match before.manifest_reader().read(&mf).await {
                Ok(m) => m
                    .entries()
                    .iter()
                    .filter(|e| e.is_alive())
                    .map(|e| e.file_path().to_string())
                    .collect(),
                Err(e) => {
                    tracing::warn!(manifest = %mf.manifest_path, error = %e,
                        "expired manifest unreadable; its data files are kept");
                    Vec::new()
                }
            }
        })
        .buffer_unordered(READ_CONCURRENCY)
        .collect()
        .await;
    let expired_ids: HashSet<i64> = expired.iter().map(|s| s.snapshot_id()).collect();

    // A commit since the reload is read too.
    let latest = load().await?;
    add_new(&mut keep, &mut retained, &latest).await?;

    // Path only, ignoring scheme and bucket: a respelled live file is kept.
    let mut kept: HashSet<String> = keep
        .lists
        .iter()
        .chain(&keep.manifests)
        .chain(&keep.alive)
        .cloned()
        .chain(stats_paths(committed, |_| true))
        .chain(stats_paths(&after, |_| true))
        .chain(stats_paths(&latest, |_| true))
        .chain(scanned.into_iter().map(|(m, _)| m.data_file_path))
        .map(|p| normalize(&p).2)
        .collect();
    let marker_dir = normalize(&markers.dir()).2;
    let mut doomed = |paths: Vec<String>| -> Vec<String> {
        paths
            .into_iter()
            .filter(|p| {
                let k = normalize(p).2;
                !k.starts_with(&marker_dir) && kept.insert(k)
            })
            .collect()
    };
    let batches = [
        doomed(
            expired
                .iter()
                .map(|s| s.manifest_list().to_string())
                .collect(),
        ),
        doomed(
            manifests
                .iter()
                .map(|mf| mf.manifest_path.clone())
                .collect(),
        ),
        doomed(data.into_iter().flatten().collect()),
        doomed(
            stats_paths(before, |id| expired_ids.contains(&id))
                .into_iter()
                .collect(),
        ),
    ];

    let file_io = before.file_io();
    let work: Vec<(usize, String)> = batches
        .into_iter()
        .enumerate()
        .flat_map(|(kind, ps)| ps.into_iter().map(move |p| (kind, p)))
        .collect();
    let outcomes: Vec<_> = futures::stream::iter(work)
        .map(|(kind, p)| async move {
            let r = file_io.delete(&p).await;
            (kind, p, r)
        })
        .buffer_unordered(DELETE_CONCURRENCY)
        .collect()
        .await;
    let mut report = Cleanup::default();
    for (kind, p, r) in outcomes {
        match r {
            Ok(()) => match kind {
                0 => report.manifest_lists += 1,
                1 => report.manifests += 1,
                2 => report.data_files += 1,
                _ => report.stats += 1,
            },
            Err(e) => report.failed.push((p, e.to_string())),
        }
    }
    Ok(report)
}

// Borrowed items are not `Send` for `tokio::spawn` (rust#102211).
fn owned<T: Clone>(items: &[&T]) -> Vec<T> {
    items.iter().map(|t| (*t).clone()).collect()
}

async fn add_new(
    keep: &mut Reach,
    seen: &mut HashSet<i64>,
    table: &Table,
) -> Result<(), SinkError> {
    let new: Vec<_> = table
        .metadata()
        .snapshots()
        .filter(|s| seen.insert(s.snapshot_id()))
        .collect();
    keep.add(table, new).await
}

fn stats_paths(table: &Table, keep: impl Fn(i64) -> bool) -> HashSet<String> {
    let meta = table.metadata();
    meta.statistics_iter()
        .filter(|s| keep(s.snapshot_id))
        .map(|s| s.statistics_path.clone())
        .chain(
            meta.partition_statistics_iter()
                .filter(|s| keep(s.snapshot_id))
                .map(|s| s.statistics_path.clone()),
        )
        .collect()
}

/// Files the given snapshots reach through their live manifest entries.
#[derive(Debug, Default)]
struct Reach {
    lists: HashSet<String>,
    manifests: HashSet<String>,
    alive: HashSet<String>,
}

impl Reach {
    /// Any failed read is an error: a partial set would make live files look expired.
    async fn add<'a>(
        &mut self,
        table: &Table,
        snapshots: impl IntoIterator<Item = &'a SnapshotRef>,
    ) -> Result<(), SinkError> {
        let snapshots: Vec<_> = snapshots.into_iter().collect();
        let mut lists = futures::stream::iter(owned(&snapshots))
            .map(|s| async move {
                table.manifest_list_reader(&s).load().await.map_err(|e| {
                    SinkError::Storage(format!(
                        "reachability: manifest list {}: {e}",
                        s.manifest_list()
                    ))
                })
            })
            .buffer_unordered(READ_CONCURRENCY);
        let mut manifests = Vec::new();
        while let Some(l) = lists.try_next().await? {
            manifests.extend(
                l.entries()
                    .iter()
                    .filter(|mf| self.manifests.insert(mf.manifest_path.clone()))
                    .cloned(),
            );
        }
        self.lists
            .extend(snapshots.iter().map(|s| s.manifest_list().to_string()));

        let mut entries = futures::stream::iter(manifests)
            .map(|mf| async move {
                table.manifest_reader().read(&mf).await.map_err(|e| {
                    SinkError::Storage(format!("reachability: manifest {}: {e}", mf.manifest_path))
                })
            })
            .buffer_unordered(READ_CONCURRENCY);
        while let Some(m) = entries.try_next().await? {
            self.alive.extend(
                m.entries()
                    .iter()
                    .filter(|e| e.is_alive())
                    .map(|e| e.file_path().to_string()),
            );
        }
        Ok(())
    }
}

/// `s3a`/`s3n` are `s3`; `file:`, `file://localhost` and a bare path are the same file.
pub(crate) fn normalize(path: &str) -> (String, String, String) {
    let (scheme, host, path) = split(path);
    let mut collapsed = String::with_capacity(path.len());
    for c in path.chars() {
        if !(c == '/' && collapsed.ends_with('/')) {
            collapsed.push(c);
        }
    }
    (scheme, host, collapsed)
}

fn split(path: &str) -> (String, String, String) {
    if let Ok(url) = url::Url::parse(path) {
        let host = url.host_str().unwrap_or_default();
        let local = url.scheme() == "file" && (host.is_empty() || host == "localhost");
        if !local {
            let scheme = match url.scheme() {
                "s3a" | "s3n" => "s3",
                s => s,
            };
            return (scheme.into(), host.into(), decoded(url.path()));
        }
        return (String::new(), String::new(), decoded(url.path()));
    }
    (String::new(), String::new(), path.into())
}

fn decoded(path: &str) -> String {
    percent_encoding::percent_decode_str(path)
        .decode_utf8_lossy()
        .into_owned()
}

#[cfg(test)]
mod tests {
    use super::normalize;

    #[test]
    fn spellings_of_one_file_normalise_equal() {
        assert_eq!(normalize("s3a://b/x"), normalize("s3://b/x"));
        assert_eq!(normalize("s3n://b/x"), normalize("s3://b/x"));
        assert_eq!(normalize("s3://b/a//b"), normalize("s3://b/a/b"));
        assert_ne!(normalize("s3://b/x"), normalize("s3://other/x"));
        assert_ne!(normalize("s3://b/x"), normalize("gs://b/x"));
        for local in [
            "file:/x",
            "file://localhost/x",
            "FILE://LocalHost/x",
            "/x",
            "//x",
        ] {
            assert_eq!(normalize(local), normalize("file:///x"), "{local}");
        }
        assert_eq!(normalize("file:///a%20b/x"), normalize("/a b/x"));
    }
}
