// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

//! Snapshot expiry. Upstream expiry deletes no files, so
//! [`crate::writer::iceberg::expire_cleanup`] deletes what only the expired snapshots reached.

use crate::writer::sink::SinkError;
use iceberg::transaction::{ApplyTransactionAction, Transaction};
use iceberg::{Catalog, TableIdent};
use std::time::Duration;

/// Kept regardless of age, for time travel and the next commit's parent.
const RETAIN_LAST: usize = 10;

/// Expires snapshots older than `older_than`. Returns how many went.
pub async fn expire_once(
    catalog: &dyn Catalog,
    ident: &TableIdent,
    older_than: Duration,
) -> Result<usize, SinkError> {
    expire_once_retaining(catalog, ident, older_than, RETAIN_LAST).await
}

#[tracing::instrument(
    name = "iceberg_expire",
    skip_all,
    fields(
        table = %ident,
        retain_last,
        expired = tracing::field::Empty,
    )
)]
pub async fn expire_once_retaining(
    catalog: &dyn Catalog,
    ident: &TableIdent,
    older_than: Duration,
    retain_last: usize,
) -> Result<usize, SinkError> {
    let started = std::time::Instant::now();
    let table = catalog
        .load_table(ident)
        .await
        .map_err(|e| SinkError::Storage(format!("expire: load {ident:?}: {e}")))?;
    let load_ms = started.elapsed().as_millis();

    let cutoff_ms = i64::try_from(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .saturating_sub(older_than)
            .as_millis(),
    )
    .unwrap_or(i64::MAX);

    let commit_started = std::time::Instant::now();
    let tx = Transaction::new(&table);
    let after = tx
        .expire_snapshots()
        .expire_older_than_ms(cutoff_ms)
        .retain_last(retain_last)
        .apply(tx)
        .map_err(|e| SinkError::Storage(format!("expire: plan {ident:?}: {e}")))?
        .commit(catalog)
        .await
        .map_err(|e| SinkError::Storage(format!("expire: commit {ident:?}: {e}")))?;
    let commit_ms = commit_started.elapsed().as_millis();
    crate::writer::iceberg::metadata::delete_dropped_metadata(&table, &after).await;
    let remaining = after.metadata().snapshots().len();

    let kept: std::collections::HashSet<i64> = after
        .metadata()
        .snapshots()
        .map(|s| s.snapshot_id())
        .collect();
    let mut expired = 0;
    for s in table.metadata().snapshots() {
        if !kept.contains(&s.snapshot_id()) {
            expired += 1;
            tracing::debug!(
                %ident,
                snapshot_id = s.snapshot_id(),
                timestamp_ms = s.timestamp_ms(),
                manifest_list = s.manifest_list(),
                "expired snapshot"
            );
        }
    }

    // An ambiguous commit outcome never reaches here, so it deletes nothing.
    let cleanup_started = std::time::Instant::now();
    let cleanup = if expired == 0 {
        crate::writer::iceberg::expire_cleanup::Cleanup::default()
    } else {
        match crate::writer::iceberg::expire_cleanup::clean(catalog, ident, &table, &after).await {
            Ok(c) => c,
            Err(e) => {
                crate::common::telemetry::record_maintenance_failure("expire_cleanup");
                tracing::warn!(%ident, error = %e, "expiry cleanup aborted; nothing deleted");
                Default::default()
            }
        }
    };
    for (p, e) in &cleanup.failed {
        tracing::warn!(%ident, file = %p, error = %e, "expired file delete failed");
    }

    tracing::info!(
        %ident,
        expired,
        retained = remaining,
        manifest_lists = cleanup.manifest_lists,
        manifests = cleanup.manifests,
        data_files = cleanup.data_files,
        stats = cleanup.stats,
        delete_failed = cleanup.failed.len(),
        cleanup_ms = cleanup_started.elapsed().as_millis(),
        retain_last,
        older_than_ms = older_than.as_millis(),
        load_ms,
        commit_ms,
        total_ms = started.elapsed().as_millis(),
        "snapshot expiry complete"
    );

    crate::common::telemetry::record_expiry(
        started.elapsed().as_secs_f64(),
        expired,
        cleanup.deleted(),
    );
    tracing::Span::current().record("expired", expired);

    Ok(expired)
}
