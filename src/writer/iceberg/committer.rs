// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

//! Scheduled snapshot publication, isolated from the main Tokio I/O pool.

use crate::common::config::IcebergConfig;
use crate::common::error::SinkError;
use crate::writer::committer::Committer;
use crate::writer::iceberg::markers::{Claim, Marker, MarkerStore};
use iceberg::spec::DataFile;
use iceberg::table::Table;
use iceberg::transaction::{ApplyTransactionAction, Transaction};
use iceberg::{Catalog, TableIdent};
use std::sync::Arc;

#[derive(Clone)]
pub(crate) struct CommitContext {
    pub catalog: Arc<dyn Catalog>,
    pub ident: TableIdent,
    pub table: Arc<std::sync::Mutex<Table>>,
    pub tier: Arc<CommitTier>,
}

pub struct IcebergCommitter {
    context: CommitContext,
    queue: tokio::sync::mpsc::Sender<CommitTail>,
}

pub struct IcebergCommitRequest {
    pub files: Vec<DataFile>,
    pub markers: Vec<Marker>,
    pub marker_store: MarkerStore,
    pub claim: Claim,
}

impl IcebergCommitter {
    pub fn commit_health(&self) -> Arc<crate::writer::iceberg::health::CommitHealth> {
        self.context.tier.health.clone()
    }

    pub async fn from_config(cfg: &IcebergConfig) -> Result<Self, SinkError> {
        Self::open(cfg.clone(), None).await
    }

    #[cfg(any(test, feature = "test-util"))]
    pub async fn with_catalog(
        cfg: &IcebergConfig,
        catalog: Arc<dyn Catalog>,
    ) -> Result<Self, SinkError> {
        Self::open(cfg.clone(), Some(catalog)).await
    }

    async fn open(
        cfg: IcebergConfig,
        catalog: Option<Arc<dyn Catalog>>,
    ) -> Result<Self, SinkError> {
        let (queue, mut receiver) = tokio::sync::mpsc::channel::<CommitTail>(64);
        let (ready, started) = tokio::sync::oneshot::channel();
        // Must stay a single thread: snapshot commits run one at a time, so a failed or ambiguous
        // commit is settled before the next one and no data file is committed twice or dropped.
        std::thread::Builder::new().name("spurdb-writer-committer-thread".into()).spawn(move || {
            let runtime = match tokio::runtime::Builder::new_current_thread().enable_all().build() {
                Ok(runtime) => runtime,
                Err(error) => { let _ = ready.send(Err(SinkError::Storage(format!("committer runtime: {error}")))); return; }
            };
            runtime.block_on(async move {
                let opened = async {
                    let catalog = match catalog {
                        Some(catalog) => catalog,
                        None => crate::common::catalog::catalog_from_config(&cfg).await?,
                    };
                    crate::common::catalog::ensure_namespace(catalog.as_ref(), &cfg.namespace).await?;
                    let (ident, table) = crate::writer::iceberg::table::open_table(catalog.as_ref(), &cfg.namespace, &cfg.table, cfg.schema_version, cfg.table_location()).await?;
                    Ok::<_, SinkError>(CommitContext {
                        catalog, ident, table: Arc::new(std::sync::Mutex::new(table)),
                        tier: Arc::new(CommitTier {
                            gate: tokio::sync::Mutex::new(()), pending: std::sync::Mutex::new(Pending::default()),
                            interval: cfg.commit_interval, attempt_timeout: cfg.commit_timeout,
                            health: Arc::new(crate::writer::iceberg::health::CommitHealth::new(cfg.max_commit_failures, cfg.commit_failure_grace, cfg.commit_interval)),
                        }),
                    })
                }.await;
                let context = match opened {
                    Ok(context) => context,
                    Err(error) => { let _ = ready.send(Err(error)); return; }
                };
                let recovery = cfg.catalog != crate::common::config::CatalogKind::Memory && cfg.recovery_interval.is_some();
                if recovery {
                    if let Some((adopted, _)) = crate::writer::iceberg::markers::startup_pass(context.catalog.as_ref(), &context.ident, cfg.recovery_min_age, std::time::Duration::from_secs(30)).await {
                        if adopted > 0 { context.tier.health.record(true); }
                    }
                    refresh_table(&context).await;
                }
                if ready.send(Ok(context.clone())).is_err() { return; }
                let dormant = std::time::Duration::from_secs(365 * 86400);
                let mut recover = tokio::time::interval(cfg.recovery_interval.unwrap_or(dormant));
                let mut expire = tokio::time::interval(cfg.expire_interval.unwrap_or(dormant));
                recover.tick().await;
                expire.tick().await;
                loop {
                    tokio::select! {
                        tail = receiver.recv() => {
                            let Some(tail) = tail else { break; };
                            let result = finish_commit(tail).await;
                            if let Err(error) = result {
                                tracing::error!(%error, "scheduled Iceberg publication failed; recovery markers retained");
                                crate::common::telemetry::record_maintenance_failure("async_commit");
                            }
                            ASYNC_COMMITS.fetch_sub(1, std::sync::atomic::Ordering::SeqCst);
                        }
                        _ = recover.tick(), if recovery => {
                            match crate::writer::iceberg::markers::recover_once(context.catalog.as_ref(), &context.ident, cfg.recovery_min_age).await {
                                // Adopting files is a successful commit against the same catalog.
                                Ok((adopted, _)) if adopted > 0 => context.tier.health.record(true),
                                Ok(_) => {}
                                Err(error) => {
                                    tracing::warn!(%error, "scheduled marker recovery failed");
                                    crate::common::telemetry::record_maintenance_failure("marker_recover");
                                }
                            }
                            refresh_table(&context).await;
                        }
                        _ = expire.tick(), if cfg.expire_interval.is_some() => {
                            if let Err(error) = crate::writer::iceberg::expire::expire_once(context.catalog.as_ref(), &context.ident, cfg.expire_older_than).await {
                                tracing::warn!(%error, "scheduled snapshot expiry failed");
                                crate::common::telemetry::record_maintenance_failure("expire");
                            }
                            refresh_table(&context).await;
                        }
                    }
                }
            });
        }).map_err(|error| SinkError::Storage(format!("spawn Iceberg committer: {error}")))?;
        let context = started
            .await
            .map_err(|error| SinkError::Storage(format!("start Iceberg committer: {error}")))??;
        Ok(Self { context, queue })
    }
}

#[async_trait::async_trait]
impl Committer for IcebergCommitter {
    type Table = Table;
    type Catalog = dyn Catalog;
    type Ident = TableIdent;
    type Request = IcebergCommitRequest;

    fn table(&self) -> Table {
        self.context.table.lock().unwrap().clone()
    }
    #[cfg(any(test, feature = "test-util"))]
    fn catalog(&self) -> Arc<dyn Catalog> {
        self.context.catalog.clone()
    }
    #[cfg(any(test, feature = "test-util"))]
    fn ident(&self) -> &TableIdent {
        &self.context.ident
    }

    async fn register(&self, request: IcebergCommitRequest) -> Result<(), SinkError> {
        let IcebergCommitRequest {
            files,
            markers,
            marker_store,
            claim,
        } = request;
        let permit = self
            .queue
            .clone()
            .reserve_owned()
            .await
            .map_err(|_| SinkError::Flush("Iceberg committer stopped".into()))?;
        let tail = prepare_tail(&self.context, files, markers, marker_store, claim)?;
        ASYNC_COMMITS.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        permit.send(tail);
        Ok(())
    }
}

async fn refresh_table(context: &CommitContext) {
    if let Ok(table) = context.catalog.load_table(&context.ident).await {
        *context.table.lock().unwrap() = table;
    }
}

fn prepare_tail(
    context: &CommitContext,
    files: Vec<DataFile>,
    markers: Vec<Marker>,
    marker_store: MarkerStore,
    claim: Claim,
) -> Result<CommitTail, SinkError> {
    let (done, outcome) = tokio::sync::oneshot::channel();
    {
        let mut pending = context.tier.pending.lock().unwrap();
        if pending.files.len() + files.len() > MAX_PENDING_FILES {
            return Err(SinkError::Overloaded {
                buffered: pending.files.len(),
                limit: MAX_PENDING_FILES,
            });
        }
        pending.files.extend(files);
        pending.waiters.push(done);
    }
    claim.hand_off();
    Ok(CommitTail {
        catalog: context.catalog.clone(),
        ident: context.ident.clone(),
        table: context.table.clone(),
        tier: context.tier.clone(),
        outcome,
        markers,
        marker_store,
    })
}

/// Coalesces snapshot commits; ack-on-write returns before publication.
/// See docs/configurations.md#iceberg-catalog-and-commits.
pub(crate) struct CommitTier {
    pub(crate) gate: tokio::sync::Mutex<()>,
    pub(crate) pending: std::sync::Mutex<Pending>,
    pub(crate) interval: std::time::Duration,
    pub(crate) attempt_timeout: std::time::Duration,
    pub(crate) health: Arc<crate::writer::iceberg::health::CommitHealth>,
}

#[cfg(test)]
const DEFAULT_COMMIT_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);

/// Bounds `pending` during a catalog outage; past it commits fail (503).
const MAX_PENDING_FILES: usize = 10_000;

/// Re-committing files that may have landed duplicates rows.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum GuardOutcome {
    Abandon,
    Requeue,
    /// May still land: neither requeue (duplicates) nor delete (loss).
    KeepUnresolved,
}

/// Applies its [`GuardOutcome`] on drop unless the commit landed.
struct BatchGuard {
    pub(crate) files: Vec<DataFile>,
    tier: Arc<CommitTier>,
    committed: bool,
    outcome: GuardOutcome,
}

impl BatchGuard {
    fn landed(mut self) {
        self.committed = true;
    }
}

impl Drop for BatchGuard {
    fn drop(&mut self) {
        if self.committed || self.files.is_empty() {
            return;
        }
        match self.outcome {
            GuardOutcome::Abandon => {
                crate::writer::iceberg::markers::release(
                    crate::writer::iceberg::markers::paths_of(&self.files),
                );
                tracing::warn!(
                    files = self.files.len(),
                    "commit failed definitively; data files left to marker recovery"
                );
                self.files.clear();
                return;
            }
            GuardOutcome::KeepUnresolved => {
                // Stays claimed: the request may still land.
                tracing::error!(
                    files = self.files.len(),
                    claimed = crate::writer::iceberg::markers::claimed_count(),
                    "commit outcome UNKNOWN: data files kept but not requeued. \
                     They are either already in the table or unreferenced"
                );
                crate::common::telemetry::record_maintenance_failure("commit_unknown");
                self.files.clear();
                return;
            }
            GuardOutcome::Requeue => {}
        }
        let mut p = self.tier.pending.lock().unwrap();
        let mut restored = std::mem::take(&mut self.files);
        restored.append(&mut p.files);
        p.files = restored;
    }
}

#[derive(Default)]
pub(crate) struct Pending {
    pub(crate) files: Vec<DataFile>,
    pub(crate) waiters: Vec<tokio::sync::oneshot::Sender<Result<(), String>>>,
    pub(crate) last: Option<std::time::Instant>,
}

static ASYNC_COMMITS: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);

/// Returns the commits still running at the deadline.
pub async fn settle_async_commits(budget: std::time::Duration) -> usize {
    let deadline = tokio::time::Instant::now() + budget;
    loop {
        let n = ASYNC_COMMITS.load(std::sync::atomic::Ordering::SeqCst);
        if n == 0 || tokio::time::Instant::now() >= deadline {
            return n;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
}

struct CommitTail {
    catalog: Arc<dyn Catalog>,
    ident: TableIdent,
    table: Arc<std::sync::Mutex<Table>>,
    tier: Arc<CommitTier>,
    outcome: tokio::sync::oneshot::Receiver<Result<(), String>>,
    markers: Vec<crate::writer::iceberg::markers::Marker>,
    marker_store: crate::writer::iceberg::markers::MarkerStore,
}

async fn finish_commit(rest: CommitTail) -> Result<(), SinkError> {
    let CommitTail {
        catalog,
        ident,
        table,
        tier,
        mut outcome,
        markers,
        marker_store,
    } = rest;
    // A preceding tail can publish this file's group; do not delay its queue slot again.
    match outcome.try_recv() {
        Ok(result) => {
            result.map_err(SinkError::Flush)?;
            crate::writer::iceberg::markers::delete_markers(&marker_store.file_io, &markers).await;
            return Ok(());
        }
        Err(tokio::sync::oneshot::error::TryRecvError::Empty) => {}
        Err(tokio::sync::oneshot::error::TryRecvError::Closed) => {
            return Err(SinkError::Flush(
                "commit carrying these files ended without an outcome".into(),
            ));
        }
    }
    let wait = {
        let p = tier.pending.lock().unwrap();
        p.last
            .map(|last| tier.interval.saturating_sub(last.elapsed()))
    };
    if let Some(w) = wait.filter(|w| !w.is_zero()) {
        tokio::time::sleep(w).await;
    }

    {
        let _gate = tier.gate.lock().await;
        let (files, waiters) = {
            let mut p = tier.pending.lock().unwrap();
            (std::mem::take(&mut p.files), std::mem::take(&mut p.waiters))
        };
        let attempted = !files.is_empty();
        let result = commit_files(&catalog, &ident, &table, &tier, files)
            .await
            .map_err(|e| e.to_string());
        if attempted {
            tier.health.record(result.is_ok());
        }
        for w in waiters {
            let _ = w.send(result.clone());
        }
    }

    // Never inferred from an empty `pending`: a failed commit empties it too.
    match outcome.await {
        Ok(Ok(())) => {}
        Ok(Err(e)) => return Err(SinkError::Flush(e)),
        Err(_) => {
            return Err(SinkError::Flush(
                "commit carrying these files ended without an outcome".into(),
            ))
        }
    }

    // Delete markers after the commit, or an uncommitted file loses its recovery record.
    crate::writer::iceberg::markers::delete_markers(&marker_store.file_io, &markers).await;
    Ok(())
}

async fn commit_files(
    catalog: &Arc<dyn Catalog>,
    ident: &TableIdent,
    table: &Arc<std::sync::Mutex<Table>>,
    tier: &Arc<CommitTier>,
    files: Vec<DataFile>,
) -> Result<(), SinkError> {
    if files.is_empty() {
        return Ok(());
    }
    let started = std::time::Instant::now();
    let files_in_batch = files.len();

    let mut guard = BatchGuard {
        files: files.clone(),
        tier: Arc::clone(tier),
        committed: false,
        outcome: GuardOutcome::Requeue,
    };

    let limit = tier.attempt_timeout;
    let deadline = tokio::time::Instant::now() + limit;
    // Nothing is sent before the reload, so a timeout here just requeues.
    let base = tokio::time::timeout_at(deadline, catalog.load_table(ident))
        .await
        .map_err(|_| {
            crate::common::telemetry::record_maintenance_failure("commit_timeout");
            SinkError::Storage(format!(
                "load_table before commit timed out after {limit:?}"
            ))
        })?
        .map_err(|e| SinkError::Storage(format!("load_table before commit: {e}")))?;

    let tx = Transaction::new(&base);
    let staged = tx
        .fast_append()
        .add_data_files(files)
        .apply(tx)
        .map_err(|e| SinkError::Flush(format!("stage fast_append: {e}")))?;
    let attempt = match tokio::time::timeout_at(deadline, staged.commit(catalog.as_ref())).await {
        Ok(r) => r,
        // Dropped mid-request, so it may still land: ambiguous, never definite.
        Err(_) => {
            crate::common::telemetry::record_maintenance_failure("commit_timeout");
            Err(iceberg::Error::new(
                iceberg::ErrorKind::Unexpected,
                format!("commit attempt timed out after {limit:?}"),
            ))
        }
    };
    let commit_secs = started.elapsed().as_secs_f64();
    let committed = match attempt {
        Ok(t) => t,
        // Success only on positive evidence: our own files alive in a fresh reload.
        Err(e) => match settle(
            classify(&e),
            reconcile(catalog, ident, &base, &guard.files).await,
        ) {
            Ok(t) => {
                tracing::warn!(error = %e, "commit reported an error but its files are in the table");
                crate::common::telemetry::record_sink_stage(
                    "commit_reconcile",
                    started.elapsed().as_secs_f64() - commit_secs,
                );
                t
            }
            Err(outcome) => {
                guard.outcome = outcome;
                return Err(SinkError::Flush(format!("commit snapshot: {e}")));
            }
        },
    };

    tier.pending.lock().unwrap().last = Some(std::time::Instant::now());
    crate::common::telemetry::record_sink_stage("catalog_commit", commit_secs);
    crate::common::telemetry::record_snapshot_committed(files_in_batch);
    crate::writer::iceberg::markers::release(crate::writer::iceberg::markers::paths_of(
        &guard.files,
    ));
    guard.landed();
    *table.lock().unwrap() = committed;
    Ok(())
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum CommitError {
    Definite,
    Ambiguous,
}

pub(crate) fn classify(e: &iceberg::Error) -> CommitError {
    use iceberg::ErrorKind as K;
    match e.kind() {
        K::CatalogCommitConflicts
        | K::TableNotFound
        | K::DataInvalid
        | K::PreconditionFailed
        | K::NamespaceNotFound
        | K::FeatureUnsupported => CommitError::Definite,
        K::Unexpected => CommitError::Ambiguous,
        // Unknown kinds are ambiguous, never "failed".
        _ => CommitError::Ambiguous,
    }
}

pub(crate) enum Evidence<T> {
    /// Every one of our files is alive in the current snapshot.
    Landed(T),
    Absent,
    Partial {
        alive: usize,
        ours: usize,
    },
    Unverified(String),
}

async fn reconcile(
    catalog: &Arc<dyn Catalog>,
    ident: &TableIdent,
    base: &Table,
    files: &[DataFile],
) -> Evidence<Table> {
    let table = match catalog.load_table(ident).await {
        Ok(t) => t,
        Err(e) => return Evidence::Unverified(format!("reload: {e}")),
    };
    let referenced = match crate::writer::iceberg::metadata::paths_added_since(&table, base).await {
        Ok(r) => r,
        Err(e) => return Evidence::Unverified(e.to_string()),
    };
    let alive = files
        .iter()
        .filter(|f| referenced.contains(f.file_path()))
        .count();
    match alive {
        0 => Evidence::Absent,
        n if n == files.len() => Evidence::Landed(table),
        n => Evidence::Partial {
            alive: n,
            ours: files.len(),
        },
    }
}

pub(crate) fn settle<T>(class: CommitError, evidence: Evidence<T>) -> Result<T, GuardOutcome> {
    match evidence {
        Evidence::Landed(t) => Ok(t),
        Evidence::Absent if class == CommitError::Definite => Err(GuardOutcome::Abandon),
        Evidence::Absent => Err(GuardOutcome::KeepUnresolved),
        Evidence::Unverified(why) => {
            tracing::warn!(%why, "could not verify an errored commit against the table");
            Err(GuardOutcome::KeepUnresolved)
        }
        Evidence::Partial { alive, ours } => {
            tracing::error!(
                alive,
                ours,
                "errored commit: only some of its files are in the table"
            );
            Err(GuardOutcome::KeepUnresolved)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn commit_errors_classify_as_definite_or_ambiguous() {
        use iceberg::ErrorKind as K;
        let class = |k| classify(&iceberg::Error::new(k, "x"));
        for k in [
            K::CatalogCommitConflicts,
            K::TableNotFound,
            K::DataInvalid,
            K::PreconditionFailed,
            K::NamespaceNotFound,
            K::FeatureUnsupported,
        ] {
            assert_eq!(class(k), CommitError::Definite, "{k:?}");
        }
        for k in [K::Unexpected, K::TableAlreadyExists] {
            assert_eq!(class(k), CommitError::Ambiguous, "{k:?}");
        }
    }

    #[test]
    fn settle_reports_success_only_when_every_file_landed() {
        use CommitError::{Ambiguous, Definite};
        for class in [Definite, Ambiguous] {
            assert_eq!(settle(class, Evidence::Landed(())), Ok(()));
            assert_eq!(
                settle::<()>(class, Evidence::Unverified("down".into())),
                Err(GuardOutcome::KeepUnresolved),
                "{class:?}: an unverified commit may have landed"
            );
            assert_eq!(
                settle::<()>(class, Evidence::Partial { alive: 1, ours: 2 }),
                Err(GuardOutcome::KeepUnresolved)
            );
        }
        assert_eq!(
            settle::<()>(Definite, Evidence::Absent),
            Err(GuardOutcome::Abandon)
        );
        assert_eq!(
            settle::<()>(Ambiguous, Evidence::Absent),
            Err(GuardOutcome::KeepUnresolved)
        );
    }

    #[tokio::test]
    async fn resolved_tails_do_not_repeat_the_snapshot_interval() {
        let root = std::env::temp_dir().join(format!(
            "spurdb-commit-tail-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&root).unwrap();
        let catalog = crate::common::catalog::memory_catalog(&format!("file://{}", root.display()))
            .await
            .unwrap();
        crate::common::catalog::ensure_namespace(catalog.as_ref(), "test")
            .await
            .unwrap();
        let (ident, table) = crate::writer::iceberg::table::open_table(
            catalog.as_ref(),
            "test",
            "traces",
            crate::common::schema::SchemaVersion::V1,
            None,
        )
        .await
        .unwrap();
        for result in [Ok(()), Err("publication failed".to_string())] {
            let succeeds = result.is_ok();
            let (done, outcome) = tokio::sync::oneshot::channel();
            done.send(result).unwrap();
            let tail = CommitTail {
                catalog: catalog.clone(),
                ident: ident.clone(),
                table: Arc::new(std::sync::Mutex::new(table.clone())),
                tier: Arc::new(CommitTier {
                    gate: tokio::sync::Mutex::new(()),
                    pending: std::sync::Mutex::new(Pending {
                        last: Some(std::time::Instant::now()),
                        ..Default::default()
                    }),
                    interval: std::time::Duration::from_secs(60),
                    attempt_timeout: DEFAULT_COMMIT_TIMEOUT,
                    health: Arc::new(crate::writer::iceberg::health::CommitHealth::new(
                        3,
                        std::time::Duration::from_secs(30),
                        std::time::Duration::from_secs(60),
                    )),
                }),
                outcome,
                markers: vec![],
                marker_store: MarkerStore::new(
                    table.file_io().clone(),
                    table.metadata().location(),
                ),
            };
            let completed = tokio::time::timeout(
                std::time::Duration::from_millis(250),
                finish_commit(tail),
            )
            .await
            .expect("an already resolved publication must not wait for another snapshot interval");
            assert_eq!(completed.is_ok(), succeeds);
            if !succeeds {
                assert!(completed
                    .unwrap_err()
                    .to_string()
                    .contains("publication failed"));
            }
        }
        std::fs::remove_dir_all(root).unwrap();
    }
}
