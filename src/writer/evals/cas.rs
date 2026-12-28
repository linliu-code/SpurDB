// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

//! One-file appends to an eval table, optionally compare-and-set on the snapshot they read.
//! Why a pinned base: iceberg-rust 0.11 `Transaction::commit` rebases instead of failing.

use crate::writer::iceberg::committer::{classify, reconcile, CommitError, Evidence};
use iceberg::spec::DataFile;
use iceberg::table::Table;
use iceberg::transaction::{ApplyTransactionAction, Transaction};
use iceberg::{Catalog, ErrorKind, NamespaceIdent, TableCommit, TableCreation, TableIdent};
use std::collections::HashMap;
use std::sync::Arc;

/// Answers `load_table` with `base`, so the commit carries `main == base` and cannot rebase.
#[derive(Debug)]
pub(crate) struct PinnedBase {
    inner: Arc<dyn Catalog>,
    base: Table,
}

#[derive(Debug)]
pub(crate) enum Failure {
    /// Main moved since the pinned base; nothing landed.
    Conflict,
    /// The commit did not land; the same file may be committed again.
    Absent(String),
    /// Whether it landed is unknown.
    Unknown(String),
}

/// Appends `file` on `base`. Pinned, a concurrent commit is a `Conflict`; unpinned, it is rebased.
pub(crate) async fn append(
    catalog: &Arc<dyn Catalog>,
    base: &Table,
    file: DataFile,
    pinned: bool,
) -> Result<Table, Failure> {
    let tx = Transaction::new(base);
    let tx = tx
        .fast_append()
        .add_data_files([file.clone()])
        .apply(tx)
        .map_err(|e| Failure::Absent(format!("build append: {e}")))?;
    let result = if pinned {
        let pin = PinnedBase {
            inner: catalog.clone(),
            base: base.clone(),
        };
        tx.commit(&pin).await
    } else {
        tx.commit(catalog.as_ref()).await
    };
    let error = match result {
        Ok(table) => return Ok(table),
        Err(e) => e,
    };
    if pinned && error.kind() == ErrorKind::CatalogCommitConflicts {
        return Err(Failure::Conflict);
    }
    let class = classify(&error);
    match reconcile(
        catalog,
        base.identifier(),
        base,
        std::slice::from_ref(&file),
    )
    .await
    {
        Evidence::Landed(table) => Ok(table),
        Evidence::Absent if class == CommitError::Definite => {
            Err(Failure::Absent(error.to_string()))
        }
        Evidence::Absent => Err(Failure::Unknown(format!(
            "{error}; the file is not in the table yet"
        ))),
        Evidence::Partial { .. } => Err(Failure::Unknown(error.to_string())),
        Evidence::Unverified(why) => Err(Failure::Unknown(format!("{error}; {why}"))),
    }
}

/// Whether `file` is in a snapshot committed after `since`.
pub(crate) async fn landed_since(
    catalog: &Arc<dyn Catalog>,
    since: &Table,
    file: &DataFile,
) -> bool {
    matches!(
        reconcile(
            catalog,
            since.identifier(),
            since,
            std::slice::from_ref(file)
        )
        .await,
        Evidence::Landed(_)
    )
}

#[async_trait::async_trait]
impl Catalog for PinnedBase {
    async fn load_table(&self, t: &TableIdent) -> iceberg::Result<Table> {
        if t == self.base.identifier() {
            return Ok(self.base.clone());
        }
        self.inner.load_table(t).await
    }
    async fn update_table(&self, commit: TableCommit) -> iceberg::Result<Table> {
        // The library must not retry against the pinned base; the caller re-reads instead.
        self.inner
            .update_table(commit)
            .await
            .map_err(|e| e.with_retryable(false))
    }
    async fn list_namespaces(
        &self,
        parent: Option<&NamespaceIdent>,
    ) -> iceberg::Result<Vec<NamespaceIdent>> {
        self.inner.list_namespaces(parent).await
    }
    async fn create_namespace(
        &self,
        n: &NamespaceIdent,
        p: HashMap<String, String>,
    ) -> iceberg::Result<iceberg::Namespace> {
        self.inner.create_namespace(n, p).await
    }
    async fn get_namespace(&self, n: &NamespaceIdent) -> iceberg::Result<iceberg::Namespace> {
        self.inner.get_namespace(n).await
    }
    async fn namespace_exists(&self, n: &NamespaceIdent) -> iceberg::Result<bool> {
        self.inner.namespace_exists(n).await
    }
    async fn update_namespace(
        &self,
        n: &NamespaceIdent,
        p: HashMap<String, String>,
    ) -> iceberg::Result<()> {
        self.inner.update_namespace(n, p).await
    }
    async fn drop_namespace(&self, n: &NamespaceIdent) -> iceberg::Result<()> {
        self.inner.drop_namespace(n).await
    }
    async fn list_tables(&self, n: &NamespaceIdent) -> iceberg::Result<Vec<TableIdent>> {
        self.inner.list_tables(n).await
    }
    async fn create_table(&self, n: &NamespaceIdent, c: TableCreation) -> iceberg::Result<Table> {
        self.inner.create_table(n, c).await
    }
    async fn drop_table(&self, t: &TableIdent) -> iceberg::Result<()> {
        self.inner.drop_table(t).await
    }
    async fn purge_table(&self, t: &TableIdent) -> iceberg::Result<()> {
        self.inner.purge_table(t).await
    }
    async fn table_exists(&self, t: &TableIdent) -> iceberg::Result<bool> {
        self.inner.table_exists(t).await
    }
    async fn rename_table(&self, s: &TableIdent, d: &TableIdent) -> iceberg::Result<()> {
        self.inner.rename_table(s, d).await
    }
    async fn register_table(&self, t: &TableIdent, m: String) -> iceberg::Result<Table> {
        self.inner.register_table(t, m).await
    }
}
