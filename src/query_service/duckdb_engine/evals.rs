// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

//! The eval tables the engine serves next to traces. See docs/storage-and-data-models.md#eval-tables.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use iceberg::{Catalog, NamespaceIdent, TableIdent};

use super::quote;
use super::snapshot::Refresher;
use crate::common::evals::{self, Column, ColumnType};

/// One eval table as a query sees it, bound only into queries that name `view`.
pub(crate) struct Relation {
    pub view: String,
    pub body: String,
    /// The body's columns with no rows: planned against before the pinned body is bound.
    pub shape: String,
    /// What a client must not see: the metadata file and the table location.
    pub paths: Vec<String>,
    state: String,
}

/// Loaded in `EVAL_TABLES` order and swapped as one set, so a query never pairs a table
/// with an older snapshot of a table it references.
pub(crate) struct EvalSet {
    catalog: Arc<dyn Catalog>,
    namespace: NamespaceIdent,
    allowed: Vec<String>,
    current: Mutex<Option<Arc<[Relation]>>>,
    reload_lock: tokio::sync::Mutex<()>,
    #[cfg(test)]
    after_load: Mutex<Option<AfterLoad>>,
}

/// Runs once, after the next reload loads the named table: a refresh held back mid-set.
#[cfg(test)]
pub(crate) type AfterLoad = (
    &'static str,
    std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>>,
);

/// The engine's allow-list entries for eval tables, fixed before its configuration locks.
/// With a storage path that is the eval directory, so tables created later are readable.
/// Without one the catalog chooses locations, so only tables that exist now are listed.
pub(crate) async fn allow_list(
    catalog: &dyn Catalog,
    namespace: &NamespaceIdent,
    eval_dir: Option<String>,
) -> Vec<String> {
    if let Some(dir) = eval_dir {
        return vec![dir];
    }
    let mut allowed = Vec::new();
    for (name, _) in evals::EVAL_TABLES {
        let ident = TableIdent::new(namespace.clone(), name.to_string());
        let loaded = match catalog.table_exists(&ident).await {
            Ok(false) => continue,
            Ok(true) => catalog.load_table(&ident).await,
            Err(error) => Err(error),
        };
        match loaded {
            Ok(table) => allowed.push(dir_of(table.metadata().location())),
            Err(error) => tracing::warn!(
                %error,
                "eval table {ident} could not be loaded at start; it stays unreadable until the query service restarts"
            ),
        }
    }
    allowed
}

fn dir_of(location: &str) -> String {
    format!("{}/", location.trim_end_matches('/'))
}

fn duck_type(ty: ColumnType) -> &'static str {
    match ty {
        ColumnType::Str => "VARCHAR",
        ColumnType::F64 => "DOUBLE",
        ColumnType::Bool => "BOOLEAN",
        ColumnType::I64 => "BIGINT",
        ColumnType::Timestamptz => "TIMESTAMP WITH TIME ZONE",
    }
}

fn ident(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

fn select(columns: &[Column], value: impl Fn(&str) -> String) -> String {
    columns
        .iter()
        .map(|&(name, ty, _)| {
            format!(
                "CAST({} AS {}) AS {}",
                value(name),
                duck_type(ty),
                ident(name)
            )
        })
        .collect::<Vec<_>>()
        .join(", ")
}

impl Relation {
    fn empty(name: &str, columns: &[Column]) -> Self {
        let shape = format!("SELECT {} WHERE false", select(columns, |_| "NULL".into()));
        Self {
            view: evals::rows_view(name),
            body: shape.clone(),
            shape,
            paths: Vec::new(),
            state: "missing".into(),
        }
    }

    /// Fails any query that reads it; the reason goes to the log, not the client.
    fn unavailable(name: &str, columns: &[Column], reason: String) -> Self {
        let shape = format!(
            "SELECT {} FROM (SELECT 1) WHERE error('eval table {name} is unavailable on this server') IS NULL",
            select(columns, |_| "NULL".into())
        );
        Self {
            view: evals::rows_view(name),
            body: shape.clone(),
            shape,
            paths: Vec::new(),
            state: format!("unavailable: {reason}"),
        }
    }
}

/// Parquet mode has no catalog, so every eval table fails the queries that read it.
pub(crate) fn parquet_set() -> Arc<[Relation]> {
    evals::EVAL_TABLES
        .iter()
        .map(|(name, columns)| {
            Relation::unavailable(
                name,
                columns(),
                "eval tables need the Iceberg table format".into(),
            )
        })
        .collect()
}

impl EvalSet {
    pub fn new(catalog: Arc<dyn Catalog>, namespace: NamespaceIdent, allowed: Vec<String>) -> Self {
        Self {
            catalog,
            namespace,
            allowed,
            current: Mutex::default(),
            reload_lock: tokio::sync::Mutex::default(),
            #[cfg(test)]
            after_load: Mutex::default(),
        }
    }

    /// Under the reload lock, so a background reload cannot take the hook.
    #[cfg(test)]
    pub(crate) async fn reload_holding(&self, hook: AfterLoad) -> Arc<[Relation]> {
        let _guard = self.reload_lock.lock().await;
        *self.after_load.lock().unwrap() = Some(hook);
        self.reload_locked().await
    }

    pub fn current(&self) -> Arc<[Relation]> {
        self.current
            .lock()
            .unwrap()
            .clone()
            .unwrap_or_else(|| Arc::new([]))
    }

    pub fn refresh(self: &Arc<Self>, period: Duration) -> Refresher {
        let set = Arc::downgrade(self);
        Refresher::spawn(async move {
            let mut tick = tokio::time::interval(period);
            tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            tick.tick().await;
            loop {
                tick.tick().await;
                let Some(s) = set.upgrade() else {
                    return;
                };
                s.reload().await;
            }
        })
    }

    /// A catalog failure keeps the last published set; there is none at start, so the
    /// tables it could not load read as unavailable until a reload succeeds.
    pub async fn reload(&self) -> Arc<[Relation]> {
        let _guard = self.reload_lock.lock().await;
        self.reload_locked().await
    }

    async fn reload_locked(&self) -> Arc<[Relation]> {
        let previous = self.current.lock().unwrap().clone();
        let mut set = Vec::with_capacity(evals::EVAL_TABLES.len());
        for (name, columns) in evals::EVAL_TABLES {
            match self.relation(name, columns()).await {
                Ok(relation) => set.push(relation),
                Err(error) => {
                    if let Some(previous) = previous {
                        tracing::warn!(%error, "eval table refresh failed; keeping the last published set");
                        return previous;
                    }
                    set.push(Relation::unavailable(name, columns(), error));
                }
            }
            #[cfg(test)]
            {
                let hook = {
                    let mut slot = self.after_load.lock().unwrap();
                    match slot.as_ref() {
                        Some((table, _)) if table == name => slot.take(),
                        _ => None,
                    }
                };
                if let Some((_, hook)) = hook {
                    hook.await;
                }
            }
        }
        for relation in &set {
            let before = previous
                .iter()
                .flat_map(|p| p.iter())
                .find(|p| p.view == relation.view)
                .map(|p| p.state.as_str());
            if before != Some(relation.state.as_str()) && relation.state.starts_with("unavailable")
            {
                tracing::warn!(view = %relation.view, state = %relation.state, "eval table not readable");
            }
        }
        let set: Arc<[Relation]> = set.into();
        *self.current.lock().unwrap() = Some(Arc::clone(&set));
        set
    }

    async fn relation(&self, name: &str, columns: &[Column]) -> Result<Relation, String> {
        let id = TableIdent::new(self.namespace.clone(), name.to_string());
        let exists = self
            .catalog
            .table_exists(&id)
            .await
            .map_err(|e| format!("table_exists {id}: {e}"))?;
        if !exists {
            return Ok(Relation::empty(name, columns));
        }
        let table = self
            .catalog
            .load_table(&id)
            .await
            .map_err(|e| format!("load_table {id}: {e}"))?;
        if let Err(reason) = evals::check_table(&table, columns) {
            return Ok(Relation::unavailable(name, columns, reason));
        }
        let location = table.metadata().location().to_string();
        if !self
            .allowed
            .iter()
            .any(|a| dir_of(&location).starts_with(a.as_str()))
        {
            return Ok(Relation::unavailable(
                name,
                columns,
                format!("{id} at {location} is outside the locations the query service allowed at start; a table created since needs a restart"),
            ));
        }
        let Some(metadata) = table.metadata_location() else {
            return Ok(Relation::unavailable(
                name,
                columns,
                format!("{id} has no metadata location"),
            ));
        };
        let body = format!(
            "SELECT {} FROM iceberg_scan('{}')",
            select(columns, ident),
            quote(metadata)
        );
        let mut relation = Relation::empty(name, columns);
        relation.body = body;
        relation.paths = [metadata, location.as_str()]
            .map(|p| p.trim_start_matches("file://").to_string())
            .into();
        relation.state = metadata.to_string();
        Ok(relation)
    }
}
