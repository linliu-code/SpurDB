// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

//! Creates the eval tables or checks that the existing ones match this build.

use crate::common::config::IcebergConfig;
use crate::common::error::SinkError;
use crate::common::evals::{self, Column, EVAL_TABLE_VERSION, EVAL_TABLE_VERSION_PROP};
use crate::writer::evals::scores::EvalStore;
use iceberg::spec::{NestedField, Schema, Type};
use iceberg::table::Table;
use iceberg::{Catalog, NamespaceIdent, TableCreation, TableIdent};
use std::sync::Arc;

/// Opened at writer start. A failure is logged and never stops trace writes: eval tables
/// may need permissions or a version a trace deployment does not have.
pub(crate) async fn open_all(cfg: &IcebergConfig) -> Option<Arc<EvalStore>> {
    match try_open_all(cfg).await {
        Ok(store) => Some(Arc::new(store)),
        Err(error) => {
            tracing::warn!(%error, "eval tables unavailable; trace writes are unaffected");
            None
        }
    }
}

async fn try_open_all(cfg: &IcebergConfig) -> Result<EvalStore, SinkError> {
    let catalog = crate::common::catalog::catalog_from_config(cfg).await?;
    crate::common::catalog::ensure_namespace(catalog.as_ref(), &cfg.namespace).await?;
    // Each table opens on its own, so a problem with one leaves the others writable.
    let mut available = Vec::new();
    let mut errors = Vec::new();
    for (name, columns) in evals::EVAL_TABLES {
        let location = cfg.eval_table_location(name);
        match open_eval_table(catalog.as_ref(), &cfg.namespace, name, columns(), location).await {
            Ok(_) => available.push(*name),
            Err(error) => {
                tracing::warn!(%error, "eval table {name} unavailable; its routes return 503");
                errors.push(error.to_string());
            }
        }
    }
    if available.is_empty() {
        return Err(SinkError::Storage(errors.join("; ")));
    }
    Ok(
        EvalStore::new(catalog, NamespaceIdent::new(cfg.namespace.clone()))
            .with_available(available),
    )
}

pub(crate) async fn open_eval_table(
    catalog: &dyn Catalog,
    namespace: &str,
    name: &str,
    columns: &[Column],
    location: Option<String>,
) -> Result<Table, SinkError> {
    let ident = TableIdent::new(NamespaceIdent::new(namespace.to_string()), name.to_string());
    let exists = catalog
        .table_exists(&ident)
        .await
        .map_err(|e| SinkError::Storage(format!("table_exists {ident}: {e}")))?;
    let table = if exists {
        load(catalog, &ident).await?
    } else {
        let creation = TableCreation::builder()
            .name(name.to_string())
            .location_opt(location.clone())
            .schema(schema(columns)?)
            .properties([
                (
                    EVAL_TABLE_VERSION_PROP.to_string(),
                    EVAL_TABLE_VERSION.to_string(),
                ),
                // A conflict goes back to the caller, which re-checks its precondition.
                ("commit.retry.num-retries".to_string(), "0".to_string()),
            ])
            .build();
        match catalog.create_table(ident.namespace(), creation).await {
            Ok(table) => table,
            // Another writer created it first; the SQL catalog reports that as a driver error.
            Err(e) if catalog.table_exists(&ident).await.unwrap_or(false) => {
                tracing::debug!(error = %e, "{ident} created concurrently");
                load(catalog, &ident).await?
            }
            Err(e) => return Err(SinkError::Storage(format!("create_table {ident}: {e}"))),
        }
    };
    check(&table, columns)?;
    crate::common::catalog::check_table_location(&table, location.as_deref())?;
    Ok(table)
}

async fn load(catalog: &dyn Catalog, ident: &TableIdent) -> Result<Table, SinkError> {
    catalog
        .load_table(ident)
        .await
        .map_err(|e| SinkError::Storage(format!("load_table {ident}: {e}")))
}

fn schema(columns: &[Column]) -> Result<Schema, SinkError> {
    let fields = columns
        .iter()
        .enumerate()
        .map(|(i, &(name, ty, required))| {
            Arc::new(NestedField::new(
                i as i32 + 1,
                name,
                Type::Primitive(evals::primitive(ty)),
                required,
            ))
        })
        .collect::<Vec<_>>();
    Schema::builder()
        .with_schema_id(0)
        .with_fields(fields)
        .build()
        .map_err(|e| SinkError::Encode(format!("build eval schema: {e}")))
}

fn check(table: &Table, columns: &[Column]) -> Result<(), SinkError> {
    evals::check_table(table, columns).map_err(SinkError::Storage)
}

#[cfg(test)]
pub(super) mod tests {
    use super::*;
    use crate::common::evals::ColumnType;

    pub(crate) fn scratch(name: &str) -> std::path::PathBuf {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let dir =
            std::env::temp_dir().join(format!("spurdb-{name}-{}-{nanos}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    async fn catalog_in(dir: &std::path::Path) -> Arc<dyn Catalog> {
        let catalog = crate::common::catalog::memory_catalog(&format!("file://{}", dir.display()))
            .await
            .unwrap();
        crate::common::catalog::ensure_namespace(catalog.as_ref(), "db")
            .await
            .unwrap();
        catalog
    }

    async fn open(
        catalog: &dyn Catalog,
        columns: &[Column],
        location: &str,
    ) -> Result<Table, SinkError> {
        open_eval_table(catalog, "db", "scores", columns, Some(location.to_string())).await
    }

    #[tokio::test]
    async fn a_new_table_is_created_and_reopens() {
        let dir = scratch("evals-create");
        let catalog = catalog_in(&dir).await;
        let location = format!("file://{}/db/evals/scores", dir.display());
        let created = open(catalog.as_ref(), evals::scores_columns(), &location)
            .await
            .unwrap();
        let props = created.metadata().properties();
        assert_eq!(
            props.get(EVAL_TABLE_VERSION_PROP).map(String::as_str),
            Some("1")
        );
        assert_eq!(
            props.get("commit.retry.num-retries").map(String::as_str),
            Some("0")
        );
        assert_eq!(created.metadata().location(), location);
        open(catalog.as_ref(), evals::scores_columns(), &location)
            .await
            .unwrap();
        std::fs::remove_dir_all(dir).ok();
    }

    #[tokio::test]
    async fn schema_drift_is_fatal() {
        let dir = scratch("evals-drift");
        let catalog = catalog_in(&dir).await;
        let location = format!("file://{}/db/evals/scores", dir.display());
        let all = evals::scores_columns();
        let mut nullable = all.to_vec();
        nullable[0].2 = false;
        let mut retyped = all.to_vec();
        retyped[15].1 = ColumnType::Str;
        let cases: [(&str, Vec<Column>); 3] = [
            ("missing column", all[..all.len() - 1].to_vec()),
            ("nullability", nullable),
            ("type", retyped),
        ];
        for (what, columns) in cases {
            let catalog = catalog_in(&scratch("evals-drift-case")).await;
            open(catalog.as_ref(), &columns, &location).await.unwrap();
            let err = open(catalog.as_ref(), all, &location)
                .await
                .unwrap_err()
                .to_string();
            assert!(err.contains("schema differs"), "{what}: {err}");
        }
        drop(catalog);
        std::fs::remove_dir_all(dir).ok();
    }

    pub(crate) fn sql_config(dir: &std::path::Path, namespace: &str) -> IcebergConfig {
        use crate::common::config::CatalogKind;
        use std::time::Duration;
        IcebergConfig {
            schema_version: crate::common::schema::SchemaVersion::V1,
            namespace: namespace.into(),
            table: "traces".into(),
            catalog: CatalogKind::Sql,
            catalog_uri: Some(format!("sqlite://{}/catalog.db?mode=rwc", dir.display())),
            warehouse: format!("file://{}", dir.display()),
            commit_interval: Duration::ZERO,
            expire_interval: None,
            expire_older_than: Duration::from_secs(86400),
            recovery_interval: None,
            recovery_min_age: Duration::ZERO,
            catalog_timeout: Duration::from_secs(5),
            commit_timeout: Duration::from_secs(5),
        }
    }

    #[tokio::test]
    async fn a_table_that_cannot_be_used_does_not_fail_the_start_or_the_others() {
        let dir = scratch("evals-start");
        let cfg = sql_config(&dir, "db");
        assert!(open_all(&cfg).await.is_some());
        let drift = |ns: &'static str, tables: &'static [&'static str]| {
            let cfg = sql_config(&dir, ns);
            async move {
                let catalog = crate::common::catalog::catalog_from_config(&cfg)
                    .await
                    .unwrap();
                crate::common::catalog::ensure_namespace(catalog.as_ref(), ns)
                    .await
                    .unwrap();
                for (name, columns) in evals::EVAL_TABLES {
                    if tables.contains(name) {
                        let location = cfg.eval_table_location(name);
                        open_eval_table(catalog.as_ref(), ns, name, &columns()[1..], location)
                            .await
                            .unwrap();
                    }
                }
                open_all(&cfg).await
            }
        };
        let scores_only = drift("broken_scores", &[evals::SCORES]).await.unwrap();
        let content = serde_json::json!({
            "name": "n", "value_type": "BOOLEAN", "boolean_value": true,
            "subject_type": "TRACE", "subject_id": "t", "source": "HUMAN",
        });
        let score = crate::writer::evals::scores::parse_create(&content).unwrap();
        assert!(matches!(
            scores_only.create(vec![score]).await,
            Err(crate::writer::evals::scores::EvalError::Busy(_))
        ));
        let dataset = crate::writer::evals::datasets::parse_dataset_create(
            &serde_json::json!({"name": "qa"}),
        )
        .unwrap();
        scores_only.create_dataset(None, dataset.1).await.unwrap();
        let all: Vec<&str> = evals::EVAL_TABLES.iter().map(|(t, _)| *t).collect();
        let all: &'static [&'static str] = Box::leak(all.into_boxed_slice());
        assert!(drift("broken_all", all).await.is_none());
        std::fs::remove_dir_all(&dir).ok();
    }

    #[tokio::test]
    async fn writers_creating_the_table_at_once_both_open_it() {
        let dir = scratch("evals-race");
        for round in 0..20 {
            let cfg = sql_config(&dir, &format!("ns{round}"));
            let a = crate::common::catalog::catalog_from_config(&cfg)
                .await
                .unwrap();
            let b = crate::common::catalog::catalog_from_config(&cfg)
                .await
                .unwrap();
            crate::common::catalog::ensure_namespace(a.as_ref(), &cfg.namespace)
                .await
                .unwrap();
            let open = |c: Arc<dyn Catalog>| {
                let cfg = cfg.clone();
                async move {
                    let location = cfg.eval_table_location(evals::SCORES);
                    open_eval_table(
                        c.as_ref(),
                        &cfg.namespace,
                        evals::SCORES,
                        evals::scores_columns(),
                        location,
                    )
                    .await
                }
            };
            let (ra, rb) = tokio::join!(open(a), open(b));
            ra.unwrap();
            rb.unwrap();
        }
        std::fs::remove_dir_all(dir).ok();
    }

    #[tokio::test]
    async fn a_table_with_another_eval_version_is_refused() {
        let dir = scratch("evals-version");
        let catalog = catalog_in(&dir).await;
        let ident = TableIdent::new(NamespaceIdent::new("db".into()), "scores".into());
        let creation = TableCreation::builder()
            .name("scores".into())
            .schema(schema(evals::scores_columns()).unwrap())
            .properties([(EVAL_TABLE_VERSION_PROP.to_string(), "0".to_string())])
            .build();
        catalog
            .create_table(ident.namespace(), creation)
            .await
            .unwrap();
        let location = format!("file://{}/db/evals/scores", dir.display());
        let err = open(catalog.as_ref(), evals::scores_columns(), &location)
            .await
            .unwrap_err()
            .to_string();
        assert!(err.contains("spurdb.eval-table-version=0"), "{err}");
        std::fs::remove_dir_all(dir).ok();
    }
}
