// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

use crate::common::catalog::{ensure_namespace, memory_catalog};
use crate::common::evals::{self, EVAL_TABLE_VERSION_PROP};
use crate::common::schema::SchemaVersion;
use crate::query_service::duckdb_engine::{DuckDbEngine, Source};
use crate::query_service::engine::QueryEngine;
use crate::query_service::ReadError;
use crate::writer::evals::scores::{parse_create, EvalStore};
use crate::writer::evals::table::open_eval_table;
use arrow::array::Array;
use futures::TryStreamExt;
use iceberg::{Catalog, NamespaceIdent, TableCreation, TableIdent};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

const NS: &str = "db";

struct Warehouse {
    dir: PathBuf,
    catalog: Arc<dyn Catalog>,
    /// `false` leaves every location to the catalog, as without a storage path.
    storage_path: bool,
}

impl Warehouse {
    async fn new(tag: &str, storage_path: bool) -> Self {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let dir = std::env::temp_dir().join(format!(
            "spurdb-eval-read-{tag}-{}-{nanos}",
            std::process::id()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let catalog = memory_catalog(&format!("file://{}/catalog", dir.display()))
            .await
            .unwrap();
        ensure_namespace(catalog.as_ref(), NS).await.unwrap();
        crate::writer::iceberg::table::open_table(
            catalog.as_ref(),
            NS,
            "traces_table",
            SchemaVersion::V1,
            storage_path.then(|| format!("file://{}/{NS}/traces/traces_table", dir.display())),
        )
        .await
        .unwrap();
        Self {
            dir,
            catalog,
            storage_path,
        }
    }

    fn eval_dir(&self) -> Option<String> {
        self.storage_path
            .then(|| format!("file://{}/{NS}/evals/", self.dir.display()))
    }

    async fn engine(&self) -> DuckDbEngine {
        DuckDbEngine::new(Source::Iceberg {
            catalog: Arc::clone(&self.catalog),
            table: TableIdent::new(NamespaceIdent::new(NS.into()), "traces_table".into()),
            eval_dir: self.eval_dir(),
        })
        .await
        .unwrap()
    }

    async fn scores(&self) -> EvalStore {
        let location = self.eval_dir().map(|dir| format!("{dir}{}", evals::SCORES));
        let table = open_eval_table(
            self.catalog.as_ref(),
            NS,
            evals::SCORES,
            evals::scores_columns(),
            location,
        )
        .await
        .unwrap();
        EvalStore::new(Arc::clone(&self.catalog), table.identifier().clone())
    }
}

async fn create(store: &EvalStore, id: &str, value: f64) {
    let item = parse_create(&serde_json::json!({
        "score_id": id,
        "name": "accuracy",
        "value_type": "NUMERIC",
        "numeric_value": value,
        "subject_type": "TRACE",
        "subject_id": "t1",
        "source": "HUMAN",
    }))
    .unwrap();
    store.create(vec![item]).await.unwrap();
}

async fn query(engine: &DuckDbEngine, sql: &str) -> Result<Vec<String>, ReadError> {
    let batches: Vec<_> = engine.query(sql).await?.batches.try_collect().await?;
    let mut out = Vec::new();
    for b in &batches {
        let col = arrow::compute::cast(b.column(0), &arrow::datatypes::DataType::Utf8).unwrap();
        let col = col
            .as_any()
            .downcast_ref::<arrow::array::StringArray>()
            .unwrap();
        out.extend((0..col.len()).map(|i| col.value(i).to_string()));
    }
    Ok(out)
}

async fn eventually(engine: &DuckDbEngine, sql: &str, want: &[&str]) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let got = query(engine, sql).await;
        if got.as_ref().is_ok_and(|rows| rows == want) {
            return;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "{sql} never read {want:?}; last: {got:?}"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

const IDS: &str = "SELECT score_id FROM scores_rows ORDER BY score_id";

#[tokio::test(flavor = "multi_thread")]
async fn scores_the_writer_wrote_are_read_in_one_query_with_traces() {
    let w = Warehouse::new("both", true).await;
    let store = w.scores().await;
    create(&store, "a", 0.5).await;
    create(&store, "b", 1.0).await;
    let engine = w.engine().await;
    assert_eq!(query(&engine, IDS).await.unwrap(), ["a", "b"]);
    assert_eq!(
        query(
            &engine,
            "SELECT (SELECT count(*) FROM traces) || '/' || (SELECT sum(numeric_value) FROM scores_rows)"
        )
        .await
        .unwrap(),
        ["0/1.5"]
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn an_eval_table_created_after_start_is_read_without_a_restart() {
    let w = Warehouse::new("later", true).await;
    let engine = w.engine().await;
    assert!(query(&engine, IDS).await.unwrap().is_empty());
    let store = w.scores().await;
    create(&store, "a", 0.5).await;
    eventually(&engine, IDS, &["a"]).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn without_a_storage_path_a_later_eval_table_needs_a_restart() {
    let w = Warehouse::new("no-path", false).await;
    let engine = w.engine().await;
    assert!(query(&engine, IDS).await.unwrap().is_empty());
    let store = w.scores().await;
    create(&store, "a", 0.5).await;
    tokio::time::timeout(Duration::from_secs(5), async {
        while query(&engine, IDS).await.is_ok() {
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("a table outside the allow-list must fail, not read as empty");
    assert_eq!(query(&w.engine().await, IDS).await.unwrap(), ["a"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_trace_query_does_not_bind_an_eval_table() {
    let w = Warehouse::new("unbound", true).await;
    let store = w.scores().await;
    create(&store, "a", 0.5).await;
    let engine = w.engine().await;
    assert_eq!(query(&engine, IDS).await.unwrap(), ["a"]);
    let metadata = w.dir.join(NS).join("evals").join("scores").join("metadata");
    std::fs::remove_dir_all(&metadata).unwrap();
    assert!(query(&engine, IDS).await.is_err());
    for sql in [
        "SELECT count(*) FROM traces",
        "SELECT count(*) FROM traces WHERE name = 'scores_rows' -- scores_rows",
        "SELECT count(*) /* scores_rows */ FROM traces",
    ] {
        assert_eq!(query(&engine, sql).await.unwrap(), ["0"], "{sql}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_drifted_eval_table_fails_its_queries_and_not_trace_queries() {
    let w = Warehouse::new("drift", true).await;
    let schema = iceberg::spec::Schema::builder()
        .with_fields(vec![Arc::new(iceberg::spec::NestedField::required(
            1,
            "score_id",
            iceberg::spec::Type::Primitive(iceberg::spec::PrimitiveType::String),
        ))])
        .build()
        .unwrap();
    w.catalog
        .create_table(
            &NamespaceIdent::new(NS.into()),
            TableCreation::builder()
                .name(evals::SCORES.into())
                .location(format!("{}{}", w.eval_dir().unwrap(), evals::SCORES))
                .schema(schema)
                .properties([(EVAL_TABLE_VERSION_PROP.to_string(), "2".to_string())])
                .build(),
        )
        .await
        .unwrap();
    let engine = w.engine().await;
    let err = query(&engine, IDS).await.unwrap_err();
    assert!(err.to_string().contains("unavailable"), "{err}");
    assert_eq!(
        query(&engine, "SELECT count(*) FROM traces").await.unwrap(),
        ["0"]
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn the_eval_directory_does_not_open_its_siblings() {
    let w = Warehouse::new("sibling", true).await;
    let store = w.scores().await;
    create(&store, "a", 0.5).await;
    let secret = w.dir.join(NS).join("secret.csv");
    std::fs::write(&secret, "x\n1\n").unwrap();
    let engine = w.engine().await;
    assert_eq!(query(&engine, IDS).await.unwrap(), ["a"]);
    let sql = format!("SELECT * FROM read_csv('{}')", secret.display());
    assert!(query(&engine, &sql).await.is_err(), "{sql}");
}
